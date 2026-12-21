use std::{
    error::Error as StdError,
    future::Future,
    panic::{RefUnwindSafe, UnwindSafe},
    pin::Pin,
    sync::Arc,
};

use reqwest::Url;

/// Same as the official connectors.
const SNOWFLAKE_HOST_SUFFIXES: [&str; 3] = [
    "snowflakecomputing.com",
    "snowflakecomputing.cn",
    "snowflakecomputing.mil",
];

fn is_recognized_snowflake_host(host: &str) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host);
    SNOWFLAKE_HOST_SUFFIXES.iter().any(|suffix| {
        host == *suffix
            || host
                .strip_suffix(suffix)
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
}

pub(crate) fn is_allowed_destination(base_url: &Url) -> bool {
    base_url.scheme() == "https"
        && base_url
            .host_str()
            .is_some_and(is_recognized_snowflake_host)
}

/// Future returned by [`WorkloadIdentityAttestationSource::attestation`].
pub type WorkloadIdentityAttestationFuture<'a> =
    Pin<Box<dyn Future<Output = Result<String, Box<dyn StdError + Send + Sync>>> + Send + 'a>>;

/// Produces the attestation sent as `TOKEN`. Called on every login.
///
/// The future is awaited without a deadline; bound cloud calls with your own timeout.
pub trait WorkloadIdentityAttestationSource: Send + Sync {
    fn attestation(&self) -> WorkloadIdentityAttestationFuture<'_>;
}

impl<F, Fut> WorkloadIdentityAttestationSource for F
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<String, Box<dyn StdError + Send + Sync>>> + Send + 'static,
{
    fn attestation(&self) -> WorkloadIdentityAttestationFuture<'_> {
        Box::pin(self())
    }
}

#[derive(Clone)]
struct SharedSource(Arc<dyn WorkloadIdentityAttestationSource>);

// Keeps `AuthConfig` and `ClientConfig` unwind safe without requiring
// `RefUnwindSafe` from sources, which would reject ones holding SDK clients.
impl UnwindSafe for SharedSource {}
impl RefUnwindSafe for SharedSource {}

#[derive(Clone)]
pub(crate) struct WorkloadIdentityConfig {
    provider: String,
    source: SharedSource,
}

impl WorkloadIdentityConfig {
    pub(crate) fn new(
        provider: String,
        source: Arc<dyn WorkloadIdentityAttestationSource>,
    ) -> Self {
        Self {
            provider,
            source: SharedSource(source),
        }
    }

    pub(crate) fn provider(&self) -> &str {
        &self.provider
    }

    pub(crate) fn source(&self) -> &dyn WorkloadIdentityAttestationSource {
        self.source.0.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snowflake_hosts_are_recognized() {
        for host in [
            "myaccount.snowflakecomputing.com",
            "myorg-myaccount.privatelink.snowflakecomputing.com",
            "myaccount.snowflakecomputing.cn",
            "myaccount.snowflakecomputing.mil",
            "snowflakecomputing.com",
            "myaccount.snowflakecomputing.com.",
        ] {
            assert!(
                is_recognized_snowflake_host(host),
                "{host} must be accepted"
            );
        }
    }

    #[test]
    fn other_hosts_are_rejected() {
        for host in [
            "evilsnowflakecomputing.com",
            "snowflakecomputing.com.evil.io",
            "myaccount.snowflakecomputing.com..",
            "snowflakecomputing.org",
            "localhost",
            "127.0.0.1",
            "",
        ] {
            assert!(
                !is_recognized_snowflake_host(host),
                "{host} must be rejected"
            );
        }
    }

    #[test]
    fn destination_uses_the_normalized_url_host() {
        let allowed = |url: &str| is_allowed_destination(&Url::parse(url).unwrap());

        assert!(allowed("https://MyAccount.SnowflakeComputing.COM/"));
        assert!(!allowed("https://myaccount.snöwflakecomputing.com/"));
        assert!(!allowed("https://[::1]/"));
        assert!(!allowed("http://127.0.0.1:8080/"));
        assert!(!allowed("http://myaccount.snowflakecomputing.com/"));
    }

    #[test]
    fn closures_are_attestation_sources() {
        fn assert_source(_: &impl WorkloadIdentityAttestationSource) {}

        assert_source(&|| async { Ok("attestation".to_owned()) });
    }
}
