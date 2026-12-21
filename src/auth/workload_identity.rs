use std::{
    error::Error as StdError,
    fmt,
    future::Future,
    panic::{RefUnwindSafe, UnwindSafe},
    pin::Pin,
    sync::Arc,
};

use reqwest::Url;

use crate::error::ConfigError;

/// Same as the official connectors.
const SNOWFLAKE_HOST_SUFFIXES: [&str; 3] = [
    "snowflakecomputing.com",
    "snowflakecomputing.cn",
    "snowflakecomputing.mil",
];

fn has_allowed_suffix<'a>(host: &str, mut suffixes: impl Iterator<Item = &'a str>) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host);
    suffixes.any(|suffix| {
        host == suffix
            || host
                .strip_suffix(suffix)
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
}

/// Normalizes a user-supplied suffix, or returns `None` if it is not a domain name of at least two LDH labels.
fn normalize_host_suffix(suffix: &str) -> Option<String> {
    let suffix = suffix.trim().to_ascii_lowercase();
    let suffix = suffix.strip_prefix('.').unwrap_or(&suffix);
    let suffix = suffix.strip_suffix('.').unwrap_or(suffix);
    let labels = suffix.split('.').collect::<Vec<_>>();
    let is_ldh = |label: &&str| {
        !label.is_empty()
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    };
    let tld_is_numeric = labels
        .last()
        .is_some_and(|tld| tld.bytes().all(|b| b.is_ascii_digit()));
    (labels.len() >= 2 && labels.iter().all(is_ldh) && !tld_is_numeric).then(|| suffix.to_owned())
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

/// Configuration for [`AuthConfig::workload_identity`](crate::AuthConfig::workload_identity).
///
/// `provider` and the attestation from `source` are sent as `PROVIDER` and `TOKEN` as is;
/// building them is the caller's responsibility (e.g. `AWS`, `AZURE`, `GCP`, `OIDC`).
///
/// The attestation is sent only to HTTPS Snowflake hosts (`*.snowflakecomputing.com`, `.cn`, `.mil`)
/// and to hosts added with [`with_allowed_host_suffix`](Self::with_allowed_host_suffix).
#[derive(Clone)]
pub struct WorkloadIdentityConfig {
    provider: String,
    source: SharedSource,
    allowed_host_suffixes: Vec<String>,
}

impl WorkloadIdentityConfig {
    pub fn new(
        provider: impl Into<String>,
        source: impl WorkloadIdentityAttestationSource + 'static,
    ) -> Self {
        Self {
            provider: provider.into(),
            source: SharedSource(Arc::new(source)),
            allowed_host_suffixes: Vec::new(),
        }
    }

    /// Also allows hosts equal to or under `suffix` (e.g. `snowflake.example.internal`).
    ///
    /// An invalid suffix makes [`Client::new`](crate::Client::new) fail.
    pub fn with_allowed_host_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.allowed_host_suffixes.push(suffix.into());
        self
    }

    pub(crate) fn provider(&self) -> &str {
        &self.provider
    }

    pub(crate) fn source(&self) -> &dyn WorkloadIdentityAttestationSource {
        self.source.0.as_ref()
    }

    pub(crate) fn validate_destination(&self, base_url: &Url) -> Result<(), ConfigError> {
        let extra = self
            .allowed_host_suffixes
            .iter()
            .map(|suffix| {
                normalize_host_suffix(suffix).ok_or_else(|| {
                    ConfigError::workload_identity(format!(
                        "invalid allowed host suffix '{suffix}'"
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let allowed = base_url.scheme() == "https"
            && base_url.host_str().is_some_and(|host| {
                has_allowed_suffix(
                    host,
                    SNOWFLAKE_HOST_SUFFIXES
                        .iter()
                        .copied()
                        .chain(extra.iter().map(String::as_str)),
                )
            });
        if allowed {
            Ok(())
        } else {
            Err(ConfigError::workload_identity(format!(
                "{} is not an allowed https host",
                base_url.origin().ascii_serialization()
            )))
        }
    }
}

impl fmt::Debug for WorkloadIdentityConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkloadIdentityConfig")
            .field("provider", &self.provider)
            .field("source", &"<redacted>")
            .field("allowed_host_suffixes", &self.allowed_host_suffixes)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> WorkloadIdentityConfig {
        WorkloadIdentityConfig::new("OIDC", || async { Ok("attestation".to_owned()) })
    }

    fn allowed(config: &WorkloadIdentityConfig, url: &str) -> bool {
        config
            .validate_destination(&Url::parse(url).unwrap())
            .is_ok()
    }

    #[test]
    fn snowflake_hosts_are_allowed() {
        for url in [
            "https://myaccount.snowflakecomputing.com/",
            "https://myorg-myaccount.privatelink.snowflakecomputing.com/",
            "https://myaccount.snowflakecomputing.cn/",
            "https://myaccount.snowflakecomputing.mil/",
            "https://snowflakecomputing.com/",
            "https://myaccount.snowflakecomputing.com./",
            "https://MyAccount.SnowflakeComputing.COM/",
        ] {
            assert!(allowed(&config(), url), "{url} must be allowed");
        }
    }

    #[test]
    fn other_hosts_are_rejected() {
        for url in [
            "https://evilsnowflakecomputing.com/",
            "https://snowflakecomputing.com.evil.io/",
            "https://myaccount.snowflakecomputing.com../",
            "https://snowflakecomputing.org/",
            "https://myaccount.snöwflakecomputing.com/",
            "https://localhost/",
            "https://[::1]/",
            "http://127.0.0.1:8080/",
            "http://myaccount.snowflakecomputing.com/",
        ] {
            assert!(!allowed(&config(), url), "{url} must be rejected");
        }
    }

    #[test]
    fn allowed_host_suffixes_extend_the_snowflake_hosts() {
        let config = config().with_allowed_host_suffix(" .Example.Internal. ");

        assert!(allowed(&config, "https://example.internal/"));
        assert!(allowed(&config, "https://snowflake.example.internal/"));
        assert!(allowed(
            &config,
            "https://myaccount.snowflakecomputing.com/"
        ));
        assert!(!allowed(&config, "https://evilexample.internal/"));
        assert!(!allowed(&config, "http://snowflake.example.internal/"));
    }

    #[test]
    fn invalid_allowed_host_suffixes_are_rejected() {
        for suffix in [
            "",
            ".",
            "internal",
            "example..internal",
            "10.0.0.1",
            "exa mple.internal",
            "example.internal/x",
        ] {
            let config = config().with_allowed_host_suffix(suffix);
            let err = config
                .validate_destination(
                    &Url::parse("https://myaccount.snowflakecomputing.com/").unwrap(),
                )
                .unwrap_err();
            assert!(
                matches!(err, ConfigError::WorkloadIdentity(_)),
                "{suffix:?} must be rejected"
            );
        }
    }

    #[test]
    fn debug_redacts_source() {
        let debug = format!(
            "{:?}",
            config().with_allowed_host_suffix("example.internal")
        );
        assert!(debug.contains("OIDC"));
        assert!(debug.contains("example.internal"));
        assert!(debug.contains("<redacted>"));
    }

    #[test]
    fn closures_are_attestation_sources() {
        fn assert_source(_: &impl WorkloadIdentityAttestationSource) {}

        assert_source(&|| async { Ok("attestation".to_owned()) });
    }
}
