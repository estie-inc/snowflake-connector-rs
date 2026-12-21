//! Workload identity federation (`WORKLOAD_IDENTITY`) authentication.

use std::{
    error::Error as StdError,
    future::Future,
    panic::{RefUnwindSafe, UnwindSafe},
    pin::Pin,
    sync::Arc,
};

use reqwest::Url;

/// Host suffixes that may receive a workload identity attestation, as in the
/// official Python connector (`_host_util.py`).
const SNOWFLAKE_HOST_SUFFIXES: [&str; 3] = [
    "snowflakecomputing.com",
    "snowflakecomputing.cn",
    "snowflakecomputing.mil",
];

/// Whether `host` is a Snowflake host, so it may receive an attestation.
fn is_recognized_snowflake_host(host: &str) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host);
    SNOWFLAKE_HOST_SUFFIXES.iter().any(|suffix| {
        host == *suffix
            || host
                .strip_suffix(suffix)
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
}

/// Whether `base_url` may receive an attestation: only Snowflake hosts over
/// HTTPS do, so the attestation is not sent unencrypted to the configured URL.
pub(crate) fn is_allowed_destination(base_url: &Url) -> bool {
    base_url.scheme() == "https"
        && base_url
            .host_str()
            .is_some_and(is_recognized_snowflake_host)
}

/// Cloud provider whose attestation proves the caller's identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WorkloadIdentityProvider {
    /// The base64-encoded JSON (`url`, `method`, `headers`) of a `GetCallerIdentity`
    /// request to AWS STS, signed with SigV4 and carrying the header
    /// `X-Snowflake-Audience: snowflakecomputing.com`, or a JWT from
    /// `sts:GetWebIdentityToken` with the audience `snowflakecomputing.com`.
    Aws,
    /// A Microsoft Entra ID access token for the Snowflake Entra resource
    /// (the Python connector defaults to
    /// `api://fd3f753b-eed3-462c-b6a7-a4b5bb650aad`).
    Azure,
    /// A Google Cloud identity token with the audience `snowflakecomputing.com`.
    Gcp,
    /// An ID token (a JWT) from a custom OpenID Connect provider.
    Oidc,
}

impl WorkloadIdentityProvider {
    pub(crate) fn as_wire(self) -> &'static str {
        match self {
            Self::Aws => "AWS",
            Self::Azure => "AZURE",
            Self::Gcp => "GCP",
            Self::Oidc => "OIDC",
        }
    }
}

/// Error from a [`WorkloadIdentityAttestation`] source.
pub type WorkloadIdentityAttestationError = Box<dyn StdError + Send + Sync>;

/// Future returned by [`WorkloadIdentityAttestation::attestation`].
pub type WorkloadIdentityAttestationFuture<'a> =
    Pin<Box<dyn Future<Output = Result<String, WorkloadIdentityAttestationError>> + Send + 'a>>;

/// Produces a workload identity attestation: the proof of identity that the
/// cloud provider gives to the workload.
///
/// The connector calls it on every login, because an attestation expires. The
/// connector awaits the future without a deadline, so an implementation that
/// calls a cloud service must bound that call with its own timeout.
pub trait WorkloadIdentityAttestation: Send + Sync {
    /// Returns a new attestation.
    fn attestation(&self) -> WorkloadIdentityAttestationFuture<'_>;
}

/// The attestation source, shared between clones of the configuration.
#[derive(Clone)]
struct SharedSource(Arc<dyn WorkloadIdentityAttestation>);

// A trait object is not unwind safe by default, which would make `AuthConfig`
// and `ClientConfig` lose these auto traits. The only state that a panic could
// leave half-updated lives inside the source, which is `Send + Sync` and reached
// through `&self`: keeping it consistent is the implementor's job, as for any
// `Sync` type. Requiring `RefUnwindSafe` from the source instead would reject
// common sources, such as ones that hold cloud SDK clients.
impl UnwindSafe for SharedSource {}
impl RefUnwindSafe for SharedSource {}

#[derive(Clone)]
pub(crate) struct WorkloadIdentityConfig {
    provider: WorkloadIdentityProvider,
    source: SharedSource,
}

impl WorkloadIdentityConfig {
    pub(crate) fn new(
        provider: WorkloadIdentityProvider,
        source: Arc<dyn WorkloadIdentityAttestation>,
    ) -> Self {
        Self {
            provider,
            source: SharedSource(source),
        }
    }

    pub(crate) fn provider(&self) -> WorkloadIdentityProvider {
        self.provider
    }

    pub(crate) fn source(&self) -> &dyn WorkloadIdentityAttestation {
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
    fn provider_wire_names_match_the_python_connector() {
        assert_eq!(WorkloadIdentityProvider::Aws.as_wire(), "AWS");
        assert_eq!(WorkloadIdentityProvider::Azure.as_wire(), "AZURE");
        assert_eq!(WorkloadIdentityProvider::Gcp.as_wire(), "GCP");
        assert_eq!(WorkloadIdentityProvider::Oidc.as_wire(), "OIDC");
    }
}
