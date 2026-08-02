use std::io;

use anyhow::Error;
use rmcp::service::ClientInitializeError;
use rmcp::transport::auth::AuthError;
use rmcp::transport::streamable_http_client::StreamableHttpError;

use crate::http_client_adapter::StreamableHttpClientAdapterError;

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub(crate) struct ResourceExhaustedError {
    message: String,
}

pub(crate) fn resource_exhausted_io_error(message: impl Into<String>) -> io::Error {
    io::Error::other(ResourceExhaustedError {
        message: message.into(),
    })
}

/// Returns whether an RMCP client error indicates that authentication is required.
///
/// This does not distinguish first-time login from reauthentication.
/// Streamable HTTP initialization errors are stored inside RMCP's dynamic
/// transport error, which is not part of the standard error source chain.
pub fn is_authentication_required_error(error: &Error) -> bool {
    error.chain().any(|source| {
        source
            .downcast_ref::<AuthError>()
            .is_some_and(auth_error_requires_authentication)
            || source
                .downcast_ref::<ClientInitializeError>()
                .is_some_and(client_initialize_error_requires_authentication)
    })
}

/// Returns whether an RMCP client error represents local file-descriptor exhaustion.
///
/// This covers both proactive local-stdio budget refusals and operating-system
/// `EMFILE`/`ENFILE` spawn failures without relying on rendered error strings.
pub fn is_resource_exhaustion_error(error: &Error) -> bool {
    error.chain().any(is_resource_exhaustion_source)
}

fn is_resource_exhaustion_source(source: &(dyn std::error::Error + 'static)) -> bool {
    if source.downcast_ref::<ResourceExhaustedError>().is_some() {
        return true;
    }

    let Some(io_error) = source.downcast_ref::<io::Error>() else {
        return false;
    };

    #[cfg(unix)]
    if matches!(io_error.raw_os_error(), Some(code) if code == libc::EMFILE || code == libc::ENFILE)
    {
        return true;
    }

    // Windows ERROR_TOO_MANY_OPEN_FILES.
    #[cfg(windows)]
    if io_error.raw_os_error() == Some(4) {
        return true;
    }

    // `io::Error::source()` skips a custom `Error::other` payload.
    io_error
        .get_ref()
        .is_some_and(|source| is_resource_exhaustion_source(source))
}

fn client_initialize_error_requires_authentication(error: &ClientInitializeError) -> bool {
    let ClientInitializeError::TransportError { error, .. } = error else {
        return false;
    };

    error
        .error
        .downcast_ref::<StreamableHttpError<StreamableHttpClientAdapterError>>()
        .is_some_and(|error| {
            matches!(
                error,
                StreamableHttpError::Auth(auth_error)
                    if auth_error_requires_authentication(auth_error)
            )
        })
}

fn auth_error_requires_authentication(error: &AuthError) -> bool {
    matches!(
        error,
        AuthError::AuthorizationRequired | AuthError::TokenExpired
    )
}

#[cfg(test)]
#[path = "startup_error_tests.rs"]
mod tests;
