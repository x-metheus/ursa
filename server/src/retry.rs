//! Retry only failures explicitly classified by the provider adapter.

const TRANSIENT: &str = "transient: ";
pub const MAX_RETRIES: usize = 2;

pub fn transient(message: impl Into<String>) -> String {
    format!("{TRANSIENT}{}", message.into())
}

pub fn is_transient(message: &str) -> bool {
    message.starts_with(TRANSIENT)
}

pub fn http_status_is_transient(status: u16) -> bool {
    matches!(status, 408 | 429 | 500..=599)
}
