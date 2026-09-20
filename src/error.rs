use thiserror::Error;

use crate::api::service::ServiceName;

#[derive(Error, Debug)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error("channel is closed")]
    ChannelClosed,

    #[error("service {0} already exists")]
    Exists(ServiceName),

    #[error("service is already terminated")]
    ServiceTerminated,

    #[error("invalid pid conversion: {0}")]
    InvalidPid(u32),

    #[error("client already attached to service")]
    ActiveAttachment,

    #[error("service not found")]
    ServiceNotFound,

    #[error("service not configured with pty")]
    NoPty,
}

impl<T> From<tokio::sync::mpsc::error::SendError<T>> for Error {
    fn from(_: tokio::sync::mpsc::error::SendError<T>) -> Self {
        Self::ChannelClosed
    }
}

impl From<tokio::sync::oneshot::error::RecvError> for Error {
    fn from(_: tokio::sync::oneshot::error::RecvError) -> Self {
        Self::ChannelClosed
    }
}
