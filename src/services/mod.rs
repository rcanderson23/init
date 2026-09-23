use crate::api;
use crate::api::attach::TermSize;
use crate::api::service::ServiceName;
use crate::error::Error;
use crate::terminal::ServerAttachment;

pub mod manager;

#[derive(Debug)]
pub(crate) enum ManagerCommands {
    Start {
        service: api::service::Service,
        reply: tokio::sync::oneshot::Sender<Result<api::service::ServiceStatus, Error>>,
    },
    Get {
        name: ServiceName,
        reply: tokio::sync::oneshot::Sender<Result<Option<api::service::ServiceStatus>, Error>>,
    },
    Stop {
        name: ServiceName,
        reply: tokio::sync::oneshot::Sender<Result<Option<api::service::ServiceStatus>, Error>>,
    },
    EscalateShutdown {
        name: ServiceName,
        token: u64,
    },
    Attach {
        name: ServiceName,
        term_size: TermSize,
        reply: tokio::sync::oneshot::Sender<Result<ServerAttachment, Error>>,
    },
    Delete {
        name: ServiceName,
        reply: tokio::sync::oneshot::Sender<Result<Option<()>, Error>>,
    },
}
