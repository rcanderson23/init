use crate::api;
use crate::error::Error;

pub mod manager;

#[derive(Debug)]
pub enum ManagerCommands {
    StartService {
        service: api::service::Service,
        reply: tokio::sync::oneshot::Sender<Result<api::service::ServiceStatus, Error>>,
    },
    GetService {
        name: api::service::ServiceName,
        reply: tokio::sync::oneshot::Sender<Result<Option<api::service::ServiceStatus>, Error>>,
    },
    StopService {
        name: api::service::ServiceName,
        reply: tokio::sync::oneshot::Sender<Result<Option<api::service::ServiceStatus>, Error>>,
    },
}
