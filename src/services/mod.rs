use crate::api;
use crate::error::Error;

pub mod manager;

#[derive(Debug)]
pub enum ManagerCommands {
    StartService {
        name: api::service::ServiceName,
        spec: api::service::ServiceSpec,
        reply: tokio::sync::oneshot::Sender<Result<api::service::Status, Error>>,
    },
    GetService {
        name: api::service::ServiceName,
        reply: tokio::sync::oneshot::Sender<Result<Option<api::service::Status>, Error>>,
    },
    StopService {
        name: api::service::ServiceName,
        reply: tokio::sync::oneshot::Sender<Result<Option<api::service::Status>, Error>>,
    },
}
