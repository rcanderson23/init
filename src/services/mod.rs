use crate::api;
use crate::error::Error;

pub mod manager;

#[derive(Debug)]
pub enum Events {
    StartService {
        name: api::service::ServiceName,
        command: String,
        args: Vec<String>,
        reply: tokio::sync::oneshot::Sender<Result<api::service::Status, Error>>,
    },
    GetService {
        name: api::service::ServiceName,
        reply: tokio::sync::oneshot::Sender<Result<Option<api::service::Status>, Error>>,
    },
}
