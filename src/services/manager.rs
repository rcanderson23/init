use std::{collections::HashMap, pin::pin};

use tokio::signal::unix::SignalKind;
use tracing::{error, info};

use crate::api::service::{self, ServiceName, Status};
use crate::{api::service::ServiceSpec, error::Error, services::Events};

#[derive(Debug)]
pub struct Manager {
    events_rx: tokio::sync::mpsc::Receiver<Events>,
    services: HashMap<ServiceName, Status>,
}

impl Manager {
    pub fn start() -> Result<ManagerHandle, Error> {
        let (events_tx, events_rx) = tokio::sync::mpsc::channel(32);
        tokio::spawn(
            Self {
                events_rx,
                services: HashMap::default(),
            }
            .run(),
        );
        Ok(ManagerHandle { events_tx })
    }

    pub async fn run(mut self) -> Result<(), Error> {
        let mut sigchld = pin!(tokio::signal::unix::signal(SignalKind::child())?);
        loop {
            tokio::select! {
                event = self.events_rx.recv() => {
                    match event {
                        Some(event) => self.handle_event(event)?,
                        None => break,
                    }
                }

                _ = sigchld.recv() => {
                        self.reap_all()
                }
            }
        }
        Ok(())
    }

    fn handle_event(&mut self, event: Events) -> Result<(), Error> {
        match event {
            Events::StartService {
                name,
                command,
                args,
                reply,
            } => {
                let mut cmd = std::process::Command::new(command);
                cmd.args(args)
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped());
                let result = match cmd.spawn() {
                    Ok(c) => {
                        let info = Status {
                            pid: Some(c.id()),
                            state: service::State::Running,
                        };
                        self.services.insert(name, info.clone());
                        reply.send(Ok(info))
                    }
                    Err(e) => reply.send(Err(e.into())),
                };
                if result.is_err() {
                    error!("failed to send reply, receiver closed");
                    return Err(Error::ChannelClosed);
                }
            }
        }
        Ok(())
    }

    fn reap_all(&self) {
        info!("recieved SIGCHLD");
    }
}

#[derive(Clone, Debug)]
pub struct ManagerHandle {
    events_tx: tokio::sync::mpsc::Sender<Events>,
}

impl ManagerHandle {
    pub async fn start(&mut self, name: ServiceName, spec: ServiceSpec) -> Result<Status, Error> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(Events::StartService {
                name,
                command: spec.command,
                args: spec.args,
                reply: tx,
            })
            .await?;

        rx.await?
    }
}
