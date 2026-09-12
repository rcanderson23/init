use std::{collections::HashMap, pin::pin};

use tokio::signal::unix::{Signal, SignalKind};
use tracing::{debug, error, info, warn};

use crate::Result;
use crate::api::service::{self, ServiceName, Status, Termination};
use crate::{api::service::ServiceSpec, error::Error, services::ManagerCommands};

#[derive(Debug)]
pub struct Manager {
    events_rx: tokio::sync::mpsc::Receiver<ManagerCommands>,
    services: HashMap<ServiceName, Status>,
}

impl Manager {
    pub fn start() -> Result<(ManagerHandle, tokio::task::JoinHandle<Result<()>>)> {
        if let Err(e) = enable_subreaper() {
            warn!(%e, "failed to enable subreaper");
        }

        let (events_tx, events_rx) = tokio::sync::mpsc::channel(32);
        let sigchld = tokio::signal::unix::signal(SignalKind::child())?;
        let task = tokio::spawn(
            Self {
                events_rx,
                services: HashMap::default(),
            }
            .run(sigchld),
        );
        Ok((ManagerHandle { events_tx }, task))
    }

    pub async fn run(mut self, sigchld: Signal) -> Result<()> {
        let mut sigchld = pin!(sigchld);
        loop {
            tokio::select! {
                event = self.events_rx.recv() => {
                    match event {
                        Some(event) => self.handle_event(event)?,
                        None => break,
                    }
                }

                _ = sigchld.recv() => {
                        info!("recieved SIGCHLD; reaping all");
                        if let Err(e) = self.reap_all() {
                            error!(%e, "error encountered reaping children");
                        }
                }
            }
        }
        Ok(())
    }

    fn handle_event(&mut self, event: ManagerCommands) -> Result<()> {
        match event {
            ManagerCommands::StartService { name, spec, reply } => {
                if self.services.contains_key(&name) {
                    if reply.send(Err(Error::Exists(name))).is_err() {
                        debug!("failed to send start reply, requester dropped reply receiver");
                    };
                    return Ok(());
                }
                let mut cmd = std::process::Command::new(spec.command);
                cmd.args(spec.args)
                    .stdout(std::process::Stdio::inherit())
                    .stderr(std::process::Stdio::inherit());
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
                    debug!("failed to send start reply, requester dropped reply receiver");
                }
            }
            ManagerCommands::GetService { name, reply } => {
                let result = match self.services.get(&name) {
                    Some(s) => Ok(Some(s.clone())),
                    None => Ok(None),
                };
                if reply.send(result).is_err() {
                    debug!("failed to send get reply, requester dropped reply receiver");
                }
            }
        }
        Ok(())
    }

    // Reaps until no exited children remain
    fn reap_all(&mut self) -> Result<()> {
        loop {
            let mut status = 0;

            // SAFETY: status is valid reference to i32
            match unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) } {
                -1 => {
                    let error = std::io::Error::last_os_error();

                    match error.raw_os_error() {
                        Some(libc::ECHILD) => return Ok(()),
                        Some(libc::EINTR) => continue,
                        _ => return Err(error.into()),
                    }
                }

                0 => return Ok(()),

                pid => {
                    let termination = match status {
                        s if libc::WIFEXITED(s) => Termination::Exited {
                            exit_code: libc::WEXITSTATUS(s),
                        },
                        s if libc::WIFSIGNALED(s) => Termination::Signaled {
                            signal: libc::WTERMSIG(s),
                        },
                        _ => continue,
                    };

                    for status in self.services.values_mut() {
                        if status.pid == Some(pid as u32) {
                            status.state = service::State::Terminated(termination);
                            status.pid = None;
                            info!("found matching service setting termination {:?}", status);
                            break;
                        }
                    }
                }
            }
        }
    }
}

fn enable_subreaper() -> Result<()> {
    if matches!(
        // SAFETY: prctl takes uint arguments
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1 as libc::c_ulong) },
        -1
    ) {
        return Err(Error::Io(std::io::Error::last_os_error()));
    };
    Ok(())
}

#[derive(Clone, Debug)]
pub struct ManagerHandle {
    events_tx: tokio::sync::mpsc::Sender<ManagerCommands>,
}

impl ManagerHandle {
    pub async fn start(&mut self, name: ServiceName, spec: ServiceSpec) -> Result<Status> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::StartService {
                name,
                spec,
                reply: tx,
            })
            .await?;

        rx.await?
    }
    pub async fn get(&mut self, name: ServiceName) -> Result<Option<Status>> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::GetService { name, reply: tx })
            .await?;

        rx.await?
    }
}
