use std::os::unix::process::CommandExt;
use std::{collections::HashMap, pin::pin};

use tokio::signal::unix::{Signal, SignalKind};
use tracing::{debug, error, info, warn};

use crate::Result;
use crate::api::service::{self, Service, ServiceName, ServiceStatus, Termination};
use crate::{error::Error, services::ManagerCommands};

#[derive(Debug)]
pub struct Manager {
    events_rx: tokio::sync::mpsc::Receiver<ManagerCommands>,
    services: HashMap<ServiceName, Service>,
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
            ManagerCommands::StartService { mut service, reply } => {
                if self.services.contains_key(&service.metadata.name) {
                    if reply
                        .send(Err(Error::Exists(service.metadata.name)))
                        .is_err()
                    {
                        debug!("failed to send start reply, requester dropped reply receiver");
                    };
                    return Ok(());
                }
                let mut cmd = std::process::Command::new(&service.spec.command);

                // kill relies on this being set to target the process group and not just the parent
                // PID
                // TODO: cgroupsv2 is the better solution here for killing the process groups as the
                // group may outlive the parent
                cmd.process_group(0);
                cmd.args(&service.spec.args)
                    .stdout(std::process::Stdio::inherit())
                    .stderr(std::process::Stdio::inherit());
                let result = match cmd.spawn() {
                    Ok(c) => {
                        let status = ServiceStatus {
                            pid: Some(c.id()),
                            state: service::State::Running,
                        };
                        service.status = status.clone();
                        self.services.insert(service.metadata.name.clone(), service);
                        reply.send(Ok(status))
                    }
                    Err(e) => reply.send(Err(e.into())),
                };
                if result.is_err() {
                    debug!("failed to send start reply, requester dropped reply receiver");
                }
            }
            ManagerCommands::GetService { name, reply } => {
                let result = match self.services.get(&name) {
                    Some(s) => Ok(Some(s.status.clone())),
                    None => Ok(None),
                };
                if reply.send(result).is_err() {
                    debug!("failed to send get reply, requester dropped reply receiver");
                }
            }
            ManagerCommands::StopService { name, reply } => {
                let outcome = match self.services.get_mut(&name) {
                    Some(service) => match service.status.pid {
                        Some(pid) => match kill(pid, KillSignal::Kill) {
                            Ok(KillResult::Killed) => {
                                service.status.state = service::State::Terminating;
                                StopOutcome::Reply(Ok(Some(service.status.clone())))
                            }
                            Ok(KillResult::Gone) => StopOutcome::ReapThenReply,
                            Err(e) => StopOutcome::Reply(Err(e)),
                        },
                        None => {
                            if matches!(service.status.state, service::State::Terminated(_)) {
                                StopOutcome::Reply(Ok(Some(service.status.clone())))
                            } else {
                                StopOutcome::Reply(Err(Error::ServiceTerminated))
                            }
                        }
                    },
                    None => StopOutcome::Reply(Ok(None)),
                };

                let result = match outcome {
                    StopOutcome::Reply(result) => result,
                    StopOutcome::ReapThenReply => match self.reap_all() {
                        Ok(()) => {
                            if let Some(service) = self.services.get(&name).cloned() {
                                Ok(Some(service.status))
                            } else {
                                Ok(None)
                            }
                        }
                        Err(e) => Err(e),
                    },
                };

                if reply.send(result).is_err() {
                    debug!("failed to send stop reply, requester dropped reply receiver");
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

                    for service in self.services.values_mut() {
                        if service.status.pid == Some(pid as u32) {
                            service.status.state = service::State::Terminated(termination);
                            service.status.pid = None;
                            info!(
                                "found matching service setting termination {} {:?}",
                                service.metadata.name, service.status
                            );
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
        // SAFETY: prctl takes ulong arguments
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
    pub async fn start(&self, service: Service) -> Result<ServiceStatus> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::StartService { service, reply: tx })
            .await?;

        rx.await?
    }
    pub async fn get(&self, name: ServiceName) -> Result<Option<ServiceStatus>> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::GetService { name, reply: tx })
            .await?;

        rx.await?
    }
    pub async fn stop(&self, name: ServiceName) -> Result<Option<ServiceStatus>> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::StopService { name, reply: tx })
            .await?;

        rx.await?
    }
}

enum KillSignal {
    Term,
    Kill,
}

enum KillResult {
    Killed,
    Gone,
}

enum StopOutcome {
    Reply(Result<Option<ServiceStatus>>),
    ReapThenReply,
}

fn kill(pid: u32, signal: KillSignal) -> Result<KillResult> {
    let kill = match signal {
        KillSignal::Term => libc::SIGTERM,
        KillSignal::Kill => libc::SIGKILL,
    };
    let pid = libc::pid_t::try_from(pid).map_err(|_| Error::InvalidPid(pid))?;
    // SAFETY: A valid pid and kill signal are passed. We rely on the process group
    // being the pid of the process we spawn. Negative pid value targets the process group.
    let ret = unsafe { libc::kill(-pid, kill) };
    if ret == -1 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Ok(KillResult::Gone);
        }
        return Err(err.into());
    }
    Ok(KillResult::Killed)
}
