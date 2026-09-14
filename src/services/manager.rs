use std::os::unix::process::CommandExt;
use std::time::Duration;
use std::{collections::HashMap, pin::pin};

use tokio::signal::unix::{Signal, SignalKind};
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use crate::Result;
use crate::api::service::{
    self, Metadata, Service, ServiceName, ServiceSpec, ServiceStatus, State, Termination,
};
use crate::{error::Error, services::ManagerCommands};

#[derive(Debug)]
pub struct Manager {
    events_rx: tokio::sync::mpsc::Receiver<ManagerCommands>,
    events_tx: tokio::sync::mpsc::WeakSender<ManagerCommands>,
    services: HashMap<ServiceName, ManagedService>,
    next_shutdown_token: u64,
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
                events_tx: events_tx.clone().downgrade(),
                services: HashMap::default(),
                next_shutdown_token: 1,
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
            ManagerCommands::Start { service, reply } => {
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
                        let runtime_state = RuntimeState::Running { pid: c.id() };
                        self.services.insert(
                            service.metadata.name.clone(),
                            ManagedService {
                                metadata: service.metadata,
                                spec: service.spec,
                                runtime_state,
                            },
                        );
                        reply.send(Ok(status))
                    }
                    Err(e) => reply.send(Err(e.into())),
                };
                if result.is_err() {
                    debug!("failed to send start reply, requester dropped reply receiver");
                }
            }
            ManagerCommands::Get { name, reply } => {
                let result = match self.services.get(&name) {
                    Some(service) => {
                        let status = ServiceStatus::from(&service.runtime_state);
                        Ok(Some(status))
                    }
                    None => Ok(None),
                };
                if reply.send(result).is_err() {
                    debug!("failed to send get reply, requester dropped reply receiver");
                }
            }
            ManagerCommands::Stop { name, reply } => {
                let outcome = match self.services.get_mut(&name) {
                    Some(service) => {
                        match (
                            service.spec.graceful_termination_period,
                            service.runtime_state.clone(),
                        ) {
                            (None, RuntimeState::Running { pid }) => {
                                match kill(pid, KillSignal::Kill) {
                                    Ok(k) => match k {
                                        KillResult::Killed => {
                                            service.runtime_state = RuntimeState::Terminating {
                                                pid,
                                                escalation: None,
                                            };
                                            StopOutcome::Reply(Ok(Some(ServiceStatus {
                                                pid: Some(pid),
                                                state: State::Terminating,
                                            })))
                                        }
                                        KillResult::Gone => StopOutcome::ReapThenReply,
                                    },
                                    Err(e) => StopOutcome::Reply(Err(e)),
                                }
                            }
                            (None, _) => StopOutcome::ReapThenReply,
                            (Some(period), RuntimeState::Running { pid }) => {
                                let now = Instant::now();
                                let deadline = now
                                    .checked_add(Duration::from_secs(period))
                                    .unwrap_or_else(|| now + Duration::from_secs(300));
                                match kill(pid, KillSignal::Term) {
                                    Ok(k) => match k {
                                        KillResult::Killed => {
                                            let shutdown_token = self.next_shutdown_token;
                                            self.next_shutdown_token =
                                                self.next_shutdown_token.saturating_add(1);

                                            service.runtime_state = RuntimeState::Terminating {
                                                pid,
                                                escalation: Some(PendingShutdown {
                                                    token: shutdown_token,
                                                }),
                                            };
                                            let tx = self.events_tx.clone();
                                            let name = name.clone();
                                            tokio::spawn(async move {
                                                tokio::time::sleep_until(deadline).await;

                                                let Some(tx) = tx.upgrade() else {
                                                    return;
                                                };
                                                let _ = tx
                                                    .send(ManagerCommands::EscalateShutdown {
                                                        name,
                                                        token: shutdown_token,
                                                    })
                                                    .await;
                                            });
                                            StopOutcome::Reply(Ok(Some(ServiceStatus {
                                                pid: Some(pid),
                                                state: State::Terminating,
                                            })))
                                        }
                                        KillResult::Gone => StopOutcome::ReapThenReply,
                                    },
                                    Err(e) => StopOutcome::Reply(Err(e)),
                                }
                            }
                            (Some(_), RuntimeState::Terminating { pid, .. }) => {
                                StopOutcome::Reply(Ok(Some(ServiceStatus {
                                    pid: Some(pid),
                                    state: State::Terminating,
                                })))
                            }
                            (Some(_), RuntimeState::Terminated { termination }) => {
                                StopOutcome::Reply(Ok(Some(ServiceStatus {
                                    pid: None,
                                    state: State::Terminated(termination.clone()),
                                })))
                            }
                        }
                    }
                    None => StopOutcome::Reply(Ok(None)),
                };

                let result = match outcome {
                    StopOutcome::Reply(result) => result,
                    StopOutcome::ReapThenReply => match self.reap_all() {
                        Ok(()) => {
                            if let Some(service) = self.services.get(&name) {
                                let status = ServiceStatus::from(&service.runtime_state);
                                Ok(Some(status))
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
            ManagerCommands::EscalateShutdown { name, token } => {
                let Some(service) = self.services.get_mut(&name) else {
                    return Ok(());
                };

                let RuntimeState::Terminating {
                    pid,
                    escalation: Some(escalation),
                } = &service.runtime_state
                else {
                    return Ok(());
                };
                if escalation.token != token {
                    return Ok(());
                }
                let pid = *pid;
                match kill(pid, KillSignal::Kill) {
                    Ok(KillResult::Killed) => {
                        service.runtime_state = RuntimeState::Terminating {
                            pid,
                            escalation: None,
                        };
                    }
                    Ok(KillResult::Gone) => {
                        if let Err(e) = self.reap_all() {
                            error!(%name, %e, "failed to reap after shutdown escalation");
                        }
                    }
                    Err(e) => {
                        error!(%name, %e, "failed to escalate shutdown");
                    }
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
                        let service_pid = match &service.runtime_state {
                            RuntimeState::Running { pid } => *pid,
                            RuntimeState::Terminating { pid, .. } => *pid,
                            RuntimeState::Terminated { .. } => continue,
                        };

                        if service_pid == (pid as u32) {
                            service.runtime_state = RuntimeState::Terminated { termination };
                            info!(
                                "found matching service setting termination {} {:?}",
                                service.metadata.name, service.runtime_state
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

#[derive(Debug, Clone)]
struct ManagedService {
    metadata: Metadata,
    spec: ServiceSpec,
    runtime_state: RuntimeState,
}

#[derive(Debug, Clone)]
enum RuntimeState {
    Running {
        pid: u32,
    },
    Terminating {
        pid: u32,
        escalation: Option<PendingShutdown>,
    },
    Terminated {
        termination: Termination,
    },
}

impl From<&RuntimeState> for ServiceStatus {
    fn from(value: &RuntimeState) -> Self {
        match value {
            RuntimeState::Running { pid } => ServiceStatus {
                pid: Some(*pid),
                state: State::Running,
            },
            RuntimeState::Terminating { pid, .. } => ServiceStatus {
                pid: Some(*pid),
                state: State::Terminating,
            },
            RuntimeState::Terminated { termination } => ServiceStatus {
                pid: None,
                state: State::Terminated(termination.clone()),
            },
        }
    }
}

#[derive(Debug, Clone)]
struct PendingShutdown {
    token: u64,
}

#[derive(Clone, Debug)]
pub struct ManagerHandle {
    events_tx: tokio::sync::mpsc::Sender<ManagerCommands>,
}

impl ManagerHandle {
    pub async fn start(&self, service: Service) -> Result<ServiceStatus> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::Start { service, reply: tx })
            .await?;

        rx.await?
    }
    pub async fn get(&self, name: ServiceName) -> Result<Option<ServiceStatus>> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::Get { name, reply: tx })
            .await?;

        rx.await?
    }
    pub async fn stop(&self, name: ServiceName) -> Result<Option<ServiceStatus>> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::Stop { name, reply: tx })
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
