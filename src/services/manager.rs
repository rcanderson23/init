use std::os::unix::process::CommandExt;
use std::time::Duration;
use std::{collections::HashMap, pin::pin};

use tokio::signal::unix::{Signal, SignalKind};
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use crate::api::attach::TermSize;
use crate::api::service::{
    self, Metadata, Service, ServiceName, ServiceSpec, ServiceStatus, State, Termination,
};
use crate::terminal::{Pty, ServerAttachment, TermHandle};
use crate::{Result, terminal};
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
                        Some(event) => self.handle_command(event)?,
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

    fn start_service(&mut self, service: Service) -> Result<ServiceStatus> {
        if self.services.contains_key(&service.metadata.name) {
            return Err(Error::Exists(service.metadata.name));
        }
        let mut cmd = std::process::Command::new(&service.spec.command);
        cmd.args(&service.spec.args);
        let pty = if service.spec.pty {
            Some(Pty::new()?)
        } else {
            None
        };
        if let Some(pty) = &pty {
            let pts = pty.open_pts()?;
            let (stdin, stdout, stderr) = pts.into_stdio()?;

            cmd.stdin(stdin).stdout(stdout).stderr(stderr);

            // TODO: replace this with user env and fallback if missing?
            cmd.env("TERM", "xterm-256color");

            // SAFETY: only async-signal-safe functions are called inside
            unsafe {
                cmd.pre_exec(|| {
                    if libc::setsid() == -1 {
                        return Err(std::io::Error::last_os_error());
                    }

                    // fd 0 is pts configured on the process' stdin
                    if libc::ioctl(libc::STDIN_FILENO, libc::TIOCSCTTY, 0 as libc::c_int) == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                })
            };
        } else {
            // kill relies on this being set to target the process group and not just the parent
            // PID
            // TODO: cgroupsv2 is the better solution here for killing the process groups as the
            // group may outlive the parent
            cmd.process_group(0);
            cmd.stdout(std::process::Stdio::inherit())
                .stderr(std::process::Stdio::inherit());
        }

        match cmd.spawn() {
            Ok(c) => {
                let status = ServiceStatus {
                    pid: Some(c.id()),
                    state: service::State::Running,
                };
                let runtime_state = RuntimeState::Running { pid: c.id() };
                // TODO: replace with terminal handle
                let term_handle = if let Some(pty) = pty {
                    Some(terminal::Terminal::start(pty)?)
                } else {
                    None
                };
                self.services.insert(
                    service.metadata.name.clone(),
                    ManagedService {
                        metadata: service.metadata,
                        spec: service.spec,
                        runtime_state,
                        term_handle,
                        deletion_pending: false,
                    },
                );
                Ok(status)
            }
            Err(e) => Err(e.into()),
        }
    }

    fn get_service(&self, name: &ServiceName) -> Option<ServiceStatus> {
        match self.services.get(name) {
            Some(service) => {
                let status = ServiceStatus::from(&service.runtime_state);
                Some(status)
            }
            None => None,
        }
    }

    fn schedule_escalation(&mut self, name: ServiceName, deadline: Instant) -> PendingShutdown {
        let token = self.next_shutdown_token;
        if self.next_shutdown_token == u64::MAX {
            self.next_shutdown_token = u64::MIN;
        } else {
            self.next_shutdown_token = self.next_shutdown_token.saturating_add(1);
        }
        let tx = self.events_tx.clone();

        tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;

            let Some(tx) = tx.upgrade() else {
                return;
            };
            let _ = tx
                .send(ManagerCommands::EscalateShutdown { name, token })
                .await;
        });

        PendingShutdown { token }
    }

    fn stop_service(&mut self, name: &ServiceName) -> Result<Option<ServiceStatus>> {
        let Some(service) = self.services.get_mut(name) else {
            return Ok(None);
        };
        let pid = match &service.runtime_state {
            RuntimeState::Running { pid } => *pid,
            _ => return Ok(Some(ServiceStatus::from(&service.runtime_state))),
        };

        let deadline = service.spec.graceful_termination_period.map(|period| {
            let now = Instant::now();
            now.checked_add(Duration::from_secs(period))
                .unwrap_or_else(|| now + Duration::from_secs(300))
        });

        let signal = if deadline.is_some() {
            KillSignal::Term
        } else {
            KillSignal::Kill
        };

        if matches!(kill(pid, signal)?, KillResult::Gone) {
            self.reap_all()?;
            return Ok(self.get_service(name));
        }

        let escalation = deadline.map(|d| self.schedule_escalation(name.clone(), d));

        let Some(service) = self.services.get_mut(name) else {
            return Ok(None);
        };
        service.runtime_state = RuntimeState::Terminating { pid, escalation };

        Ok(Some(ServiceStatus::from(&service.runtime_state)))
    }

    fn escalate_shutdown(&mut self, name: &ServiceName, token: u64) -> Result<()> {
        let Some(service) = self.services.get_mut(name) else {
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
                Ok(())
            }
            Ok(KillResult::Gone) => self.reap_all(),
            Err(e) => Err(e),
        }
    }

    fn delete_service(&mut self, name: &ServiceName) -> Result<Option<()>> {
        let Some(service) = self.services.get_mut(name) else {
            return Ok(None);
        };

        match service.runtime_state {
            RuntimeState::Running { .. } => {
                service.deletion_pending = true;
                let _ = self.stop_service(name);
            }
            RuntimeState::Terminating { .. } => {
                service.deletion_pending = true;
            }
            RuntimeState::Terminated { .. } => {
                self.services.remove(name);
            }
        }

        Ok(Some(()))
    }

    fn handle_command(&mut self, event: ManagerCommands) -> Result<()> {
        match event {
            ManagerCommands::Start { service, reply } => {
                let result = self.start_service(service);
                if reply.send(result).is_err() {
                    debug!("failed to send start reply, requester dropped reply receiver");
                }
            }
            ManagerCommands::Get { name, reply } => {
                let result = self.get_service(&name);
                if reply.send(Ok(result)).is_err() {
                    debug!("failed to send get reply, requester dropped reply receiver");
                }
            }
            ManagerCommands::Stop { name, reply } => {
                let result = self.stop_service(&name);
                if reply.send(result).is_err() {
                    debug!("failed to send stop reply, requester dropped reply receiver");
                }
            }
            ManagerCommands::EscalateShutdown { name, token } => {
                if let Err(e) = self.escalate_shutdown(&name, token) {
                    error!(%e, "{name} failed to escalate shutdown");
                }
            }
            ManagerCommands::Attach {
                name,
                term_size,
                reply,
            } => {
                let Some(service) = self.services.get(&name) else {
                    let _ = reply.send(Err(Error::ServiceNotFound));
                    return Ok(());
                };

                if matches!(service.runtime_state, RuntimeState::Terminated { .. }) {
                    let _ = reply.send(Err(Error::ServiceTerminated));
                    return Ok(());
                }

                let Some(term_handle) = service.term_handle.clone() else {
                    let _ = reply.send(Err(Error::NoPty));
                    return Ok(());
                };

                tokio::spawn(async move {
                    let (pty_attachment, server_attachent) = terminal::create_attachment_pair();

                    if let Err(e) = term_handle.attach(pty_attachment, term_size).await {
                        let _ = reply.send(Err(e));
                        return;
                    };
                    if reply.send(Ok(server_attachent)).is_err() {
                        debug!("failed to send attach reply, requester dropped reply receiver");
                    }
                });
            }
            ManagerCommands::Delete { name, reply } => {
                let result = self.delete_service(&name);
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

                    let mut terminating_name = None;
                    for (name, service) in self.services.iter_mut() {
                        let service_pid = match &service.runtime_state {
                            RuntimeState::Running { pid, .. } => *pid,
                            RuntimeState::Terminating { pid, .. } => *pid,
                            RuntimeState::Terminated { .. } => continue,
                        };

                        if service_pid == (pid as u32) {
                            service.runtime_state = RuntimeState::Terminated { termination };
                            info!(
                                "found matching service setting termination {} {:?}",
                                service.metadata.name, service.runtime_state
                            );
                            if service.deletion_pending {
                                terminating_name = Some(name.clone());
                            }
                            break;
                        }
                    }
                    if let Some(name) = terminating_name {
                        self.services.remove(&name);
                        info!(%name, "service deleted");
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
    term_handle: Option<TermHandle>,
    deletion_pending: bool,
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

    pub async fn delete(&self, name: ServiceName) -> Result<Option<()>> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::Delete { name, reply: tx })
            .await?;

        rx.await?
    }

    pub async fn attach(&self, name: ServiceName, term_size: TermSize) -> Result<ServerAttachment> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        self.events_tx
            .send(ManagerCommands::Attach {
                name,
                term_size,
                reply: tx,
            })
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
