use std::pin::pin;

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};
use tracing::error;

use crate::Result;
use crate::api::attach::TermSize;
use crate::error::Error;
use crate::terminal::Pty;

#[derive(Debug)]
enum TerminalEvent {
    Input(Option<Bytes>),
    Control(Option<ClientControl>),
    Read(Result<usize>),
    Write(Result<usize>),
    Command(Option<TermCommand>),
}

#[derive(Debug)]
pub struct Terminal {
    pty: Pty,
    rx: mpsc::Receiver<TermCommand>,
    attachment: Option<PtyAttachment>,
}

impl Terminal {
    pub fn start(pty: Pty) -> Result<TermHandle> {
        let (tx, rx) = mpsc::channel(16);
        let term_handle = TermHandle { tx };

        let term = Terminal {
            pty,
            rx,
            attachment: None,
        };

        // TODO: handle errors/task?
        tokio::spawn(term.run());

        Ok(term_handle)
    }

    async fn run(self) -> Result<()> {
        let Terminal {
            pty,
            rx,
            mut attachment,
        } = self;
        let mut output = [0u8; 4096];
        let mut pending: Vec<u8> = Vec::new();
        let mut offset = 0;

        let mut rx = pin!(rx);
        loop {
            let result = {
                let (input_rx, control_rx) = match attachment.as_mut() {
                    Some(active) => (Some(&mut active.client_rx), Some(&mut active.control_rx)),
                    None => (None, None),
                };
                let input = async {
                    match input_rx {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending::<Option<Bytes>>().await,
                    }
                };
                let control = async {
                    match control_rx {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending::<Option<ClientControl>>().await,
                    }
                };
                tokio::select! {
                    bytes = input, if pending.is_empty() => TerminalEvent::Input(bytes),
                    message = control => TerminalEvent::Control(message),
                    result = pty.read(&mut output) => TerminalEvent::Read(result),
                    result = pty.write(&pending[offset..]), if offset < pending.len() => TerminalEvent::Write(result),
                    result = rx.recv() => TerminalEvent::Command(result),
                }
            };
            match result {
                TerminalEvent::Input(bytes) => {
                    if let Some(bytes) = bytes {
                        pending = bytes.to_vec();
                    } else {
                        detach_pty(&pty, &mut attachment, &mut pending, &mut offset);
                    }
                }
                TerminalEvent::Control(client_control) => match client_control {
                    Some(cc) => match cc {
                        ClientControl::Resize(term_size) => {
                            if let Err(e) = pty.resize(term_size) {
                                error!(%e, "failed to resize terminal");
                            }
                        }
                        ClientControl::Detach => {
                            detach_pty(&pty, &mut attachment, &mut pending, &mut offset);
                        }
                    },
                    None => {
                        detach_pty(&pty, &mut attachment, &mut pending, &mut offset);
                    }
                },
                TerminalEvent::Read(result) => match result {
                    Ok(0) => {
                        close_pty(&mut attachment, &mut pending, &mut offset);
                        return Ok(());
                    }
                    Ok(n) => {
                        let disconnect = if let Some(active) = attachment.as_ref() {
                            let frame = ServerFrame::Output(Bytes::copy_from_slice(&output[..n]));
                            active.server_tx.try_send(frame).is_err()
                        } else {
                            false
                        };
                        if disconnect {
                            detach_pty(&pty, &mut attachment, &mut pending, &mut offset);
                        }
                    }
                    Err(Error::Io(e)) if e.raw_os_error() == Some(libc::EIO) => {
                        close_pty(&mut attachment, &mut pending, &mut offset);
                        return Ok(());
                    }
                    Err(e) => {
                        error!(%e, "failed to read pty");
                        close_pty(&mut attachment, &mut pending, &mut offset);
                        return Err(e);
                    }
                },
                TerminalEvent::Write(result) => match result {
                    Ok(n) => {
                        if n == 0 {
                            close_pty(&mut attachment, &mut pending, &mut offset);
                            return Err(Error::Io(std::io::ErrorKind::WriteZero.into()));
                        }
                        offset += n;
                        if offset == pending.len() {
                            offset = 0;
                            pending.clear();
                        }
                    }
                    Err(e) => {
                        error!(%e, "failed to write pty");
                        close_pty(&mut attachment, &mut pending, &mut offset);
                        return Err(e);
                    }
                },
                TerminalEvent::Command(term_command) => match term_command {
                    Some(command) => match command {
                        TermCommand::Attach {
                            attachment: a,
                            term_size,
                            reply,
                        } => {
                            if attachment.is_some() {
                                if reply.send(Err(Error::ActiveAttachment)).is_err() {
                                    error!("failed to send active attachment error response");
                                }
                                continue;
                            }
                            attachment = Some(a);
                            // TODO: what is proper response here if resize fails? Have the client
                            // send it again?
                            if let Err(e) = pty.resize(term_size) {
                                error!(%e, "failed to resize terminal on attach");
                            };
                            if reply.send(Ok(())).is_err() {
                                detach_pty(&pty, &mut attachment, &mut pending, &mut offset);
                            };
                        }
                    },
                    None => break,
                },
            }
        }
        Ok(())
    }
}

fn detach_pty(
    pty: &Pty,
    attachment: &mut Option<PtyAttachment>,
    pending: &mut Vec<u8>,
    offset: &mut usize,
) {
    if let Err(e) = pty.resize(TermSize::default()) {
        error!(%e, "failed to resize terminal on detach");
    }
    clear_pty(attachment, pending, offset);
}

fn clear_pty(attachment: &mut Option<PtyAttachment>, pending: &mut Vec<u8>, offset: &mut usize) {
    *attachment = None;
    pending.clear();
    *offset = 0;
}

fn close_pty(attachment: &mut Option<PtyAttachment>, pending: &mut Vec<u8>, offset: &mut usize) {
    if let Some(attach) = attachment.take() {
        let _ = attach.server_tx.try_send(ServerFrame::Closed);
    }

    clear_pty(attachment, pending, offset);
}

#[derive(Clone, Debug)]
pub struct TermHandle {
    tx: mpsc::Sender<TermCommand>,
}

impl TermHandle {
    pub async fn attach(&self, attachment: PtyAttachment, term_size: TermSize) -> Result<()> {
        let (reply, receiver) = oneshot::channel();
        self.tx
            .send(TermCommand::Attach {
                attachment,
                term_size,
                reply,
            })
            .await?;
        receiver.await?
    }
}

#[derive(Debug)]
pub enum TermCommand {
    Attach {
        attachment: PtyAttachment,
        term_size: TermSize,
        reply: oneshot::Sender<Result<()>>,
    },
}

#[derive(Debug)]
pub struct PtyAttachment {
    pub client_rx: mpsc::Receiver<Bytes>,
    pub control_rx: mpsc::Receiver<ClientControl>,
    pub server_tx: mpsc::Sender<ServerFrame>,
}

#[derive(Debug)]
pub struct ServerAttachment {
    pub client_tx: mpsc::Sender<Bytes>,
    pub control_tx: mpsc::Sender<ClientControl>,
    pub server_rx: mpsc::Receiver<ServerFrame>,
}

#[derive(Debug)]
pub enum ClientControl {
    Resize(TermSize),
    Detach,
}

#[derive(Debug)]
pub enum ServerFrame {
    Output(Bytes),
    Closed,
    Error(Bytes),
}
