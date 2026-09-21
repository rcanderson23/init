use std::os::fd::{AsRawFd, RawFd};

use bytes::Bytes;
use init::api::attach::{RequestFrame, ResponseFrame};
use tokio::io::AsyncWriteExt;
use tokio::io::unix::AsyncFd;
use tokio::signal::unix::SignalKind;
use tokio::sync::mpsc::{Receiver, Sender};

const TERMINAL_RESTORE: &str = concat!(
    "\x1b[0m",     // Reset SGR attributes (colors, bold, etc.).
    "\x1b[?25h",   // Show the cursor.
    "\x1b[ q",     // Reset cursor style to the terminal default.
    "\x1b[?1l",    // Disable application cursor-key mode.
    "\x1b>",       // Select numeric keypad mode.
    "\x1b[?1000l", // Disable X10 mouse reporting.
    "\x1b[?1002l", // Disable button-event mouse reporting.
    "\x1b[?1003l", // Disable any-event mouse reporting.
    "\x1b[?1006l", // Disable SGR extended mouse reporting.
    "\x1b[?2004l", // Disable bracketed paste mode.
    "\r\n\r\n",    // Move to a fresh line after restoring the terminal.
);

pub(crate) async fn restore_terminal() -> std::io::Result<()> {
    let mut stdout = tokio::io::stdout();
    stdout.write_all(TERMINAL_RESTORE.as_bytes()).await?;
    stdout.flush().await
}

pub(crate) async fn watch_sigwinch(
    input_tx: Sender<RequestFrame>,
    fd: RawFd,
) -> std::io::Result<()> {
    let mut sigwinch = tokio::signal::unix::signal(SignalKind::window_change())?;

    while sigwinch.recv().await.is_some() {
        let term_size = init::terminal::terminal_size(fd)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::UnexpectedEof, e))?;

        if input_tx
            .send(RequestFrame::Resize(term_size))
            .await
            .is_err()
        {
            return Err(std::io::ErrorKind::BrokenPipe.into());
        }
    }
    Ok(())
}

pub(crate) async fn drive_terminal_io(
    stdin: StdinFd,
    input_tx: Sender<RequestFrame>,
    mut output_rx: Receiver<ResponseFrame>,
) -> std::io::Result<()> {
    // TODO: replace this with AsyncFd
    // let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();

    let stdin = async {
        let mut buf = [0u8; 4096];

        loop {
            let n = stdin.read(&mut buf).await?;
            if n == 0 {
                let _ = input_tx.send(RequestFrame::Detach).await;
                break;
            }

            // Ctrl-]
            if buf[..n] == [0x1d] {
                let _ = input_tx.send(RequestFrame::Detach).await;
                continue;
            }
            if input_tx
                .send(RequestFrame::Input(Bytes::copy_from_slice(&buf[..n])))
                .await
                .is_err()
            {
                break;
            }
        }
        Ok::<_, std::io::Error>(())
    };
    let stdout = async {
        while let Some(frame) = output_rx.recv().await {
            match frame {
                ResponseFrame::Output(bytes) => {
                    stdout.write_all(&bytes).await?;
                    stdout.flush().await?;
                }
                ResponseFrame::Closed => break,
                ResponseFrame::Error(e) => {
                    stdout.write_all(e.as_bytes()).await?;
                    stdout.flush().await?;
                    break;
                }
            }
        }

        Ok::<_, std::io::Error>(())
    };

    tokio::select! {
        result = stdin => {
            if let Err(e) = result {
                eprint!("terminal io exited: {e}")
            }
        }
        result = stdout => {
            if let Err(e) = result {
                eprint!("client io exited: {e}")
            }
        }
    }

    Ok(())
}

pub(crate) struct StdinFd(AsyncFd<RawFd>);

impl StdinFd {
    pub fn new() -> Result<Self, std::io::Error> {
        let stdin = std::io::stdin();
        let fd = stdin.as_raw_fd();

        // SAFETY: fd is valid
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags == -1 {
            return Err(std::io::Error::last_os_error());
        }

        // SAFETY: fd is valid and flags came from F_GETFL.
        if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } == -1 {
            return Err(std::io::Error::last_os_error());
        }

        let fd = AsyncFd::new(fd)?;
        Ok(Self(fd))
    }

    pub async fn read(&self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let mut guard = self.0.readable().await?;
            let result = guard.try_io(|inner| {
                let fd = inner.as_raw_fd();

                // SAFETY: fd is owned and buffer is initialized and valid pointer passed
                let read = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };

                if read == -1 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(read as usize)
                }
            });
            match result {
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Ok(result) => return result,
                Err(_) => continue,
            };
        }
    }
}

impl AsRawFd for StdinFd {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}
