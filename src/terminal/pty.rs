use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};
use std::process::Stdio;
use std::task::{Poll, ready};

use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::Result;

#[derive(Debug)]
pub struct Pty(AsyncFd<OwnedFd>);

impl Pty {
    pub fn new() -> Result<Self> {
        let flags = libc::O_RDWR | libc::O_NOCTTY | libc::O_NONBLOCK | libc::O_CLOEXEC;
        // SAFETY: posix_openpt only takes flags returns a file descriptor
        let fd = unsafe { libc::posix_openpt(flags) };

        if fd == -1 {
            return Err(std::io::Error::last_os_error().into());
        }

        // SAFETY: fd is valid and newly opened
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };

        // SAFETY: grantpt is passed a valid file descriptor
        if unsafe { libc::grantpt(fd.as_raw_fd()) } == -1 {
            return Err(std::io::Error::last_os_error().into());
        }

        // SAFETY: unlockpt is passed a valid file descriptor
        if unsafe { libc::unlockpt(fd.as_raw_fd()) } == -1 {
            return Err(std::io::Error::last_os_error().into());
        }

        Ok(Self(AsyncFd::new(fd)?))
    }

    pub fn open_pts(&self) -> Result<Pts> {
        let flags = libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC;

        // SAFETY:
        let fd = unsafe { libc::ioctl(self.0.as_raw_fd(), libc::TIOCGPTPEER, flags) };
        if fd == -1 {
            return Err(std::io::Error::last_os_error().into());
        }

        // SAFETY: file descriptor is newly created and not owned anywhere else
        Ok(Pts(unsafe { OwnedFd::from_raw_fd(fd) }))
    }
}

impl AsyncRead for Pty {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            let mut guard = ready!(self.0.poll_read_ready(cx))?;
            let result = guard.try_io(|inner| {
                let unfilled = buf.initialize_unfilled();
                let fd = inner.as_raw_fd();

                // SAFETY: fd is owned and buffer is initialized and valid pointer passed
                let read = unsafe { libc::read(fd, unfilled.as_mut_ptr().cast(), unfilled.len()) };

                if read == -1 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(read as usize)
                }
            });
            match result {
                Ok(Ok(read)) => {
                    buf.advance(read);
                    return Poll::Ready(Ok(()));
                }
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Ok(Err(e)) => return Poll::Ready(Err(e)),
                Err(_) => continue,
            }
        }
    }
}

impl AsyncWrite for Pty {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        loop {
            let mut guard = ready!(self.0.poll_write_ready(cx))?;
            let result = guard.try_io(|inner| {
                let fd = inner.as_raw_fd();

                // SAFETY: fd is owned, buffer length and pointer are valid
                let written = unsafe { libc::write(fd, buf.as_ptr().cast(), buf.len()) };

                if written == -1 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(written as usize)
                }
            });
            match result {
                Ok(Ok(written)) => {
                    return Poll::Ready(Ok(written));
                }
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Ok(Err(e)) => return Poll::Ready(Err(e)),
                Err(_) => continue,
            }
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[derive(Debug)]
pub struct Pts(OwnedFd);

impl Pts {
    /// Converts Pts to Stdio for Stdin, Stdout, StdErr
    pub fn into_stdio(self) -> Result<(Stdio, Stdio, Stdio)> {
        let stdin = self.0.try_clone()?;
        let stdout = self.0.try_clone()?;
        let stderr = self.0;
        Ok((stdin.into(), stdout.into(), stderr.into()))
    }
}
