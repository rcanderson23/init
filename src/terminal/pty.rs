use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::process::Stdio;

use tokio::io::unix::AsyncFd;

use crate::Result;
use crate::api::attach::TermSize;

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

        let pty = Self(AsyncFd::new(fd)?);
        pty.resize(TermSize::default())?;
        Ok(pty)
    }

    pub fn open_pts(&self) -> Result<Pts> {
        let flags = libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC;

        // SAFETY: fd is owned and proper integer flags are passed
        let fd = unsafe { libc::ioctl(self.0.as_raw_fd(), libc::TIOCGPTPEER, flags) };
        if fd == -1 {
            return Err(std::io::Error::last_os_error().into());
        }

        // SAFETY: file descriptor is newly created and not owned anywhere else
        Ok(Pts(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    pub async fn read(&self, buf: &mut [u8]) -> Result<usize> {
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
                Ok(result) => return Ok(result?),
                Err(_) => continue,
            }
        }
    }

    pub async fn write(&self, buf: &[u8]) -> Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let mut guard = self.0.writable().await?;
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
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Ok(result) => {
                    return Ok(result?);
                }
                Err(_) => continue,
            }
        }
    }
    pub fn resize(&self, term_size: TermSize) -> Result<()> {
        let size = libc::winsize {
            ws_row: term_size.rows,
            ws_col: term_size.columns,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };

        // SAFETY: descriptor stays owned and size is fully initialized.
        if unsafe { libc::ioctl(self.0.as_raw_fd(), libc::TIOCSWINSZ, &size) } == -1 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(())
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
