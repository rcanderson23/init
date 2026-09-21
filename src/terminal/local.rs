use std::mem::MaybeUninit;
use std::os::fd::RawFd;

use libc::termios;

use crate::Result;
use crate::error::Error;

pub struct RawTermGuard {
    fd: RawFd,
    original: termios,
}

impl RawTermGuard {
    pub fn new(fd: RawFd) -> Result<Self> {
        let mut original: MaybeUninit<termios> = MaybeUninit::zeroed();

        // SAFETY: Ownership of fd is not taken and original points to a termios struct
        if unsafe { libc::tcgetattr(fd, original.as_mut_ptr()) } != 0 {
            return Err(Error::Io(std::io::Error::last_os_error()));
        }

        // SAFETY: original termios has been initialized by successful tcgetattr call
        let original = unsafe { original.assume_init() };
        let mut raw = original;

        // SAFETY: raw points to a properly initialized termios stuct
        unsafe {
            libc::cfmakeraw(&mut raw);
        };

        if unsafe { libc::tcsetattr(fd, libc::TCSANOW, &raw) } != 0 {
            return Err(Error::Io(std::io::Error::last_os_error()));
        }

        Ok(Self { fd, original })
    }
}

impl Drop for RawTermGuard {
    fn drop(&mut self) {
        // SAFETY: original termios struct was properly initialized
        unsafe {
            let _ = libc::tcsetattr(self.fd, libc::TCSANOW, &self.original);
        };
    }
}
