mod local;
use std::mem::MaybeUninit;
use std::os::fd::RawFd;

pub use local::RawTermGuard;

mod pty;
pub use pty::{Pts, Pty};

mod session;
pub use session::{
    ClientControl, PtyAttachment, ServerAttachment, ServerFrame, TermCommand, TermHandle, Terminal,
};
use tokio::sync::mpsc;

use crate::Result;
use crate::api::attach::TermSize;
use crate::error::Error;

pub fn create_attachment_pair() -> (PtyAttachment, ServerAttachment) {
    let (server_tx, server_rx) = mpsc::channel(128);
    let (client_tx, client_rx) = mpsc::channel(128);
    let (control_tx, control_rx) = mpsc::channel(128);

    let pty_attachment = PtyAttachment {
        client_rx,
        control_rx,
        server_tx,
    };

    let server_attachment = ServerAttachment {
        client_tx,
        control_tx,
        server_rx,
    };

    (pty_attachment, server_attachment)
}

pub fn terminal_size(fd: RawFd) -> Result<TermSize> {
    let mut winsize = MaybeUninit::<libc::winsize>::uninit();

    // SAFETY: fd is valid and winsize pointer is valid
    if unsafe { libc::ioctl(fd, libc::TIOCGWINSZ, winsize.as_mut_ptr()) } != 0 {
        return Err(Error::Io(std::io::Error::last_os_error()));
    }

    // SAFETY: error checked on initialization
    let winsize = unsafe { winsize.assume_init() };

    Ok(TermSize {
        rows: winsize.ws_row,
        columns: winsize.ws_col,
    })
}
