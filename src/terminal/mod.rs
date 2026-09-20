mod pty;
mod session;

pub use pty::{Pts, Pty};
pub use session::{
    ClientControl, PtyAttachment, ServerAttachment, ServerFrame, TermCommand, TermHandle, Terminal,
};
use tokio::sync::mpsc;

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
