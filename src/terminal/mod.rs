mod pty;

use crate::error::Error;
pub use pty::{Pts, Pty};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub fn pty_io(pty: Pty) {
    tokio::spawn(async move {
        let (mut reader, mut writer) = tokio::io::split(pty);
        let mut output = [0u8; 4096];

        let mut pending = Vec::new();
        let mut offset = 0;
        loop {
            tokio::select! {
                result = reader.read(&mut output) => {
                    match result {
                        Ok(0) => break,
                        Ok(_) => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
                result = writer.write(&pending[offset..]), if offset < pending.len() => {
                    let written = result?;
                    if written == 0 {
                        return Err(Error::Io(std::io::Error::new(std::io::ErrorKind::WriteZero, "write 0 encountered")));
                    }
                    offset += written;
                    if written == pending.len() {
                        offset = 0;
                        pending.clear()
                    }
            }
            }
        }
        Ok(())
    });
}
