use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt};

#[derive(Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize)]
pub struct TermSize {
    pub rows: u16,
    pub columns: u16,
}

impl Default for TermSize {
    fn default() -> Self {
        Self {
            rows: 24,
            columns: 80,
        }
    }
}

#[repr(u8)]
#[derive(Clone, Debug)]
pub enum FrameKind {
    Unspecified = 0,
    Input = 1,
    Output = 2,
    Resize = 3,
    Detach = 4,
    Closed = 5,
    ErrorFrame = 6,
}

impl TryFrom<u8> for FrameKind {
    type Error = std::io::Error;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(FrameKind::Input),
            2 => Ok(FrameKind::Output),
            3 => Ok(FrameKind::Resize),
            4 => Ok(FrameKind::Detach),
            5 => Ok(FrameKind::Closed),
            6 => Ok(FrameKind::ErrorFrame),
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "unknown frame kind",
            )),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RequestFrame {
    Input(Bytes),
    Resize(TermSize),
    Detach,
}

impl TryFrom<RequestFrame> for Bytes {
    type Error = std::io::Error;

    fn try_from(value: RequestFrame) -> Result<Self, Self::Error> {
        match value {
            RequestFrame::Input(bytes) => {
                let size = u16::try_from(bytes.len()).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "frame payload too large")
                })?;

                let mut buf = Vec::new();
                buf.push(FrameKind::Input as u8);
                buf.extend_from_slice(&size.to_be_bytes());
                buf.extend_from_slice(&bytes);

                Ok(Bytes::from(buf))
            }
            RequestFrame::Resize(term_size) => {
                let size: u16 = 4;
                let mut buf = Vec::new();
                buf.push(FrameKind::Resize as u8);
                buf.extend_from_slice(&size.to_be_bytes());
                buf.extend_from_slice(&term_size.rows.to_be_bytes());
                buf.extend_from_slice(&term_size.columns.to_be_bytes());

                Ok(Bytes::from(buf))
            }
            RequestFrame::Detach => {
                let size: u16 = 0;
                let mut buf = Vec::new();
                buf.push(FrameKind::Detach as u8);
                buf.extend_from_slice(&size.to_be_bytes());

                Ok(Bytes::from(buf))
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ResponseFrame {
    Output(Bytes),
    Closed,
    Error(String),
}

impl TryFrom<ResponseFrame> for Bytes {
    type Error = std::io::Error;

    fn try_from(value: ResponseFrame) -> Result<Self, Self::Error> {
        match value {
            ResponseFrame::Output(bytes) => {
                let size = u16::try_from(bytes.len()).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "frame payload too large")
                })?;

                let mut buf = Vec::new();
                buf.push(FrameKind::Output as u8);
                buf.extend_from_slice(&size.to_be_bytes());
                buf.extend_from_slice(&bytes);

                Ok(Bytes::from(buf))
            }
            ResponseFrame::Closed => {
                let buf = vec![FrameKind::Closed as u8, 0, 0];

                Ok(Bytes::from(buf))
            }
            ResponseFrame::Error(e) => {
                let size = u16::try_from(e.len()).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "frame payload too large")
                })?;
                let mut buf = Vec::new();
                buf.push(FrameKind::ErrorFrame as u8);
                buf.extend_from_slice(&size.to_be_bytes());
                buf.extend_from_slice(e.as_bytes());

                Ok(Bytes::from(buf))
            }
        }
    }
}

pub async fn read_client_frame<R>(reader: &mut R) -> std::io::Result<RequestFrame>
where
    R: AsyncRead + Unpin,
{
    let kind = FrameKind::try_from(reader.read_u8().await?)?;
    let size = reader.read_u16().await?;
    let frame = match kind {
        FrameKind::Input => {
            let mut buf = vec![0u8; size as usize];
            reader.read_exact(&mut buf).await?;
            RequestFrame::Input(Bytes::copy_from_slice(&buf))
        }
        FrameKind::Resize => {
            if size != 4 {
                return Err(std::io::ErrorKind::InvalidInput.into());
            }
            let rows = reader.read_u16().await?;
            let columns = reader.read_u16().await?;
            RequestFrame::Resize(TermSize { rows, columns })
        }
        FrameKind::Detach => RequestFrame::Detach,
        e => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("got kind {}", e as u8),
            ));
        }
    };
    Ok(frame)
}

pub async fn read_response_frame<R>(reader: &mut R) -> std::io::Result<ResponseFrame>
where
    R: AsyncRead + Unpin,
{
    let kind = FrameKind::try_from(reader.read_u8().await?)?;
    let size = reader.read_u16().await?;
    let frame = match kind {
        FrameKind::Output => {
            let mut buf = vec![0u8; size as usize];
            reader.read_exact(&mut buf).await?;
            ResponseFrame::Output(Bytes::copy_from_slice(&buf))
        }
        FrameKind::Closed => ResponseFrame::Closed,
        FrameKind::ErrorFrame => {
            let mut buf = vec![0u8; size as usize];
            reader.read_exact(&mut buf).await?;
            ResponseFrame::Error(String::from_utf8_lossy(&buf).to_string())
        }
        e => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("got kind {}", e as u8),
            ));
        }
    };
    Ok(frame)
}

#[cfg(test)]
mod test {
    use std::io::Cursor;

    use super::*;

    #[tokio::test]
    async fn reads_input_frame() {
        assert!(matches!(
            encode_decode_request_frame(RequestFrame::Input(Bytes::from_static(b"hello")))
                .await
                .unwrap(),
            RequestFrame::Input(_)
        ));
    }

    #[tokio::test]
    async fn reads_resize_frame() {
        assert!(matches!(
            encode_decode_request_frame(RequestFrame::Resize(TermSize {
                rows: 24,
                columns: 80
            }))
            .await
            .unwrap(),
            RequestFrame::Resize(_)
        ));
    }

    #[tokio::test]
    async fn reads_detach_frame() {
        assert!(matches!(
            encode_decode_request_frame(RequestFrame::Detach)
                .await
                .unwrap(),
            RequestFrame::Detach
        ));
    }

    async fn encode_decode_request_frame(
        frame: RequestFrame,
    ) -> Result<RequestFrame, std::io::Error> {
        let bytes = Bytes::try_from(frame).unwrap();
        let len = bytes.len();
        let mut reader = Cursor::new(bytes);
        let decoded = read_client_frame(&mut reader).await?;

        assert_eq!(
            reader.position() as usize,
            len,
            "decoder did not consume full frame"
        );
        Ok(decoded)
    }

    #[tokio::test]
    async fn reads_output_frame() {
        assert!(matches!(
            encode_decode_response_frame(ResponseFrame::Output(Bytes::from_static(b"hello")))
                .await
                .unwrap(),
            ResponseFrame::Output(_)
        ));
    }

    #[tokio::test]
    async fn reads_closed_frame() {
        assert!(matches!(
            encode_decode_response_frame(ResponseFrame::Closed)
                .await
                .unwrap(),
            ResponseFrame::Closed
        ));
    }

    #[tokio::test]
    async fn reads_error_frame() {
        assert!(matches!(
            encode_decode_response_frame(ResponseFrame::Error("test".to_string()))
                .await
                .unwrap(),
            ResponseFrame::Error(_)
        ));
    }

    async fn encode_decode_response_frame(
        frame: ResponseFrame,
    ) -> Result<ResponseFrame, std::io::Error> {
        let bytes = Bytes::try_from(frame).unwrap();
        let len = bytes.len();
        let mut reader = Cursor::new(bytes);
        let decoded = read_response_frame(&mut reader).await?;

        assert_eq!(
            reader.position() as usize,
            len,
            "decoder did not consume full frame"
        );
        Ok(decoded)
    }
}
