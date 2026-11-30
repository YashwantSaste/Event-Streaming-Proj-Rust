use std::io::ErrorKind;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::sync::mpsc;

use crate::error::network_error::NetworkError;

const LENGTH_PREFIX_BYTES: usize = 4;
const QUEUED_FRAMES_CAPACITY: usize = 1024;

/// Reads length-prefixed frames; the body layout is entirely up to the negotiated wire protocol.
pub struct FrameReader<R> {
    source: BufReader<R>,
    max_frame_bytes: usize,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub fn new(source: R, max_frame_bytes: usize) -> Self {
        Self {
            source: BufReader::new(source),
            max_frame_bytes,
        }
    }

    /// Returns `None` when the peer closed the connection between two frames.
    pub async fn read_frame(&mut self) -> Result<Option<Vec<u8>>, NetworkError> {
        let mut length_prefix = [0_u8; LENGTH_PREFIX_BYTES];
        match self.source.read_exact(&mut length_prefix).await {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) => {
                return Err(NetworkError::with_cause(
                    "Failed to read frame length",
                    error,
                ));
            }
        }

        let frame_length = u32::from_be_bytes(length_prefix) as usize;
        if frame_length > self.max_frame_bytes {
            return Err(NetworkError::new(format!(
                "Frame of {frame_length} bytes exceeds max_frame_bytes {}",
                self.max_frame_bytes
            )));
        }

        let mut frame = vec![0_u8; frame_length];
        self.source
            .read_exact(&mut frame)
            .await
            .map_err(|error| NetworkError::with_cause("Failed to read frame", error))?;
        Ok(Some(frame))
    }
}

pub struct FrameWriter;

impl FrameWriter {
    /// Starts the only task that writes to `sink` and returns the queue feeding it.
    ///
    /// Queuing a frame cannot be interrupted halfway, so a cancelled request never leaves a
    /// partially written frame on the connection. The task ends when every queue handle is dropped.
    pub fn spawn<W>(sink: W) -> mpsc::Sender<Vec<u8>>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (frames, queued_frames) = mpsc::channel(QUEUED_FRAMES_CAPACITY);
        tokio::spawn(Self::write_queued_frames(
            BufWriter::new(sink),
            queued_frames,
        ));
        frames
    }

    async fn write_queued_frames<W: AsyncWrite + Unpin>(
        mut sink: BufWriter<W>,
        mut queued_frames: mpsc::Receiver<Vec<u8>>,
    ) {
        while let Some(frame) = queued_frames.recv().await {
            if Self::write_frame(&mut sink, &frame).await.is_err() {
                return;
            }
            while let Ok(next_frame) = queued_frames.try_recv() {
                if Self::write_frame(&mut sink, &next_frame).await.is_err() {
                    return;
                }
            }
            if sink.flush().await.is_err() {
                return;
            }
        }
    }

    async fn write_frame<W: AsyncWrite + Unpin>(
        sink: &mut BufWriter<W>,
        frame: &[u8],
    ) -> std::io::Result<()> {
        let frame_length = u32::try_from(frame.len())
            .map_err(|_| std::io::Error::new(ErrorKind::InvalidInput, "frame is too large"))?;
        sink.write_all(&frame_length.to_be_bytes()).await?;
        sink.write_all(frame).await
    }
}
