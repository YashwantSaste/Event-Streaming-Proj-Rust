use common::error::storage_error::StorageError;

const LENGTH_BYTES: usize = 4;
const CHECKSUM_BYTES: usize = 4;
pub const FRAME_HEADER_BYTES: usize = LENGTH_BYTES + CHECKSUM_BYTES;

pub enum DecodedFrame<'a> {
    Intact {
        body: &'a [u8],
        frame_bytes: usize,
    },
    /// The bytes end before the frame does: either more must be read, or a write was cut short.
    Incomplete,
    Corrupted,
}

/// The on-disk unit of every log: `[body length][CRC-32 of body][body]`.
pub struct ChecksummedFrame;

impl ChecksummedFrame {
    pub fn append_to(buffer: &mut Vec<u8>, body: &[u8]) -> Result<(), StorageError> {
        let body_length = u32::try_from(body.len())
            .map_err(|_| StorageError::new("Entry is too large to be stored"))?;
        buffer.extend_from_slice(&body_length.to_be_bytes());
        buffer.extend_from_slice(&crc32fast::hash(body).to_be_bytes());
        buffer.extend_from_slice(body);
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> DecodedFrame<'_> {
        let Some(frame_bytes) = Self::declared_frame_bytes(bytes) else {
            return DecodedFrame::Incomplete;
        };
        // No stored entry is empty, so a zero length means zero-filled or damaged space.
        if frame_bytes == FRAME_HEADER_BYTES {
            return DecodedFrame::Corrupted;
        }
        if frame_bytes > bytes.len() {
            return DecodedFrame::Incomplete;
        }

        let body = &bytes[FRAME_HEADER_BYTES..frame_bytes];
        if crc32fast::hash(body) == Self::read_u32(&bytes[LENGTH_BYTES..]) {
            DecodedFrame::Intact { body, frame_bytes }
        } else {
            DecodedFrame::Corrupted
        }
    }

    /// The full length of the frame starting at `bytes`, once its header is available.
    pub fn declared_frame_bytes(bytes: &[u8]) -> Option<usize> {
        (bytes.len() >= FRAME_HEADER_BYTES)
            .then(|| FRAME_HEADER_BYTES + Self::read_u32(bytes) as usize)
    }

    /// Returns each intact frame's position and body, and where the intact prefix ends.
    /// Anything after that point is the remainder of an interrupted write.
    pub fn intact_prefix(bytes: &[u8]) -> (Vec<(usize, &[u8])>, usize) {
        let mut frames = Vec::new();
        let mut position = 0;
        while let DecodedFrame::Intact { body, frame_bytes } = Self::decode(&bytes[position..]) {
            frames.push((position, body));
            position += frame_bytes;
        }
        (frames, position)
    }

    fn read_u32(bytes: &[u8]) -> u32 {
        u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }
}
