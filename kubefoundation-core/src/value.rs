use bytes::{Bytes, BytesMut};

use crate::error::Error;

pub const CHUNK_SIZE: usize = 1024;
pub const MAX_VALUE_BYTES: usize = 1_572_864;
pub const MAX_CHUNKS: usize = 1536;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValueLayout {
    pub raw_len: usize,
    pub chunks: usize,
}

pub fn plan(raw_len: usize) -> Result<ValueLayout, Error> {
    if raw_len > MAX_VALUE_BYTES {
        return Err(Error::RequestTooLarge);
    }
    let chunks = raw_len.div_ceil(CHUNK_SIZE).max(1);
    debug_assert!(chunks <= MAX_CHUNKS);
    Ok(ValueLayout { raw_len, chunks })
}

impl ValueLayout {
    pub fn payload_len(&self, chunk: usize) -> usize {
        if self.raw_len == 0 {
            return 0;
        }
        if chunk + 1 == self.chunks {
            self.raw_len - chunk * CHUNK_SIZE
        } else {
            CHUNK_SIZE
        }
    }
}

pub struct ChunkAssembly {
    layout: ValueLayout,
    buffer: BytesMut,
}

impl ChunkAssembly {
    pub fn new(layout: ValueLayout) -> Self {
        Self {
            layout,
            buffer: BytesMut::with_capacity(layout.raw_len),
        }
    }

    pub fn push(&mut self, payload: &[u8]) {
        self.buffer.extend_from_slice(payload);
    }

    pub fn finish(self) -> Result<Bytes, Error> {
        if self.buffer.len() != self.layout.raw_len {
            return Err(Error::data_loss("missing chunk", &[]));
        }
        Ok(self.buffer.freeze())
    }
}
