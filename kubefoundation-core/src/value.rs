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
    parts: Vec<Option<Bytes>>,
}

impl ChunkAssembly {
    pub fn new(layout: ValueLayout) -> Self {
        Self {
            layout,
            parts: vec![None; layout.chunks],
        }
    }

    pub fn push(&mut self, chunk: usize, payload: Bytes) -> Result<(), Error> {
        if chunk >= self.layout.chunks {
            return Err(Error::data_loss("chunk index out of range", &[]));
        }
        if self.parts[chunk].is_some() {
            return Err(Error::data_loss("duplicate chunk", &[]));
        }
        self.parts[chunk] = Some(payload);
        Ok(())
    }

    pub fn is_complete(&self) -> bool {
        self.parts.iter().all(|p| p.is_some())
    }

    pub fn finish(mut self) -> Result<Bytes, Error> {
        for (idx, part) in self.parts.iter().enumerate() {
            let Some(part) = part else {
                return Err(Error::data_loss("missing chunk", &[]));
            };
            if part.len() != self.layout.payload_len(idx) {
                return Err(Error::data_loss("chunk length mismatch", &[]));
            }
        }
        let total = self.layout.raw_len;
        if total == 0 {
            return Ok(Bytes::new());
        }
        let mut out = BytesMut::with_capacity(total);
        for part in self.parts.drain(..).flatten() {
            out.extend_from_slice(&part);
        }
        Ok(out.freeze())
    }
}
