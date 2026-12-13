//! awan-storage/server/src/erasure.rs
//! SIMD-Accelerated Reed-Solomon Erasure Coding (8+4 and 4+2 Cauchy Distribution)
//! Provides mathematical reconstruction guarantees across arbitrary chunk failures.

use reed_solomon_erasure::galois_8::ReedSolomon;
use serde::{Deserialize, Serialize};

/// Configuration for Reed-Solomon (K data + M parity) erasure coding (#27).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErasureConfig {
    pub data_shards: usize,
    pub parity_shards: usize,
}

impl Default for ErasureConfig {
    fn default() -> Self {
        Self {
            data_shards: 3,
            parity_shards: 1,
        }
    }
}

impl ErasureConfig {
    pub fn new(data_shards: usize, parity_shards: usize) -> Result<Self, ErasureError> {
        if data_shards == 0 || parity_shards == 0 || data_shards + parity_shards > 256 {
            return Err(ErasureError::InvalidConfiguration);
        }
        Ok(Self {
            data_shards,
            parity_shards,
        })
    }

    /// Selects a default `(K, M)` layout matching `drive_count` drives.
    /// - 2..=5 drives: `M = 1`, `K = drive_count - 1` (e.g. 4 drives -> 3+1)
    /// - 6..=11 drives: `M = 2`, `K = drive_count - 2` (e.g. 6 drives -> 4+2)
    /// - >= 12 drives: `M = 4`, `K = drive_count - 4` (e.g. 12 drives -> 8+4)
    pub fn for_drive_count(drive_count: usize) -> Result<Self, ErasureError> {
        if !(2..=256).contains(&drive_count) {
            return Err(ErasureError::InvalidConfiguration);
        }
        let parity = if drive_count >= 12 {
            4
        } else if drive_count >= 6 {
            2
        } else {
            1
        };
        Self::new(drive_count - parity, parity)
    }

    pub fn total_shards(&self) -> usize {
        self.data_shards + self.parity_shards
    }
}

/// One erasure-coded shard paired with its CRC32C checksum for bit-rot detection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChecksummedShard {
    pub data: Vec<u8>,
    pub crc32c: u32,
}

impl ChecksummedShard {
    pub fn new(data: Vec<u8>) -> Self {
        let crc32c = crc32c::crc32c(&data);
        Self { data, crc32c }
    }

    pub fn is_valid(&self) -> bool {
        crc32c::crc32c(&self.data) == self.crc32c
    }
}

/// Encodes a single stripe payload into `data_shards + parity_shards` checksummed shards.
pub fn encode_stripe(
    payload: &[u8],
    data_shards: usize,
    parity_shards: usize,
) -> Result<Vec<ChecksummedShard>, ErasureError> {
    let codec = ErasureCodec::new(data_shards, parity_shards)?;
    let shards = codec.encode(payload)?;
    Ok(shards.into_iter().map(ChecksummedShard::new).collect())
}

/// Verifies per-shard CRC32C checksums, treats corrupt or wrong-length shards as missing,
/// and reconstructs `orig_len` bytes using SIMD Reed-Solomon.
///
/// Returns `(payload, was_degraded)` where `was_degraded` is `true` if any data shard was
/// missing or corrupt and required parity reconstruction.
pub fn reconstruct_stripe(
    shards: &mut [Option<ChecksummedShard>],
    data_shards: usize,
    parity_shards: usize,
    orig_len: usize,
) -> Result<(Vec<u8>, bool), ErasureError> {
    let codec = ErasureCodec::new(data_shards, parity_shards)?;
    if shards.len() != codec.total_shards() {
        return Err(ErasureError::InvalidConfiguration);
    }
    if orig_len == 0 {
        return Err(ErasureError::PayloadEmpty);
    }
    let expected_shard_len = orig_len.div_ceil(data_shards);
    let mut raw: Vec<Option<Vec<u8>>> = Vec::with_capacity(shards.len());
    let mut data_missing = false;

    for (idx, slot) in shards.iter_mut().enumerate() {
        let valid = match slot {
            Some(s) if s.data.len() == expected_shard_len && s.is_valid() => Some(s.data.clone()),
            _ => {
                *slot = None;
                if idx < data_shards {
                    data_missing = true;
                }
                None
            }
        };
        raw.push(valid);
    }

    // Fast path: all data shards are intact and verified; no Reed-Solomon reconstruction needed.
    if !data_missing {
        let mut output = Vec::with_capacity(orig_len);
        for chunk in raw.iter().take(data_shards).flatten() {
            let needed = orig_len.saturating_sub(output.len());
            let take = needed.min(chunk.len());
            output.extend_from_slice(&chunk[..take]);
        }
        return Ok((output, false));
    }

    let reconstructed = codec.decode(&mut raw, orig_len)?;
    Ok((reconstructed, true))
}

#[derive(Debug, PartialEq, Eq)]
pub enum ErasureError {
    InvalidConfiguration,
    PayloadEmpty,
    TooFewShards { available: usize, required: usize },
    CodecError(String),
}

impl std::fmt::Display for ErasureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidConfiguration => write!(f, "Invalid data or parity shard count"),
            Self::PayloadEmpty => write!(f, "Payload cannot be empty for erasure coding"),
            Self::TooFewShards { available, required } => {
                write!(f, "Too few shards available: {} (required {})", available, required)
            }
            Self::CodecError(msg) => write!(f, "Codec error: {}", msg),
        }
    }
}

impl std::error::Error for ErasureError {}

pub struct ErasureCodec {
    pub data_shards: usize,
    pub parity_shards: usize,
    codec: ReedSolomon,
}

impl ErasureCodec {
    /// Creates a new Reed-Solomon codec (e.g. 8 data + 4 parity, or 4 data + 2 parity)
    pub fn new(data_shards: usize, parity_shards: usize) -> Result<Self, ErasureError> {
        if data_shards == 0 || parity_shards == 0 || data_shards + parity_shards > 256 {
            return Err(ErasureError::InvalidConfiguration);
        }
        let codec = ReedSolomon::new(data_shards, parity_shards)
            .map_err(|e| ErasureError::CodecError(format!("{:?}", e)))?;
        Ok(Self {
            data_shards,
            parity_shards,
            codec,
        })
    }

    /// Convenience constructor for 8+4 configuration (standard Awan cluster durability)
    pub fn new_8_plus_4() -> Result<Self, ErasureError> {
        Self::new(8, 4)
    }

    /// Convenience constructor for 4+2 configuration (compact cluster durability)
    pub fn new_4_plus_2() -> Result<Self, ErasureError> {
        Self::new(4, 2)
    }

    pub fn total_shards(&self) -> usize {
        self.data_shards + self.parity_shards
    }

    /// Encodes a raw payload into (data_shards + parity_shards) equal-sized chunks
    pub fn encode(&self, payload: &[u8]) -> Result<Vec<Vec<u8>>, ErasureError> {
        if payload.is_empty() {
            return Err(ErasureError::PayloadEmpty);
        }

        // Shard size must round up so that data_shards * shard_size >= payload.len()
        let shard_size = payload.len().div_ceil(self.data_shards);
        let mut shards: Vec<Vec<u8>> = Vec::with_capacity(self.total_shards());

        for i in 0..self.data_shards {
            let start = (i * shard_size).min(payload.len());
            let end = ((i + 1) * shard_size).min(payload.len());
            let mut chunk = vec![0u8; shard_size];
            if start < end {
                chunk[..end - start].copy_from_slice(&payload[start..end]);
            }
            shards.push(chunk);
        }

        for _ in 0..self.parity_shards {
            shards.push(vec![0u8; shard_size]);
        }

        self.codec
            .encode(&mut shards)
            .map_err(|e| ErasureError::CodecError(format!("{:?}", e)))?;

        Ok(shards)
    }

    /// Reconstructs original payload from any subset of shards containing >= data_shards intact chunks.
    pub fn decode(
        &self,
        shards: &mut [Option<Vec<u8>>],
        original_size: usize,
    ) -> Result<Vec<u8>, ErasureError> {
        if shards.len() != self.total_shards() {
            return Err(ErasureError::InvalidConfiguration);
        }

        let available = shards.iter().filter(|s| s.is_some()).count();
        if available < self.data_shards {
            return Err(ErasureError::TooFewShards {
                available,
                required: self.data_shards,
            });
        }

        self.codec
            .reconstruct(shards)
            .map_err(|e| ErasureError::CodecError(format!("{:?}", e)))?;

        let mut output = Vec::with_capacity(original_size);
        for chunk in shards.iter().take(self.data_shards).flatten() {
                let needed = original_size.saturating_sub(output.len());
                let take = needed.min(chunk.len());
                output.extend_from_slice(&chunk[..take]);
        }

        if output.len() != original_size {
            return Err(ErasureError::CodecError("Reconstructed payload size mismatch".to_string()));
        }

        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stripe_roundtrip_and_single_dropout_reconstruction() {
        let payload: Vec<u8> = (0..100_003).map(|i| (i % 251) as u8).collect();
        let shards = encode_stripe(&payload, 3, 1).unwrap();
        assert_eq!(shards.len(), 4);

        // Healthy read is not degraded.
        let mut healthy: Vec<Option<ChecksummedShard>> = shards.clone().into_iter().map(Some).collect();
        let (out, degraded) = reconstruct_stripe(&mut healthy, 3, 1, payload.len()).unwrap();
        assert!(!degraded);
        assert_eq!(out, payload);

        // Missing data shard 0 -> degraded reconstruction succeeds.
        let mut missing_0: Vec<Option<ChecksummedShard>> = shards.clone().into_iter().map(Some).collect();
        missing_0[0] = None;
        let (out, degraded) = reconstruct_stripe(&mut missing_0, 3, 1, payload.len()).unwrap();
        assert!(degraded);
        assert_eq!(out, payload);

        // Bit-rot in data shard 1 -> detected by CRC32C and reconstructed transparently.
        let mut corrupt_1: Vec<Option<ChecksummedShard>> = shards.clone().into_iter().map(Some).collect();
        corrupt_1[1].as_mut().unwrap().data[42] ^= 0xFF;
        let (out, degraded) = reconstruct_stripe(&mut corrupt_1, 3, 1, payload.len()).unwrap();
        assert!(degraded);
        assert_eq!(out, payload);

        // M+1 (2) missing shards -> explicit TooFewShards error.
        let mut missing_2: Vec<Option<ChecksummedShard>> = shards.into_iter().map(Some).collect();
        missing_2[0] = None;
        missing_2[2] = None;
        let err = reconstruct_stripe(&mut missing_2, 3, 1, payload.len()).unwrap_err();
        assert_eq!(
            err,
            ErasureError::TooFewShards {
                available: 2,
                required: 3
            }
        );
    }
}
