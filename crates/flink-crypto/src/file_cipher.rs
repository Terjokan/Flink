//! File encryption (spec section 4): a random 256-bit key per file, 1 MiB chunks encrypted with
//! the ChaCha20-Poly1305 STREAM construction (RustCrypto `aead-stream`, `StreamBE32`), and one
//! BLAKE3 hash per encrypted chunk. The blob id commits to all chunk hashes.
use aead_stream::{NewStream as _, StreamBE32, StreamPrimitive as _};
use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::aead::array::Array;

use crate::{Context, CryptoError, SecretBytes, blake3_hash, random_array};

/// Plaintext bytes per chunk.
pub const FILE_CHUNK_SIZE: usize = 1 << 20;
/// Poly1305 tag added to each chunk.
pub const FILE_CHUNK_OVERHEAD: usize = 16;

/// Per-file STREAM: chunk `i` can be encrypted and decrypted on its own (resume, many
/// sources), and the last chunk is marked, so truncation and reordering are detected.
pub struct FileCipher {
    stream: StreamBE32<ChaCha20Poly1305>,
    chunk_count: u32,
}

/// A new random file key.
pub fn create_file_key() -> Result<SecretBytes<32>, CryptoError> {
    Ok(SecretBytes::new(random_array()?))
}

/// Chunks of a file of `size` bytes (at least one, also for empty files).
pub fn chunk_count(size: u64) -> Result<u32, CryptoError> {
    let chunk = FILE_CHUNK_SIZE as u64;
    let n = size.div_ceil(chunk).max(1);
    u32::try_from(n).map_err(|_| CryptoError)
}

/// Hash of one encrypted chunk.
pub fn chunk_hash(ciphertext: &[u8]) -> [u8; 32] {
    blake3_hash(Context::ChunkHash, ciphertext)
}

/// Blob id: commits to the ordered list of chunk hashes.
pub fn blob_id(chunk_hashes: &[[u8; 32]]) -> [u8; 32] {
    blake3_hash(Context::BlobId, &chunk_hashes.concat())
}

impl FileCipher {
    /// The key is random and used for one file only, so the 7-byte STREAM nonce prefix is
    /// fixed (zero); the counter and last-chunk flag make every chunk nonce unique.
    pub fn new(key: &SecretBytes<32>, chunk_count: u32) -> Result<Self, CryptoError> {
        if chunk_count == 0 {
            return Err(CryptoError);
        }
        let key = Array::from(*key.expose_secret());
        let stream = StreamBE32::new(&key, &Array::default());
        Ok(Self {
            stream,
            chunk_count,
        })
    }

    fn aad(&self) -> Vec<u8> {
        [
            Context::FileChunk.as_bytes(),
            &self.chunk_count.to_be_bytes(),
        ]
        .concat()
    }

    fn is_last(&self, index: u32) -> Result<bool, CryptoError> {
        if index >= self.chunk_count {
            return Err(CryptoError);
        }
        Ok(Some(index) == self.chunk_count.checked_sub(1))
    }

    pub fn encrypt_chunk(&self, index: u32, plaintext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        if plaintext.len() > FILE_CHUNK_SIZE {
            return Err(CryptoError);
        }
        let last = self.is_last(index)?;
        let mut buf = Vec::with_capacity(plaintext.len().saturating_add(FILE_CHUNK_OVERHEAD));
        buf.extend_from_slice(plaintext);
        self.stream
            .encrypt_in_place(index, last, &self.aad(), &mut buf)
            .map_err(|_| CryptoError)?;
        Ok(buf)
    }

    pub fn decrypt_chunk(&self, index: u32, ciphertext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        if ciphertext.len() > FILE_CHUNK_SIZE.saturating_add(FILE_CHUNK_OVERHEAD) {
            return Err(CryptoError);
        }
        let last = self.is_last(index)?;
        let mut buf = ciphertext.to_vec();
        self.stream
            .decrypt_in_place(index, last, &self.aad(), &mut buf)
            .map_err(|_| CryptoError)?;
        Ok(buf)
    }
}
