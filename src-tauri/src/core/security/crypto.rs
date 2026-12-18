use aes_gcm::{
    aead::{inout::InOutBuf, AeadInOut, KeyInit},
    Aes256Gcm, Nonce, Tag,
};
use argon2::{Algorithm, Argon2, Params, Version};
use zeroize::{ZeroizeOnDrop, Zeroizing};

use crate::core::error::{TossError, TossResult};

pub const AEAD_TAG_LEN: usize = 16;
pub const SALT_LEN: usize = 16;
pub const BASE_NONCE_LEN: usize = 12;

/// Generates `N` cryptographically secure random bytes from the OS CSPRNG.
pub fn random_bytes<const N: usize>() -> TossResult<[u8; N]> {
    let mut out = [0u8; N];
    getrandom::fill(&mut out).map_err(|e| TossError::engine(format!("csprng failed: {e}")))?;
    Ok(out)
}

/// Ephemeral session key material derived from an optional user passphrase via Argon2id.
/// Precomputes and caches the AES-256-GCM key schedules; key material is zeroized on drop.
#[derive(Clone, ZeroizeOnDrop)]
pub struct SessionCrypto {
    session_id: [u8; 16],
    salt: [u8; SALT_LEN],
    base_nonce: [u8; BASE_NONCE_LEN],
    manifest_key: Zeroizing<[u8; 32]>,
    chunk_key: Zeroizing<[u8; 32]>,
    verify_key: Zeroizing<[u8; 32]>,
    auth_proof: Zeroizing<[u8; 32]>,
    #[zeroize(skip)]
    manifest_cipher: Aes256Gcm,
    #[zeroize(skip)]
    chunk_cipher: Aes256Gcm,
    #[zeroize(skip)]
    verify_cipher: Aes256Gcm,
}

impl std::fmt::Debug for SessionCrypto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionCrypto")
            .field("session_id", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl SessionCrypto {
    pub fn derive_from_password(
        password: &Zeroizing<String>,
        session_id: [u8; 16],
        salt: [u8; SALT_LEN],
        base_nonce: [u8; BASE_NONCE_LEN],
    ) -> TossResult<Self> {
        Self::derive_with_master(password, session_id, salt, base_nonce).map(|(c, _)| c)
    }

    /// Like [`Self::derive_from_password`] but also returns the Argon2id master key so a
    /// sender can persist it locally and resume the same locked share after a restart.
    pub fn derive_with_master(
        password: &Zeroizing<String>,
        session_id: [u8; 16],
        salt: [u8; SALT_LEN],
        base_nonce: [u8; BASE_NONCE_LEN],
    ) -> TossResult<(Self, Zeroizing<[u8; 32]>)> {
        if password.is_empty() {
            return Err(TossError::PasswordRequired);
        }
        // OWASP 2024 recommended Argon2id baseline: 19 MiB, 2 iterations, 1 lane.
        let params = Params::new(19 * 1024, 2, 1, Some(32))
            .map_err(|e| TossError::engine(format!("argon2 params: {e}")))?;
        let argon = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
        let mut master = Zeroizing::new([0u8; 32]);
        argon
            .hash_password_into(password.as_bytes(), &salt, &mut *master)
            .map_err(|e| TossError::engine(format!("argon2 kdf: {e}")))?;
        let crypto = Self::from_master(&master, session_id, salt, base_nonce);
        Ok((crypto, master))
    }

    /// Rebuilds session keys from a previously derived Argon2id master key.
    pub fn from_master(
        master: &[u8; 32],
        session_id: [u8; 16],
        salt: [u8; SALT_LEN],
        base_nonce: [u8; BASE_NONCE_LEN],
    ) -> Self {
        let manifest_key = Zeroizing::new(blake3::derive_key("toss-v1-manifest-key", master));
        let chunk_key = Zeroizing::new(blake3::derive_key("toss-v1-chunk-key", master));
        let verify_key = Zeroizing::new(blake3::derive_key("toss-v1-verify-key", master));

        let mut auth_ctx = [0u8; 29];
        auth_ctx[..13].copy_from_slice(b"toss-v1-auth:");
        auth_ctx[13..].copy_from_slice(&session_id);
        let auth_proof = Zeroizing::new(*blake3::keyed_hash(master, &auth_ctx).as_bytes());

        let manifest_cipher =
            Aes256Gcm::new_from_slice(&*manifest_key).expect("32-byte key is valid AES-256");
        let chunk_cipher =
            Aes256Gcm::new_from_slice(&*chunk_key).expect("32-byte key is valid AES-256");
        let verify_cipher =
            Aes256Gcm::new_from_slice(&*verify_key).expect("32-byte key is valid AES-256");

        Self {
            session_id,
            salt,
            base_nonce,
            manifest_key,
            chunk_key,
            verify_key,
            auth_proof,
            manifest_cipher,
            chunk_cipher,
            verify_cipher,
        }
    }

    pub fn auth_proof(&self) -> [u8; 32] {
        *self.auth_proof
    }

    /// Constant-time comparison of the peer's auth proof.
    pub fn verify_auth_proof(&self, candidate: &[u8; 32]) -> bool {
        let mut diff = 0u8;
        for (a, b) in self.auth_proof.iter().zip(candidate.iter()) {
            diff |= a ^ b;
        }
        diff == 0
    }

    fn chunk_nonce(&self, file_index: u32, chunk_index: u64) -> [u8; BASE_NONCE_LEN] {
        let mut nonce = self.base_nonce;
        let f = file_index.to_le_bytes();
        let c = chunk_index.to_le_bytes();
        for i in 0..4 {
            nonce[i] ^= f[i];
        }
        for i in 0..8 {
            nonce[4 + i] ^= c[i];
        }
        nonce
    }

    fn chunk_aad(&self, file_index: u32, chunk_index: u64, is_final: bool, len: u32) -> [u8; 33] {
        let mut aad = [0u8; 33];
        aad[..16].copy_from_slice(&self.session_id);
        aad[16..20].copy_from_slice(&file_index.to_le_bytes());
        aad[20..28].copy_from_slice(&chunk_index.to_le_bytes());
        aad[28] = u8::from(is_final);
        aad[29..33].copy_from_slice(&len.to_le_bytes());
        aad
    }

    pub fn encrypt_chunk_in_place(
        &self,
        file_index: u32,
        chunk_index: u64,
        is_final: bool,
        buf: &mut [u8],
    ) -> TossResult<[u8; AEAD_TAG_LEN]> {
        let nonce = Nonce::from(self.chunk_nonce(file_index, chunk_index));
        let len = u32::try_from(buf.len())
            .map_err(|_| TossError::chunk_corrupted("chunk length exceeds u32"))?;
        let aad = self.chunk_aad(file_index, chunk_index, is_final, len);
        let tag = self
            .chunk_cipher
            .encrypt_inout_detached(&nonce, &aad, InOutBuf::from(buf))
            .map_err(|_| TossError::engine("chunk encrypt"))?;
        Ok(tag.into())
    }

    pub fn decrypt_chunk_in_place(
        &self,
        file_index: u32,
        chunk_index: u64,
        is_final: bool,
        buf: &mut [u8],
        tag: &[u8; AEAD_TAG_LEN],
    ) -> TossResult<()> {
        let nonce = Nonce::from(self.chunk_nonce(file_index, chunk_index));
        let len = u32::try_from(buf.len())
            .map_err(|_| TossError::chunk_corrupted("chunk length exceeds u32"))?;
        let aad = self.chunk_aad(file_index, chunk_index, is_final, len);
        let tag_arr = Tag::from(*tag);
        self.chunk_cipher
            .decrypt_inout_detached(&nonce, &aad, InOutBuf::from(buf), &tag_arr)
            .map_err(|_| {
                TossError::chunk_corrupted(format!(
                    "AEAD chunk tag mismatch on file {file_index} chunk {chunk_index}"
                ))
            })
    }

    pub fn encrypt_manifest(&self, plaintext: &[u8]) -> TossResult<Vec<u8>> {
        let nonce = Nonce::from(self.base_nonce);
        let mut aad = [0u8; 24];
        aad[..16].copy_from_slice(&self.session_id);
        aad[16..].copy_from_slice(b"manifest");
        let mut buf = plaintext.to_vec();
        let tag = self
            .manifest_cipher
            .encrypt_inout_detached(&nonce, &aad, InOutBuf::from(buf.as_mut_slice()))
            .map_err(|_| TossError::engine("manifest encrypt"))?;
        buf.extend_from_slice(tag.as_slice());
        Ok(buf)
    }

    pub fn decrypt_manifest(&self, sealed: &[u8]) -> TossResult<Vec<u8>> {
        if sealed.len() < AEAD_TAG_LEN {
            return Err(TossError::WrongPassword);
        }
        let split = sealed.len() - AEAD_TAG_LEN;
        let mut buf = sealed[..split].to_vec();
        let mut tag_bytes = [0u8; AEAD_TAG_LEN];
        tag_bytes.copy_from_slice(&sealed[split..]);
        let nonce = Nonce::from(self.base_nonce);
        let mut aad = [0u8; 24];
        aad[..16].copy_from_slice(&self.session_id);
        aad[16..].copy_from_slice(b"manifest");
        let tag = Tag::from(tag_bytes);
        self.manifest_cipher
            .decrypt_inout_detached(&nonce, &aad, InOutBuf::from(buf.as_mut_slice()), &tag)
            .map_err(|_| TossError::WrongPassword)?;
        Ok(buf)
    }

    pub fn encrypt_verify_hash(
        &self,
        file_index: u32,
        chunk_index: u64,
        hash: &[u8; 32],
    ) -> TossResult<[u8; 48]> {
        let nonce = Nonce::from(self.chunk_nonce(file_index, chunk_index));
        let aad = self.chunk_aad(file_index, chunk_index, false, 32);
        let mut buf = *hash;
        let tag = self
            .verify_cipher
            .encrypt_inout_detached(&nonce, &aad, InOutBuf::from(buf.as_mut_slice()))
            .map_err(|_| TossError::engine("verify encrypt"))?;
        let mut out = [0u8; 48];
        out[..32].copy_from_slice(&buf);
        out[32..].copy_from_slice(tag.as_slice());
        Ok(out)
    }

    pub fn decrypt_verify_hash(
        &self,
        file_index: u32,
        chunk_index: u64,
        sealed: &[u8],
    ) -> TossResult<[u8; 32]> {
        if sealed.len() != 48 {
            return Err(TossError::protocol_mismatch("invalid sealed verify hash length"));
        }
        let nonce = Nonce::from(self.chunk_nonce(file_index, chunk_index));
        let aad = self.chunk_aad(file_index, chunk_index, false, 32);
        let mut buf = [0u8; 32];
        buf.copy_from_slice(&sealed[..32]);
        let mut tag_bytes = [0u8; AEAD_TAG_LEN];
        tag_bytes.copy_from_slice(&sealed[32..]);
        let tag = Tag::from(tag_bytes);
        self.verify_cipher
            .decrypt_inout_detached(&nonce, &aad, InOutBuf::from(buf.as_mut_slice()), &tag)
            .map_err(|_| {
                TossError::chunk_corrupted(format!(
                    "AEAD verify hash mismatch on file {file_index} chunk {chunk_index}"
                ))
            })?;
        Ok(buf)
    }
}
