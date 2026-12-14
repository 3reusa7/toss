use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    path::Path,
};

use data_encoding::{BASE32_NOPAD, BASE64URL_NOPAD};
use iroh::{
    endpoint::{RecvStream, SendStream},
    EndpointAddr, EndpointId, RelayUrl,
};
use serde::{Deserialize, Serialize};

use crate::core::{
    buf_pool::{self, PooledBuf},
    error::{TossError, TossResult},
    security::to_fs_path,
};

pub const PROTOCOL_VERSION: u16 = 1;
pub const TOSS_ALPN: &[u8] = b"/toss/xfer/1";
pub const CHUNK_SIZE: usize = 1024 * 1024;
pub const LARGE_SAMPLE_THRESHOLD: u64 = 4 * 1024 * 1024;
pub const TINY_FILE_THRESHOLD: u64 = 128 * 1024;
pub const PACKED_BATCH_MAX_FILES: usize = 512;
pub const PACKED_BATCH_MAX_BYTES: u64 = 4 * 1024 * 1024;
pub const MAX_MANIFEST_FRAME_LEN: usize = 64 * 1024 * 1024;

const COMPACT_TICKET_PREFIX: &str = "TOSS-";
const COMPACT_TICKET_VERSION: u8 = 2;
const LEGACY_V1_PREFIX: &str = "toss1";
const LEGACY_V1_VERSION: u8 = 1;
const LEGACY_BLOB_PREFIX: &str = "blob";

const FLAG_LOCKED: u8 = 0x01;
const FLAG_LOOPBACK_PORT: u8 = 0x02;
const FLAG_IPV4_HINT: u8 = 0x04;
const KNOWN_FLAGS_MASK: u8 = FLAG_LOCKED | FLAG_LOOPBACK_PORT | FLAG_IPV4_HINT;

pub const FRAME_FLAG_EOF_PLAIN: u8 = 0x01;
pub const FRAME_FLAG_EOF_SEALED: u8 = 0x02;

const RELAY_NONE: u8 = 0x00;
const RELAY_CUSTOM: u8 = 0xFF;
const STANDARD_RELAYS: &[(u8, &str)] = &[
    (0x01, "https://use1-1.relay.n0.iroh.link./"),
    (0x02, "https://usw1-1.relay.n0.iroh.link./"),
    (0x03, "https://euc1-1.relay.n0.iroh.link./"),
    (0x04, "https://aps1-1.relay.n0.iroh.link./"),
    (0x05, "https://use1-1.staging-relay.n0.iroh.link./"),
    (0x06, "https://euc1-1.staging-relay.n0.iroh.link./"),
];

const SAMPLE_SIZE: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TossTicket {
    pub version: u8,
    pub addr: EndpointAddr,
    pub session_id: [u8; 16],
    pub locked: bool,
    pub salt: [u8; 16],
    pub base_nonce: [u8; 12],
}

fn normalize_relay_host(raw: &str) -> String {
    raw.trim()
        .trim_end_matches('/')
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

fn standard_relay_index(url: &RelayUrl) -> Option<u8> {
    let needle = normalize_relay_host(url.as_str());
    for &(idx, candidate) in STANDARD_RELAYS {
        if normalize_relay_host(candidate) == needle {
            return Some(idx);
        }
    }
    None
}

fn standard_relay_url(idx: u8) -> Option<RelayUrl> {
    STANDARD_RELAYS
        .iter()
        .find(|&&(id, _)| id == idx)
        .and_then(|&(_, raw)| raw.parse::<RelayUrl>().ok())
}

fn pick_best_ipv4_hint(addr: &EndpointAddr) -> (Option<u16>, Option<SocketAddrV4>) {
    let mut loopback_port: Option<u16> = None;
    let mut private_hint: Option<SocketAddrV4> = None;
    let mut public_hint: Option<SocketAddrV4> = None;

    for sock in addr.ip_addrs() {
        if let SocketAddr::V4(v4) = sock {
            let ip = *v4.ip();
            if ip == Ipv4Addr::LOCALHOST {
                if loopback_port.is_none() {
                    loopback_port = Some(v4.port());
                }
            } else if ip.is_private() {
                if private_hint.is_none() {
                    private_hint = Some(*v4);
                }
            } else if !ip.is_unspecified() && !ip.is_link_local() && public_hint.is_none() {
                public_hint = Some(*v4);
            }
        }
    }

    if let Some(hint) = public_hint.or(private_hint) {
        (None, Some(hint))
    } else {
        (loopback_port, None)
    }
}

impl TossTicket {
    /// Encodes into the compact Base58 `TOSS-...` format:
    /// `[version:1B=2][flags:1B][node_id:32B][session_id:16B][relay_hint][optional lock][optional ipv4 hint]`
    pub fn encode(&self) -> TossResult<String> {
        let mut buf = Vec::with_capacity(90);
        buf.push(COMPACT_TICKET_VERSION);

        let relay_opt = self.addr.relay_urls().next();
        let mut flags = if self.locked { FLAG_LOCKED } else { 0 };
        let (loopback_port, ipv4_hint) = pick_best_ipv4_hint(&self.addr);

        if ipv4_hint.is_some() {
            flags |= FLAG_IPV4_HINT;
        } else if loopback_port.is_some() {
            flags |= FLAG_LOOPBACK_PORT;
        }

        buf.push(flags);
        buf.extend_from_slice(self.addr.id.as_bytes());
        buf.extend_from_slice(&self.session_id);

        if let Some(relay_url) = relay_opt {
            if let Some(idx) = standard_relay_index(relay_url) {
                buf.push(idx);
            } else {
                let raw_bytes = relay_url.as_str().as_bytes();
                let len = u16::try_from(raw_bytes.len()).map_err(|_| TossError::InvalidTicket)?;
                if raw_bytes.len() > 512 {
                    return Err(TossError::InvalidTicket);
                }
                buf.push(RELAY_CUSTOM);
                buf.extend_from_slice(&len.to_le_bytes());
                buf.extend_from_slice(raw_bytes);
            }
        } else {
            buf.push(RELAY_NONE);
        }

        if self.locked {
            buf.extend_from_slice(&self.salt);
            buf.extend_from_slice(&self.base_nonce);
        }

        if let Some(v4) = ipv4_hint {
            buf.extend_from_slice(&v4.ip().octets());
            buf.extend_from_slice(&v4.port().to_le_bytes());
        } else if let Some(port) = loopback_port {
            buf.extend_from_slice(&port.to_le_bytes());
        }

        Ok(format!(
            "{COMPACT_TICKET_PREFIX}{}",
            bs58::encode(&buf).into_string()
        ))
    }

    #[cfg(test)]
    pub fn encode_legacy_v1(&self) -> TossResult<String> {
        let mut legacy = self.clone();
        legacy.version = LEGACY_V1_VERSION;
        let bytes = postcard::to_stdvec(&legacy).map_err(TossError::engine)?;
        Ok(format!("{LEGACY_V1_PREFIX}{}", BASE64URL_NOPAD.encode(&bytes)))
    }

    pub fn decode(raw: &str) -> TossResult<Self> {
        let trimmed = raw.trim();
        if let Some(encoded) = trimmed
            .strip_prefix(COMPACT_TICKET_PREFIX)
            .or_else(|| trimmed.strip_prefix("toss-"))
        {
            return Self::decode_compact_v2(encoded);
        }
        if let Some(encoded) = trimmed.strip_prefix(LEGACY_V1_PREFIX) {
            let bytes = BASE64URL_NOPAD
                .decode(encoded.as_bytes())
                .map_err(|_| TossError::InvalidTicket)?;
            let ticket: Self = postcard::from_bytes(&bytes).map_err(|_| TossError::InvalidTicket)?;
            if ticket.version != LEGACY_V1_VERSION {
                return Err(TossError::InvalidTicket);
            }
            return Ok(ticket);
        }
        if let Some(encoded) = trimmed.strip_prefix(LEGACY_BLOB_PREFIX) {
            return Self::decode_legacy_blob(encoded);
        }
        Err(TossError::InvalidTicket)
    }

    fn decode_compact_v2(encoded: &str) -> TossResult<Self> {
        let bytes = bs58::decode(encoded)
            .into_vec()
            .map_err(|_| TossError::InvalidTicket)?;
        // Minimum: version(1) + flags(1) + node_id(32) + session_id(16) + relay_idx(1) = 51 bytes
        if bytes.len() < 51 {
            return Err(TossError::InvalidTicket);
        }
        if bytes[0] != COMPACT_TICKET_VERSION {
            return Err(TossError::InvalidTicket);
        }
        let flags = bytes[1];
        if (flags & !KNOWN_FLAGS_MASK) != 0 {
            return Err(TossError::InvalidTicket);
        }
        if (flags & FLAG_LOOPBACK_PORT) != 0 && (flags & FLAG_IPV4_HINT) != 0 {
            return Err(TossError::InvalidTicket);
        }

        let id_bytes: [u8; 32] = bytes[2..34].try_into().map_err(|_| TossError::InvalidTicket)?;
        let node_id = EndpointId::from_bytes(&id_bytes).map_err(|_| TossError::InvalidTicket)?;
        let session_id: [u8; 16] = bytes[34..50].try_into().map_err(|_| TossError::InvalidTicket)?;

        let mut cursor = 50usize;
        let relay_tag = *bytes.get(cursor).ok_or(TossError::InvalidTicket)?;
        cursor += 1;

        let mut addr = EndpointAddr::new(node_id);
        match relay_tag {
            RELAY_NONE => {}
            RELAY_CUSTOM => {
                let len_bytes: [u8; 2] = bytes
                    .get(cursor..cursor + 2)
                    .and_then(|s| s.try_into().ok())
                    .ok_or(TossError::InvalidTicket)?;
                cursor += 2;
                let url_len = u16::from_le_bytes(len_bytes) as usize;
                if url_len == 0 || url_len > 512 {
                    return Err(TossError::InvalidTicket);
                }
                let url_slice = bytes
                    .get(cursor..cursor + url_len)
                    .ok_or(TossError::InvalidTicket)?;
                cursor += url_len;
                let url_str = std::str::from_utf8(url_slice).map_err(|_| TossError::InvalidTicket)?;
                let relay_url: RelayUrl = url_str.parse().map_err(|_| TossError::InvalidTicket)?;
                addr = addr.with_relay_url(relay_url);
            }
            idx => {
                let relay_url = standard_relay_url(idx).ok_or(TossError::InvalidTicket)?;
                addr = addr.with_relay_url(relay_url);
            }
        }

        let locked = (flags & FLAG_LOCKED) != 0;
        let (salt, base_nonce) = if locked {
            let salt_slice = bytes
                .get(cursor..cursor + 16)
                .ok_or(TossError::InvalidTicket)?;
            let salt: [u8; 16] = salt_slice.try_into().map_err(|_| TossError::InvalidTicket)?;
            cursor += 16;
            let nonce_slice = bytes
                .get(cursor..cursor + 12)
                .ok_or(TossError::InvalidTicket)?;
            let nonce: [u8; 12] = nonce_slice.try_into().map_err(|_| TossError::InvalidTicket)?;
            cursor += 12;
            (salt, nonce)
        } else {
            ([0u8; 16], [0u8; 12])
        };

        if (flags & FLAG_LOOPBACK_PORT) != 0 {
            let port_bytes: [u8; 2] = bytes
                .get(cursor..cursor + 2)
                .and_then(|s| s.try_into().ok())
                .ok_or(TossError::InvalidTicket)?;
            cursor += 2;
            let port = u16::from_le_bytes(port_bytes);
            addr = addr.with_ip_addr(SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)));
        } else if (flags & FLAG_IPV4_HINT) != 0 {
            let ip_bytes: [u8; 4] = bytes
                .get(cursor..cursor + 4)
                .and_then(|s| s.try_into().ok())
                .ok_or(TossError::InvalidTicket)?;
            cursor += 4;
            let port_bytes: [u8; 2] = bytes
                .get(cursor..cursor + 2)
                .and_then(|s| s.try_into().ok())
                .ok_or(TossError::InvalidTicket)?;
            cursor += 2;
            let ip = Ipv4Addr::from(ip_bytes);
            let port = u16::from_le_bytes(port_bytes);
            addr = addr.with_ip_addr(SocketAddr::V4(SocketAddrV4::new(ip, port)));
        }

        if cursor != bytes.len() {
            return Err(TossError::InvalidTicket);
        }

        Ok(Self {
            version: COMPACT_TICKET_VERSION,
            addr,
            session_id,
            locked,
            salt,
            base_nonce,
        })
    }

    fn decode_legacy_blob(encoded: &str) -> TossResult<Self> {
        #[derive(Deserialize)]
        struct LegacyBlobTicket {
            addr: EndpointAddr,
            _format: u8,
            hash: [u8; 32],
        }

        let upper = encoded.to_ascii_uppercase();
        let bytes = BASE32_NOPAD
            .decode(upper.as_bytes())
            .map_err(|_| TossError::InvalidTicket)?;

        if let Ok(parsed) = postcard::from_bytes::<LegacyBlobTicket>(&bytes) {
            let mut session_id = [0u8; 16];
            session_id.copy_from_slice(&parsed.hash[..16]);
            return Ok(Self {
                version: LEGACY_V1_VERSION,
                addr: parsed.addr,
                session_id,
                locked: false,
                salt: [0u8; 16],
                base_nonce: [0u8; 12],
            });
        }

        if bytes.len() >= 64 {
            let id_bytes: [u8; 32] = bytes[..32].try_into().map_err(|_| TossError::InvalidTicket)?;
            let node_id = EndpointId::from_bytes(&id_bytes).map_err(|_| TossError::InvalidTicket)?;
            let mut session_id = [0u8; 16];
            session_id.copy_from_slice(&bytes[bytes.len() - 32..bytes.len() - 16]);
            return Ok(Self {
                version: LEGACY_V1_VERSION,
                addr: EndpointAddr::new(node_id),
                session_id,
                locked: false,
                salt: [0u8; 16],
                base_nonce: [0u8; 12],
            });
        }

        Err(TossError::InvalidTicket)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Handshake {
    pub protocol_version: u16,
    pub session_id: [u8; 16],
    pub auth_proof: [u8; 32],
    pub flags: u32,
}

impl Handshake {
    pub fn new(session_id: [u8; 16], auth_proof: [u8; 32], flags: u32) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            session_id,
            auth_proof,
            flags,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestItem {
    pub file_index: u32,
    pub name: String,
    pub relative_path: String,
    pub size: u64,
    pub fingerprint: String,
    pub chunk_size: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub protocol_version: u16,
    pub items: Vec<ManifestItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PackedSmallBatch {
    pub file_indices: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResumeBitmap {
    pub file_index: u32,
    pub verified_bytes: u64,
    pub verified_chunks: u64,
    pub last_chunk_hash: [u8; 32],
}

#[derive(Debug, Clone)]
pub struct ParallelChunkFrame {
    pub file_index: u32,
    pub chunk_index: u64,
    pub flags: u8,
    pub chunk_hash_or_tag: [u8; 32],
    pub eof_hash: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireRequest {
    GetManifest(Handshake),
    VerifyChunk {
        handshake: Handshake,
        resume: ResumeBitmap,
    },
    GetRange {
        handshake: Handshake,
        file_index: u32,
        start_chunk: u64,
        end_chunk: u64,
        want_eof_hash: bool,
    },
    VerifyFileEof {
        handshake: Handshake,
        file_index: u32,
    },
    PackedStream(Handshake),
    ConfirmComplete(Handshake),
}

impl WireRequest {
    pub fn handshake(&self) -> &Handshake {
        match self {
            WireRequest::GetManifest(h)
            | WireRequest::VerifyChunk { handshake: h, .. }
            | WireRequest::GetRange { handshake: h, .. }
            | WireRequest::VerifyFileEof { handshake: h, .. }
            | WireRequest::PackedStream(h)
            | WireRequest::ConfirmComplete(h) => h,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireStatus {
    Ok = 0,
    AuthFailed = 1,
    InvalidSession = 2,
    OutOfRange = 3,
    IoError = 4,
    Revoked = 5,
    ProtocolMismatch = 6,
}

impl WireStatus {
    pub fn from_u8(val: u8) -> Option<Self> {
        match val {
            0 => Some(Self::Ok),
            1 => Some(Self::AuthFailed),
            2 => Some(Self::InvalidSession),
            3 => Some(Self::OutOfRange),
            4 => Some(Self::IoError),
            5 => Some(Self::Revoked),
            6 => Some(Self::ProtocolMismatch),
            _ => None,
        }
    }

    pub fn into_error(self) -> TossError {
        match self {
            Self::Ok => TossError::engine("unexpected ok status"),
            Self::AuthFailed => TossError::WrongPassword,
            Self::InvalidSession => TossError::InvalidTicket,
            Self::OutOfRange => TossError::protocol_mismatch("wire request index out of range"),
            Self::IoError => TossError::FileNotFound,
            Self::Revoked => TossError::TicketExpired,
            Self::ProtocolMismatch => {
                TossError::protocol_mismatch("remote peer reported protocol mismatch")
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {
    pub protocol_version: u16,
    pub status: WireStatus,
    pub detail_code: u8,
}

impl Ack {
    pub fn ok() -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            status: WireStatus::Ok,
            detail_code: 0,
        }
    }

    pub fn err(status: WireStatus, detail_code: u8) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            status,
            detail_code,
        }
    }

    pub fn to_bytes(&self) -> [u8; 4] {
        let ver = self.protocol_version.to_le_bytes();
        [ver[0], ver[1], self.status as u8, self.detail_code]
    }

    pub fn from_bytes(raw: [u8; 4]) -> TossResult<Self> {
        let protocol_version = u16::from_le_bytes([raw[0], raw[1]]);
        if protocol_version != PROTOCOL_VERSION {
            return Err(TossError::protocol_mismatch(format!(
                "unsupported ack protocol version {protocol_version} (expected {PROTOCOL_VERSION})"
            )));
        }
        let status = WireStatus::from_u8(raw[2])
            .ok_or_else(|| TossError::protocol_mismatch(format!("unknown wire status {}", raw[2])))?;
        Ok(Self {
            protocol_version,
            status,
            detail_code: raw[3],
        })
    }
}

pub async fn write_frame(send: &mut SendStream, bytes: &[u8]) -> TossResult<()> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| TossError::protocol_mismatch("frame length exceeds u32"))?;
    send.write_all(&len.to_le_bytes())
        .await
        .map_err(|e| TossError::connection_failed(format!("write frame len: {e}")))?;
    if !bytes.is_empty() {
        send.write_all(bytes)
            .await
            .map_err(|e| TossError::connection_failed(format!("write frame body: {e}")))?;
    }
    Ok(())
}

pub async fn read_frame(recv: &mut RecvStream, max_len: usize) -> TossResult<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .map_err(|e| TossError::connection_failed(format!("read frame len: {e}")))?;
    let len = u32::from_le_bytes(len_buf) as usize;
    let limit = max_len.min(MAX_MANIFEST_FRAME_LEN);
    if len > limit {
        return Err(TossError::protocol_mismatch(format!(
            "incoming frame length {len} exceeds cap {limit}"
        )));
    }
    let mut buf = vec![0u8; len];
    if len > 0 {
        recv.read_exact(&mut buf)
            .await
            .map_err(|e| TossError::connection_failed(format!("read frame body: {e}")))?;
    }
    Ok(buf)
}

pub async fn write_request(send: &mut SendStream, req: &WireRequest) -> TossResult<()> {
    let bytes = postcard::to_stdvec(req).map_err(TossError::engine)?;
    write_frame(send, &bytes).await
}

pub async fn read_request(recv: &mut RecvStream) -> TossResult<WireRequest> {
    let bytes = read_frame(recv, 64 * 1024).await?;
    postcard::from_bytes(&bytes)
        .map_err(|e| TossError::protocol_mismatch(format!("malformed wire request: {e}")))
}

pub async fn write_ack(send: &mut SendStream, ack: Ack) -> TossResult<()> {
    send.write_all(&ack.to_bytes())
        .await
        .map_err(|e| TossError::connection_failed(format!("write ack: {e}")))
}

pub async fn read_ack(recv: &mut RecvStream) -> TossResult<Ack> {
    let mut buf = [0u8; 4];
    recv.read_exact(&mut buf)
        .await
        .map_err(|e| TossError::connection_failed(format!("read ack: {e}")))?;
    Ack::from_bytes(buf)
}

/// Writes one chunk frame onto a QUIC stream:
/// `[file_index: u32 LE][chunk_index: u64 LE][payload_len: u32 LE][flags: u8][tag_or_hash: 32B][optional eof][payload]`
pub async fn write_parallel_chunk_frame(
    send: &mut SendStream,
    frame: &ParallelChunkFrame,
    payload: &[u8],
) -> TossResult<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| TossError::protocol_mismatch("chunk payload exceeds u32"))?;
    let mut hdr_buf = [0u8; 97];
    hdr_buf[0..4].copy_from_slice(&frame.file_index.to_le_bytes());
    hdr_buf[4..12].copy_from_slice(&frame.chunk_index.to_le_bytes());
    hdr_buf[12..16].copy_from_slice(&len.to_le_bytes());
    hdr_buf[16] = frame.flags;
    hdr_buf[17..49].copy_from_slice(&frame.chunk_hash_or_tag);
    let mut hdr_len = 49usize;
    if let Some(ref eof) = frame.eof_hash {
        let expected = if (frame.flags & FRAME_FLAG_EOF_SEALED) != 0 {
            48
        } else {
            32
        };
        if eof.len() != expected {
            return Err(TossError::protocol_mismatch("invalid eof hash length"));
        }
        hdr_buf[49..49 + expected].copy_from_slice(eof);
        hdr_len += expected;
    }
    send.write_all(&hdr_buf[..hdr_len])
        .await
        .map_err(|e| TossError::connection_failed(format!("write chunk header: {e}")))?;
    if !payload.is_empty() {
        send.write_all(payload)
            .await
            .map_err(|e| TossError::connection_failed(format!("write chunk payload: {e}")))?;
    }
    Ok(())
}

/// Reads one parallel chunk frame from a QUIC stream directly into a caller-provided reusable buffer.
pub async fn read_parallel_chunk_frame_into(
    recv: &mut RecvStream,
    buf: &mut PooledBuf,
) -> TossResult<ParallelChunkFrame> {
    let mut hdr = [0u8; 49];
    recv.read_exact(&mut hdr)
        .await
        .map_err(|e| TossError::connection_failed(format!("read chunk header: {e}")))?;
    let file_index = u32::from_le_bytes(hdr[0..4].try_into().map_err(|_| {
        TossError::protocol_mismatch("corrupt chunk header file_index")
    })?);
    let chunk_index = u64::from_le_bytes(hdr[4..12].try_into().map_err(|_| {
        TossError::protocol_mismatch("corrupt chunk header chunk_index")
    })?);
    let len = u32::from_le_bytes(hdr[12..16].try_into().map_err(|_| {
        TossError::protocol_mismatch("corrupt chunk header length")
    })?) as usize;
    if len > CHUNK_SIZE {
        return Err(TossError::protocol_mismatch(format!(
            "chunk frame length {len} exceeds CHUNK_SIZE {CHUNK_SIZE}"
        )));
    }
    let flags = hdr[16];
    let mut chunk_hash_or_tag = [0u8; 32];
    chunk_hash_or_tag.copy_from_slice(&hdr[17..49]);

    let eof_hash = if (flags & FRAME_FLAG_EOF_SEALED) != 0 {
        let mut eof = vec![0u8; 48];
        recv.read_exact(&mut eof)
            .await
            .map_err(|e| TossError::connection_failed(format!("read sealed eof hash: {e}")))?;
        Some(eof)
    } else if (flags & FRAME_FLAG_EOF_PLAIN) != 0 {
        let mut eof = vec![0u8; 32];
        recv.read_exact(&mut eof)
            .await
            .map_err(|e| TossError::connection_failed(format!("read plain eof hash: {e}")))?;
        Some(eof)
    } else {
        None
    };

    buf.set_len_exact(len);
    if len > 0 {
        recv.read_exact(&mut buf[..len])
            .await
            .map_err(|e| TossError::connection_failed(format!("read chunk payload: {e}")))?;
    }

    Ok(ParallelChunkFrame {
        file_index,
        chunk_index,
        flags,
        chunk_hash_or_tag,
        eof_hash,
    })
}

/// Writes a batch of tiny file indices (`PackedSmallBatch`) onto a persistent packed QUIC stream.
/// Sending an empty slice writes `count = 0` to signal end-of-stream.
pub async fn write_packed_batch_request(
    send: &mut SendStream,
    batch: &PackedSmallBatch,
) -> TossResult<()> {
    let count = u32::try_from(batch.file_indices.len())
        .map_err(|_| TossError::protocol_mismatch("packed batch size exceeds u32"))?;
    let mut buf = Vec::with_capacity(4 + batch.file_indices.len() * 4);
    buf.extend_from_slice(&count.to_le_bytes());
    for &idx in &batch.file_indices {
        buf.extend_from_slice(&idx.to_le_bytes());
    }
    send.write_all(&buf)
        .await
        .map_err(|e| TossError::connection_failed(format!("write packed batch: {e}")))?;
    Ok(())
}

/// Reads a `PackedSmallBatch` from a persistent packed QUIC stream.
/// Returns an empty `PackedSmallBatch` on `count == 0` or clean EOF.
pub async fn read_packed_batch_request(recv: &mut RecvStream) -> TossResult<PackedSmallBatch> {
    let mut count_buf = [0u8; 4];
    match recv.read_exact(&mut count_buf).await {
        Ok(()) => {}
        Err(iroh::endpoint::ReadExactError::FinishedEarly(0)) => {
            return Ok(PackedSmallBatch {
                file_indices: Vec::new(),
            })
        }
        Err(e) => return Err(TossError::connection_failed(format!("read packed count: {e}"))),
    }
    let count = u32::from_le_bytes(count_buf) as usize;
    if count == 0 {
        return Ok(PackedSmallBatch {
            file_indices: Vec::new(),
        });
    }
    if count > 4096 {
        return Err(TossError::protocol_mismatch(format!(
            "packed batch count {count} exceeds limit 4096"
        )));
    }
    let mut raw = vec![0u8; count * 4];
    recv.read_exact(&mut raw)
        .await
        .map_err(|e| TossError::connection_failed(format!("read packed indices: {e}")))?;
    let mut out = Vec::with_capacity(count);
    let (chunks, _) = raw.as_chunks::<4>();
    for &chunk in chunks {
        out.push(u32::from_le_bytes(chunk));
    }
    Ok(PackedSmallBatch { file_indices: out })
}

/// Appends one serialized tiny-file frame (`[status: u8][file_index: u32 LE][size: u32 LE][tag_or_hash: 32][payload]`) into `out`.
pub fn append_packed_file_frame(
    out: &mut Vec<u8>,
    status: WireStatus,
    file_index: u32,
    tag_or_hash: &[u8; 32],
    payload: &[u8],
) -> TossResult<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| TossError::protocol_mismatch("packed file length exceeds u32"))?;
    let mut hdr = [0u8; 41];
    hdr[0] = status as u8;
    hdr[1..5].copy_from_slice(&file_index.to_le_bytes());
    hdr[5..9].copy_from_slice(&len.to_le_bytes());
    hdr[9..41].copy_from_slice(tag_or_hash);
    out.extend_from_slice(&hdr);
    if !payload.is_empty() {
        out.extend_from_slice(payload);
    }
    Ok(())
}

/// Writes one tiny-file frame onto a persistent packed QUIC stream:
/// `[status: u8][file_index: u32 LE][size: u32 LE][tag_or_hash: 32][payload]`
#[allow(dead_code)]
pub async fn write_packed_file_frame(
    send: &mut SendStream,
    status: WireStatus,
    file_index: u32,
    tag_or_hash: &[u8; 32],
    payload: &[u8],
) -> TossResult<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| TossError::protocol_mismatch("packed file length exceeds u32"))?;
    let mut hdr = [0u8; 41];
    hdr[0] = status as u8;
    hdr[1..5].copy_from_slice(&file_index.to_le_bytes());
    hdr[5..9].copy_from_slice(&len.to_le_bytes());
    hdr[9..41].copy_from_slice(tag_or_hash);
    send.write_all(&hdr)
        .await
        .map_err(|e| TossError::connection_failed(format!("write packed header: {e}")))?;
    if !payload.is_empty() {
        send.write_all(payload)
            .await
            .map_err(|e| TossError::connection_failed(format!("write packed payload: {e}")))?;
    }
    Ok(())
}

/// Reads one tiny-file frame from a persistent packed QUIC stream into a reusable buffer.
pub async fn read_packed_file_frame(
    recv: &mut RecvStream,
    buf: &mut Vec<u8>,
) -> TossResult<(WireStatus, u32, usize, [u8; 32])> {
    let mut hdr = [0u8; 41];
    recv.read_exact(&mut hdr)
        .await
        .map_err(|e| TossError::connection_failed(format!("read packed header: {e}")))?;
    let status = WireStatus::from_u8(hdr[0])
        .ok_or_else(|| TossError::protocol_mismatch(format!("invalid packed status {}", hdr[0])))?;
    let file_index = u32::from_le_bytes(
        hdr[1..5]
            .try_into()
            .map_err(|_| TossError::protocol_mismatch("corrupt packed file_index"))?,
    );
    let len = u32::from_le_bytes(
        hdr[5..9]
            .try_into()
            .map_err(|_| TossError::protocol_mismatch("corrupt packed file length"))?,
    ) as usize;
    if len > TINY_FILE_THRESHOLD as usize {
        return Err(TossError::protocol_mismatch(format!(
            "packed file len {len} exceeds tiny threshold"
        )));
    }
    let mut tag_or_hash = [0u8; 32];
    tag_or_hash.copy_from_slice(&hdr[9..41]);
    if buf.len() < len {
        buf.resize(len, 0);
    }
    if len > 0 {
        recv.read_exact(&mut buf[..len])
            .await
            .map_err(|e| TossError::connection_failed(format!("read packed payload: {e}")))?;
    }
    Ok((status, file_index, len, tag_or_hash))
}

/// Computes the deterministic BLAKE3 chunk-tree EOF digest from ordered per-chunk 32-byte hashes.
pub fn compute_chunk_tree_eof(chunk_hashes: &[[u8; 32]]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"toss-eof-v1:");
    hasher.update(&(chunk_hashes.len() as u64).to_le_bytes());
    for h in chunk_hashes {
        hasher.update(h);
    }
    *hasher.finalize().as_bytes()
}

/// Zero-open metadata fingerprint for small files (< 4 MiB) during staging.
pub fn compute_metadata_fingerprint(relative_path: &str, size: u64, mtime_ns: i128) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"toss-meta-v1:");
    hasher.update(relative_path.as_bytes());
    hasher.update(&size.to_le_bytes());
    hasher.update(&mtime_ns.to_le_bytes());
    hasher.finalize().to_hex().to_string()
}

/// Instant (<1ms even on 1 TB) fingerprint from exact size + mtime + head/mid/tail 64 KiB BLAKE3 samples.
pub fn compute_fast_fingerprint(path: &Path, size: u64, mtime_ms: i64) -> TossResult<String> {
    let fs_path = to_fs_path(path);
    let mut file = File::open(&fs_path)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(&size.to_le_bytes());
    hasher.update(&mtime_ms.to_le_bytes());

    if size <= (SAMPLE_SIZE as u64) * 3 {
        let len = size as usize;
        if len > 0 {
            buf_pool::with_small_scratch_buf(len, |buf| -> TossResult<()> {
                file.read_exact(buf)?;
                hasher.update(buf);
                Ok(())
            })?;
        }
    } else {
        buf_pool::with_small_scratch_buf(SAMPLE_SIZE, |buf| -> TossResult<()> {
            file.read_exact(buf)?;
            hasher.update(buf);

            let mid_offset = (size / 2).saturating_sub((SAMPLE_SIZE / 2) as u64);
            file.seek(SeekFrom::Start(mid_offset))?;
            file.read_exact(buf)?;
            hasher.update(buf);

            let tail_offset = size.saturating_sub(SAMPLE_SIZE as u64);
            file.seek(SeekFrom::Start(tail_offset))?;
            file.read_exact(buf)?;
            hasher.update(buf);
            Ok(())
        })?;
    }

    Ok(hasher.finalize().to_hex().to_string())
}

pub fn chunk_count_for_size(size: u64) -> u64 {
    if size == 0 {
        0
    } else {
        size.div_ceil(CHUNK_SIZE as u64)
    }
}
