//! `toss-core` — Shared Toss v2 Turbo P2P QUIC file transfer engine (Desktop + Android).
//!
//! Custom `b"toss/v2"` direct QUIC protocol over `iroh 1.7.0` (zero `iroh-blobs`):
//! - BBRv3 congestion control (`noq_proto::congestion::Bbr3Config`) + high-BDP windows
//! - Dual-stack IPv4/IPv6, mDNS LAN discovery, automatic UPnP/NAT-PMP/PCP portmapper
//! - Optional custom relay URL (`RelayMode::Default` when empty)
//! - Lossless `TOSS-...` v3 ticket preserving `EndpointId`, `RelayUrl`, and ALL IPv4/IPv6 addresses
//! - Zero-wait manifest start (< 500ms even for 30,000+ files) + on-the-fly BLAKE3
//! - Optional password auth via random 32-byte nonce + BLAKE3 keyed MAC (zero cleartext)
//! - Multi-stream 4 MiB chunk slicing with exact bitset resume (`> 16 MiB`)
//! - 8-stream zero-stall pipelining (`<= 16 MiB`) with 4 MiB `BufWriter`
//! - Batched SQLite WAL commits (500ms or 100 items) & throttled 150ms progress telemetry

pub mod archive;
pub mod error;
pub mod net;
pub mod protocol;
pub mod receiver;
pub mod sender;
pub mod ticket;

pub use archive::{ArchiveBatcher, ArchiveStore, ArchiveTransferRow, ChunkBitset};
pub use error::{TossError, TossResult};
pub use net::{
    bind_endpoint, bind_endpoint_with_key, build_turbo_transport_config, parse_custom_relay_url,
    sample_connection_telemetry, wait_endpoint_ready, ConnectionTelemetry, ConnectionType,
    NetConfig, CONNECTION_RECEIVE_WINDOW, NAT_KEEPALIVE_INTERVAL, SEND_WINDOW,
    STREAM_RECEIVE_WINDOW, TOSS_V2_ALPN,
};
pub use protocol::{
    check_disk_space, chunk_count_for_size, chunk_len_for_index, compute_auth_mac,
    derive_password_key, sanitize_rel_path, Manifest, ManifestFile, DIRECT_LARGE_STREAMS,
    DIRECT_SMALL_STREAMS, LARGE_CHUNK_SIZE, LARGE_FILE_THRESHOLD, PROGRESS_THROTTLE_MS,
    PROTOCOL_VERSION, RELAY_LARGE_STREAMS, RELAY_SMALL_STREAMS, SMALL_BUF_WRITER_SIZE,
};
pub use receiver::{preview_ticket, receive_ticket, ReceiveResult};
pub use sender::{
    build_manifest_fast, start_send, ActiveSender, FileReadyEvent, NoopEvents, ProgressEvent,
    SendEntry, TransferEvents,
};
pub use ticket::{TossTicket, TICKET_PREFIX};
