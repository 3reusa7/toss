use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use data_encoding::BASE64URL_NOPAD;
use iroh::{EndpointAddr, EndpointId, RelayUrl};
use serde::{Deserialize, Serialize};

use crate::error::{TossError, TossResult};

pub const TICKET_PREFIX: &str = "TOSS-";
const TICKET_VERSION_V3: u8 = 3;
const TICKET_VERSION_V2_LEGACY: u8 = 2;
const LEGACY_V1_PREFIX: &str = "toss1";
const LEGACY_V1_VERSION: u8 = 1;

const FLAG_LOCKED: u8 = 0x01;
const FLAG_V2_LOOPBACK_PORT: u8 = 0x02;
const FLAG_V2_IPV4_HINT: u8 = 0x04;
const KNOWN_V2_FLAGS: u8 = FLAG_LOCKED | FLAG_V2_LOOPBACK_PORT | FLAG_V2_IPV4_HINT;
const KNOWN_V3_FLAGS: u8 = FLAG_LOCKED;

const RELAY_NONE: u8 = 0x00;
const RELAY_CUSTOM: u8 = 0xFF;
const ADDR_TAG_V4: u8 = 0x04;
const ADDR_TAG_V6: u8 = 0x06;

const STANDARD_RELAYS: &[(u8, &str)] = &[
    (0x01, "https://use1-1.relay.n0.iroh.link./"),
    (0x02, "https://usw1-1.relay.n0.iroh.link./"),
    (0x03, "https://euc1-1.relay.n0.iroh.link./"),
    (0x04, "https://aps1-1.relay.n0.iroh.link./"),
    (0x05, "https://use1-1.staging-relay.n0.iroh.link./"),
    (0x06, "https://euc1-1.staging-relay.n0.iroh.link./"),
];

/// Toss v2 Turbo transfer ticket preserving:
/// - `EndpointId` (32B Ed25519 public key)
/// - `RelayUrl` (standard indexed or full UTF-8 custom URL)
/// - **ALL** direct IPv4 AND IPv6 `SocketAddr`s (never stripped!)
/// - `session_id` (16B CSPRNG session identifier)
/// - `locked` flag (optional password protection)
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
    STANDARD_RELAYS
        .iter()
        .find(|&&(_, candidate)| normalize_relay_host(candidate) == needle)
        .map(|&(idx, _)| idx)
}

fn standard_relay_url(idx: u8) -> Option<RelayUrl> {
    STANDARD_RELAYS
        .iter()
        .find(|&&(id, _)| id == idx)
        .and_then(|&(_, raw)| raw.parse::<RelayUrl>().ok())
}

impl TossTicket {
    pub fn new(addr: EndpointAddr, session_id: [u8; 16], locked: bool) -> Self {
        Self {
            version: TICKET_VERSION_V3,
            addr,
            session_id,
            locked,
            salt: [0u8; 16],
            base_nonce: [0u8; 12],
        }
    }

    /// Encodes into the lossless v3 Base58 `TOSS-...` format preserving ALL IPv4 + IPv6 direct
    /// socket addresses, `EndpointId`, and `RelayUrl`.
    ///
    /// Layout:
    /// `[version:1B=3][flags:1B][endpoint_id:32B][session_id:16B]`
    /// `[relay_tag:1B (+ len:u16 + utf8 if custom)]`
    /// `[addr_count:1B]([0x04 + ipv4:4B + port:2B] | [0x06 + ipv6:16B + port:2B])*`
    pub fn encode(&self) -> TossResult<String> {
        let mut buf = Vec::with_capacity(128);
        buf.push(TICKET_VERSION_V3);
        let flags = if self.locked { FLAG_LOCKED } else { 0 };
        buf.push(flags);
        buf.extend_from_slice(self.addr.id.as_bytes());
        buf.extend_from_slice(&self.session_id);

        if let Some(relay_url) = self.addr.relay_urls().next() {
            if let Some(idx) = standard_relay_index(relay_url) {
                buf.push(idx);
            } else {
                let raw = relay_url.as_str().as_bytes();
                if raw.is_empty() || raw.len() > 512 {
                    return Err(TossError::InvalidTicket);
                }
                let len = u16::try_from(raw.len()).map_err(|_| TossError::InvalidTicket)?;
                buf.push(RELAY_CUSTOM);
                buf.extend_from_slice(&len.to_le_bytes());
                buf.extend_from_slice(raw);
            }
        } else {
            buf.push(RELAY_NONE);
        }

        // Collect ALL non-unspecified IPv4 and IPv6 addresses (up to 255).
        let addrs: Vec<SocketAddr> = self
            .addr
            .ip_addrs()
            .copied()
            .filter(|a| !a.ip().is_unspecified())
            .take(u8::MAX as usize)
            .collect();
        buf.push(addrs.len() as u8);
        for sock in addrs {
            match sock {
                SocketAddr::V4(v4) => {
                    buf.push(ADDR_TAG_V4);
                    buf.extend_from_slice(&v4.ip().octets());
                    buf.extend_from_slice(&v4.port().to_le_bytes());
                }
                SocketAddr::V6(v6) => {
                    buf.push(ADDR_TAG_V6);
                    buf.extend_from_slice(&v6.ip().octets());
                    buf.extend_from_slice(&v6.port().to_le_bytes());
                }
            }
        }

        Ok(format!("{TICKET_PREFIX}{}", bs58::encode(&buf).into_string()))
    }

    /// Decodes `TOSS-...` (v3 full IPv4/IPv6 AND legacy v2 compact) and legacy `toss1...` tickets.
    pub fn decode(raw: &str) -> TossResult<Self> {
        let trimmed = raw.trim();
        if let Some(encoded) = trimmed
            .strip_prefix(TICKET_PREFIX)
            .or_else(|| trimmed.strip_prefix("toss-"))
        {
            let bytes = bs58::decode(encoded)
                .into_vec()
                .map_err(|_| TossError::InvalidTicket)?;
            let version = *bytes.first().ok_or(TossError::InvalidTicket)?;
            return match version {
                TICKET_VERSION_V3 => Self::decode_v3(&bytes),
                TICKET_VERSION_V2_LEGACY => Self::decode_v2_legacy(&bytes),
                _ => Err(TossError::InvalidTicket),
            };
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
        Err(TossError::InvalidTicket)
    }

    fn parse_relay(bytes: &[u8], cursor: &mut usize) -> TossResult<Option<RelayUrl>> {
        let tag = *bytes.get(*cursor).ok_or(TossError::InvalidTicket)?;
        *cursor += 1;
        match tag {
            RELAY_NONE => Ok(None),
            RELAY_CUSTOM => {
                let len_slice: [u8; 2] = bytes
                    .get(*cursor..*cursor + 2)
                    .and_then(|s| s.try_into().ok())
                    .ok_or(TossError::InvalidTicket)?;
                *cursor += 2;
                let url_len = u16::from_le_bytes(len_slice) as usize;
                if url_len == 0 || url_len > 512 {
                    return Err(TossError::InvalidTicket);
                }
                let url_bytes = bytes
                    .get(*cursor..*cursor + url_len)
                    .ok_or(TossError::InvalidTicket)?;
                *cursor += url_len;
                let url_str = std::str::from_utf8(url_bytes).map_err(|_| TossError::InvalidTicket)?;
                let url = url_str
                    .parse::<RelayUrl>()
                    .map_err(|_| TossError::InvalidTicket)?;
                Ok(Some(url))
            }
            idx => standard_relay_url(idx).map(Some).ok_or(TossError::InvalidTicket),
        }
    }

    fn decode_v3(bytes: &[u8]) -> TossResult<Self> {
        // Minimum: version(1) + flags(1) + id(32) + session_id(16) + relay(1) + addr_count(1) = 52
        if bytes.len() < 52 {
            return Err(TossError::InvalidTicket);
        }
        let flags = bytes[1];
        if (flags & !KNOWN_V3_FLAGS) != 0 {
            return Err(TossError::InvalidTicket);
        }
        let id_bytes: [u8; 32] = bytes[2..34].try_into().map_err(|_| TossError::InvalidTicket)?;
        let id = EndpointId::from_bytes(&id_bytes).map_err(|_| TossError::InvalidTicket)?;
        let session_id: [u8; 16] = bytes[34..50].try_into().map_err(|_| TossError::InvalidTicket)?;

        let mut cursor = 50usize;
        let mut addr = EndpointAddr::new(id);
        if let Some(relay) = Self::parse_relay(bytes, &mut cursor)? {
            addr = addr.with_relay_url(relay);
        }

        let addr_count = *bytes.get(cursor).ok_or(TossError::InvalidTicket)? as usize;
        cursor += 1;

        for _ in 0..addr_count {
            let tag = *bytes.get(cursor).ok_or(TossError::InvalidTicket)?;
            cursor += 1;
            match tag {
                ADDR_TAG_V4 => {
                    let ip_slice: [u8; 4] = bytes
                        .get(cursor..cursor + 4)
                        .and_then(|s| s.try_into().ok())
                        .ok_or(TossError::InvalidTicket)?;
                    cursor += 4;
                    let port_slice: [u8; 2] = bytes
                        .get(cursor..cursor + 2)
                        .and_then(|s| s.try_into().ok())
                        .ok_or(TossError::InvalidTicket)?;
                    cursor += 2;
                    let sock = SocketAddr::V4(SocketAddrV4::new(
                        Ipv4Addr::from(ip_slice),
                        u16::from_le_bytes(port_slice),
                    ));
                    addr = addr.with_ip_addr(sock);
                }
                ADDR_TAG_V6 => {
                    let ip_slice: [u8; 16] = bytes
                        .get(cursor..cursor + 16)
                        .and_then(|s| s.try_into().ok())
                        .ok_or(TossError::InvalidTicket)?;
                    cursor += 16;
                    let port_slice: [u8; 2] = bytes
                        .get(cursor..cursor + 2)
                        .and_then(|s| s.try_into().ok())
                        .ok_or(TossError::InvalidTicket)?;
                    cursor += 2;
                    let sock = SocketAddr::V6(SocketAddrV6::new(
                        Ipv6Addr::from(ip_slice),
                        u16::from_le_bytes(port_slice),
                        0,
                        0,
                    ));
                    addr = addr.with_ip_addr(sock);
                }
                _ => return Err(TossError::InvalidTicket),
            }
        }

        if cursor != bytes.len() {
            return Err(TossError::InvalidTicket);
        }

        Ok(Self {
            version: TICKET_VERSION_V3,
            addr,
            session_id,
            locked: (flags & FLAG_LOCKED) != 0,
            salt: [0u8; 16],
            base_nonce: [0u8; 12],
        })
    }

    fn decode_v2_legacy(bytes: &[u8]) -> TossResult<Self> {
        if bytes.len() < 51 {
            return Err(TossError::InvalidTicket);
        }
        let flags = bytes[1];
        if (flags & !KNOWN_V2_FLAGS) != 0 {
            return Err(TossError::InvalidTicket);
        }
        if (flags & FLAG_V2_LOOPBACK_PORT) != 0 && (flags & FLAG_V2_IPV4_HINT) != 0 {
            return Err(TossError::InvalidTicket);
        }
        let id_bytes: [u8; 32] = bytes[2..34].try_into().map_err(|_| TossError::InvalidTicket)?;
        let id = EndpointId::from_bytes(&id_bytes).map_err(|_| TossError::InvalidTicket)?;
        let session_id: [u8; 16] = bytes[34..50].try_into().map_err(|_| TossError::InvalidTicket)?;

        let mut cursor = 50usize;
        let mut addr = EndpointAddr::new(id);
        if let Some(relay) = Self::parse_relay(bytes, &mut cursor)? {
            addr = addr.with_relay_url(relay);
        }

        let locked = (flags & FLAG_LOCKED) != 0;
        let (salt, base_nonce) = if locked {
            let salt: [u8; 16] = bytes
                .get(cursor..cursor + 16)
                .and_then(|s| s.try_into().ok())
                .ok_or(TossError::InvalidTicket)?;
            cursor += 16;
            let nonce: [u8; 12] = bytes
                .get(cursor..cursor + 12)
                .and_then(|s| s.try_into().ok())
                .ok_or(TossError::InvalidTicket)?;
            cursor += 12;
            (salt, nonce)
        } else {
            ([0u8; 16], [0u8; 12])
        };

        if (flags & FLAG_V2_LOOPBACK_PORT) != 0 {
            let port_bytes: [u8; 2] = bytes
                .get(cursor..cursor + 2)
                .and_then(|s| s.try_into().ok())
                .ok_or(TossError::InvalidTicket)?;
            cursor += 2;
            addr = addr.with_ip_addr(SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::LOCALHOST,
                u16::from_le_bytes(port_bytes),
            )));
        } else if (flags & FLAG_V2_IPV4_HINT) != 0 {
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
            addr = addr.with_ip_addr(SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::from(ip_bytes),
                u16::from_le_bytes(port_bytes),
            )));
        }

        if cursor != bytes.len() {
            return Err(TossError::InvalidTicket);
        }

        Ok(Self {
            version: TICKET_VERSION_V2_LEGACY,
            addr,
            session_id,
            locked,
            salt,
            base_nonce,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::SecretKey;

    #[test]
    fn v3_ticket_preserves_ipv4_ipv6_and_relay() {
        let key = SecretKey::generate();
        let relay: RelayUrl = "https://euc1-1.relay.n0.iroh.link./".parse().expect("valid relay");
        let v4_lan: SocketAddr = "192.168.1.42:4433".parse().expect("valid v4");
        let v4_wan: SocketAddr = "203.0.113.9:51234".parse().expect("valid v4 wan");
        let v6_wan: SocketAddr = "[2001:db8::42]:51234".parse().expect("valid v6");
        let addr = EndpointAddr::new(key.public())
            .with_relay_url(relay.clone())
            .with_ip_addr(v4_lan)
            .with_ip_addr(v4_wan)
            .with_ip_addr(v6_wan);

        let ticket = TossTicket::new(addr, [7u8; 16], true);
        let encoded = ticket.encode().expect("encode");
        assert!(encoded.starts_with(TICKET_PREFIX));

        let decoded = TossTicket::decode(&encoded).expect("decode");
        assert_eq!(decoded.version, TICKET_VERSION_V3);
        assert_eq!(decoded.addr.id, key.public());
        assert_eq!(decoded.session_id, [7u8; 16]);
        assert!(decoded.locked);
        assert_eq!(decoded.addr.relay_urls().next(), Some(&relay));
        let ip_addrs: Vec<SocketAddr> = decoded.addr.ip_addrs().copied().collect();
        assert!(ip_addrs.contains(&v4_lan));
        assert!(ip_addrs.contains(&v4_wan));
        assert!(ip_addrs.contains(&v6_wan));
    }
}
