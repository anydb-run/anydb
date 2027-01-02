//! Fixed-width dual-stack IPv6 endpoint contract and lowered topology snapshot envelope types (`FD2_16`).

use core::net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use anydb_spi_type::{MAX_NODE_ENDPOINTS, NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};
use anyframe::{
  ChecksumAlg, CompAlg, EncAlg, FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_frame, encode_frame,
};
use icode::{Decode, Encode};

use crate::{
  error::{TopoErr, TopoResult},
  shard_fmt::validate_shard_format,
  snapshot::WireTopoSnapshot,
};

/// Canonicalizes an IPv6 socket address, collapsing IPv4-mapped `::ffff:a.b.c.d` into IPv4
/// and rejecting non-zero `flowinfo`/`scope_id` on IPv4-mapped addresses.
#[inline]
pub(crate) fn canonicalize_v6_addr(
  v6: Ipv6Addr,
  port: u16,
  flowinfo: u32,
  scope_id: u32,
) -> TopoResult<SocketAddr> {
  match v6.to_ipv4_mapped() {
    Some(v4) => {
      if flowinfo != 0 || scope_id != 0 {
        return Err(TopoErr::Codec(
          "non-zero flowinfo or scope_id on IPv4-mapped endpoint",
        ));
      }
      Ok(SocketAddr::V4(SocketAddrV4::new(v4, port)))
    }
    None => Ok(SocketAddr::V6(SocketAddrV6::new(
      v6, port, flowinfo, scope_id,
    ))),
  }
}

/// Normalizes a [`SocketAddr`] by collapsing IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`)
/// into canonical IPv4 socket addresses.
#[inline]
pub fn normalize_socket_addr(addr: SocketAddr) -> SocketAddr {
  match addr {
    SocketAddr::V4(v4) => SocketAddr::V4(v4),
    SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
      Some(v4) => SocketAddr::V4(SocketAddrV4::new(v4, v6.port())),
      None => SocketAddr::V6(v6),
    },
  }
}

/// Fixed little-endian byte width of one [`DualStackEndpoint`] wire record.
pub const DUAL_STACK_ENDPOINT_LEN: usize = 32;

/// Canonical 32-byte dual-stack IPv6 endpoint wire record (`FD2_16`).
///
/// IPv4 addresses are stored canonically as IPv4-mapped IPv6 (`::ffff:a.b.c.d`)
/// with zero `flowinfo` and `scope_id`, eliminating variable-enum branch overhead
/// and IPv4/IPv6 aliasing across wire upgrades.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Encode, Decode)]
pub struct DualStackEndpoint {
  /// Sixteen-byte IPv6 address (`::ffff:a.b.c.d` for IPv4).
  pub addr_v6: [u8; 16],
  /// TCP/UDP listening port.
  pub port: u16,
  /// IPv6 flow label (must be `0` for IPv4-mapped addresses).
  pub flowinfo: u32,
  /// IPv6 scope identifier (must be `0` for IPv4-mapped addresses).
  pub scope_id: u32,
  /// Reachability class tag (`0 = Private`, `1 = Public`).
  pub net_class: u8,
  /// Traffic plane bitmask (`PlaneMask`).
  pub plane: u8,
  /// Physical NIC fault-domain group id.
  pub nic_group: u8,
  /// Positive relative routing weight.
  pub weight: u16,
  /// Reserved feature flags; must be `0`.
  pub flags: u8,
}

impl DualStackEndpoint {
  /// Converts a validated [`NodeEndpoint`] into its canonical [`DualStackEndpoint`] form.
  #[inline]
  pub fn from_node_endpoint(ep: &NodeEndpoint) -> Self {
    match ep.addr {
      SocketAddr::V4(v4) => Self {
        addr_v6: v4.ip().to_ipv6_mapped().octets(),
        port: v4.port(),
        flowinfo: 0,
        scope_id: 0,
        net_class: ep.net_class.raw(),
        plane: ep.plane.raw(),
        nic_group: ep.nic_group,
        weight: ep.weight,
        flags: 0,
      },
      SocketAddr::V6(v6) => {
        let (addr_v6, flowinfo, scope_id) = match v6.ip().to_ipv4_mapped() {
          Some(v4) => (v4.to_ipv6_mapped().octets(), 0, 0),
          None => (v6.ip().octets(), v6.flowinfo(), v6.scope_id()),
        };
        Self {
          addr_v6,
          port: v6.port(),
          flowinfo,
          scope_id,
          net_class: ep.net_class.raw(),
          plane: ep.plane.raw(),
          nic_group: ep.nic_group,
          weight: ep.weight,
          flags: 0,
        }
      }
    }
  }

  /// Validates and restores the canonical [`SocketAddr`] (`::ffff:a.b.c.d` -> IPv4).
  #[inline]
  pub fn to_socket_addr(&self) -> TopoResult<SocketAddr> {
    if self.flags != 0 {
      return Err(TopoErr::Codec("unknown dual-stack endpoint flags"));
    }
    canonicalize_v6_addr(
      Ipv6Addr::from(self.addr_v6),
      self.port,
      self.flowinfo,
      self.scope_id,
    )
  }

  /// Validates and restores a [`NodeEndpoint`], canonicalizing `::ffff:a.b.c.d` back to IPv4.
  pub fn to_node_endpoint(&self) -> TopoResult<NodeEndpoint> {
    let addr = self.to_socket_addr()?;
    let net_class =
      NetClass::from_raw(self.net_class).map_err(|_| TopoErr::Codec("invalid net_class"))?;
    let plane =
      PlaneMask::try_from_raw(self.plane).map_err(|_| TopoErr::Codec("invalid plane mask"))?;
    NodeEndpoint::new(addr, net_class, plane, self.nic_group, self.weight)
      .map_err(|_| TopoErr::Codec("invalid endpoint"))
  }

  /// Formats this endpoint in canonical dual-stack IPv6 `[host]:port` notation.
  pub fn format_dual_stack(&self) -> String {
    let v6 = SocketAddrV6::new(
      Ipv6Addr::from(self.addr_v6),
      self.port,
      self.flowinfo,
      self.scope_id,
    );
    v6.to_string()
  }

  /// Parses an `ipv4:port` or `[ipv6]:port` endpoint string and normalizes IPv4-mapped IPv6
  /// addresses (`[::ffff:a.b.c.d]:port`) into canonical IPv4 socket addresses.
  pub fn parse_dual_stack_addr(raw: &str) -> TopoResult<SocketAddr> {
    let addr: SocketAddr = raw
      .parse()
      .map_err(|_| TopoErr::InvalidEndpoint("invalid socket address syntax"))?;
    match addr {
      SocketAddr::V4(v4) => Ok(SocketAddr::V4(v4)),
      SocketAddr::V6(v6) => canonicalize_v6_addr(*v6.ip(), v6.port(), v6.flowinfo(), v6.scope_id()),
    }
  }

  /// Returns `true` when this endpoint represents an IPv6 address (not IPv4-mapped).
  #[inline]
  pub fn is_native_v6(&self) -> bool {
    Ipv6Addr::from(self.addr_v6).to_ipv4_mapped().is_none()
  }

  /// Canonical [`IpAddr`] represented by this endpoint.
  #[inline]
  pub fn ip(&self) -> IpAddr {
    let v6 = Ipv6Addr::from(self.addr_v6);
    match v6.to_ipv4_mapped() {
      Some(v4) => IpAddr::V4(v4),
      None => IpAddr::V6(v6),
    }
  }

  /// Encodes into a fixed 32-byte little-endian buffer.
  #[inline]
  pub fn encode_into(&self, dst: &mut [u8; DUAL_STACK_ENDPOINT_LEN]) {
    dst[0..16].copy_from_slice(&self.addr_v6);
    dst[16..18].copy_from_slice(&self.port.to_le_bytes());
    dst[18..22].copy_from_slice(&self.flowinfo.to_le_bytes());
    dst[22..26].copy_from_slice(&self.scope_id.to_le_bytes());
    dst[26] = self.net_class;
    dst[27] = self.plane;
    dst[28] = self.nic_group;
    dst[29..31].copy_from_slice(&self.weight.to_le_bytes());
    dst[31] = self.flags;
  }

  /// Decodes from an exact 32-byte little-endian buffer without validating semantic fields.
  #[inline]
  pub fn decode_raw(raw: &[u8]) -> TopoResult<Self> {
    if raw.len() != DUAL_STACK_ENDPOINT_LEN {
      return Err(TopoErr::Codec("invalid DualStackEndpoint byte length"));
    }
    let mut addr_v6 = [0_u8; 16];
    addr_v6.copy_from_slice(&raw[0..16]);
    Ok(Self {
      addr_v6,
      port: u16::from_le_bytes([raw[16], raw[17]]),
      flowinfo: u32::from_le_bytes([raw[18], raw[19], raw[20], raw[21]]),
      scope_id: u32::from_le_bytes([raw[22], raw[23], raw[24], raw[25]]),
      net_class: raw[26],
      plane: raw[27],
      nic_group: raw[28],
      weight: u16::from_le_bytes([raw[29], raw[30]]),
      flags: raw[31],
    })
  }
}

/// Converts a [`NodeEndpointSet`] into canonical [`DualStackEndpoint`] entries.
pub fn to_dual_stack_endpoint_li(set: &NodeEndpointSet) -> Vec<DualStackEndpoint> {
  set
    .as_slice()
    .iter()
    .map(DualStackEndpoint::from_node_endpoint)
    .collect()
}

/// Validates and restores a [`NodeEndpointSet`] from canonical [`DualStackEndpoint`] entries.
pub fn from_dual_stack_endpoint_li(raw_li: Vec<DualStackEndpoint>) -> TopoResult<NodeEndpointSet> {
  if raw_li.is_empty() || raw_li.len() > MAX_NODE_ENDPOINTS {
    return Err(TopoErr::Codec("invalid DualStackEndpointSet count"));
  }
  let mut ep_li = Vec::with_capacity(raw_li.len());
  for item in raw_li {
    ep_li.push(item.to_node_endpoint()?);
  }
  NodeEndpointSet::new(ep_li).map_err(|_| TopoErr::Codec("invalid endpoint set"))
}

/// Encodes a [`NodeEndpointSet`] into fixed-width dual-stack v2 binary form (`u8(len) || N * 32 B`).
pub fn encode_endpoint_set_v2(set: &NodeEndpointSet) -> Vec<u8> {
  let slice = set.as_slice();
  let count = slice.len().min(MAX_NODE_ENDPOINTS);
  let Ok(count_u8) = u8::try_from(count) else {
    return Vec::new();
  };
  let mut out = Vec::with_capacity(1 + count * DUAL_STACK_ENDPOINT_LEN);
  out.push(count_u8);
  let mut item = [0_u8; DUAL_STACK_ENDPOINT_LEN];
  for ep in &slice[..count] {
    DualStackEndpoint::from_node_endpoint(ep).encode_into(&mut item);
    out.extend_from_slice(&item);
  }
  out
}

/// Strictly decodes a [`NodeEndpointSet`] from fixed-width dual-stack v2 binary form.
pub fn decode_endpoint_set_v2(raw: &[u8]) -> TopoResult<NodeEndpointSet> {
  let (&count_u8, rest) = raw
    .split_first()
    .ok_or(TopoErr::Codec("empty DualStackEndpointSet buffer"))?;
  let count = usize::from(count_u8);
  if count == 0 || count > MAX_NODE_ENDPOINTS {
    return Err(TopoErr::Codec("invalid DualStackEndpointSet count"));
  }
  if rest.len() != count * DUAL_STACK_ENDPOINT_LEN {
    return Err(TopoErr::Codec("invalid DualStackEndpointSet length"));
  }
  let mut ep_li = Vec::with_capacity(count);
  for chunk in rest.as_chunks::<DUAL_STACK_ENDPOINT_LEN>().0 {
    let ep = DualStackEndpoint::decode_raw(chunk)?.to_node_endpoint()?;
    ep_li.push(ep);
  }
  NodeEndpointSet::new(ep_li).map_err(|_| TopoErr::Codec("invalid endpoint set"))
}

/// Persisted node incarnation high-water mark lowered from `app/srv` (`FD2_16`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub struct TopoIncarnationHwm {
  /// Target node id.
  pub node_id: u64,
  /// Highest allocated incarnation for `node_id`.
  pub hwm: u64,
}

/// Phase of a coordinated cross-node cluster drain batch (`FD2_16`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
pub enum TopoDrainPhase {
  /// No active drain batch.
  #[default]
  None,
  /// Batch is awaiting final usage persistence from one or more members.
  Pending,
  /// All expected `(node_id, incarnation)` members persisted final usage.
  Released,
  /// Drain batch failed.
  Failed,
}

/// Per-member status inside [`TopoDrainSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub struct TopoDrainMember {
  /// Target cluster node id.
  pub node_id: u64,
  /// Expected monotonic member incarnation.
  pub incarnation: u64,
  /// Whether this member has reported completion or failure.
  pub acked: bool,
  /// Whether final usage persistence succeeded when `acked == true`.
  pub flushed_ok: bool,
  /// Member-level error message when `acked && !flushed_ok`.
  pub err: String,
}

/// Persisted coordinated cluster drain state lowered from `app/srv` (`FD2_16`).
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub struct TopoDrainSnapshot {
  /// Active or terminal batch id.
  pub batch_id: u64,
  /// Absolute deadline timestamp in milliseconds.
  pub deadline_ms: u64,
  /// Batch phase.
  pub phase: TopoDrainPhase,
  /// Failure reason if `phase == Failed`.
  pub fail_reason: String,
  /// Ordered member statuses.
  pub member_li: Vec<TopoDrainMember>,
}

/// `AnyFrame v1` magic bytes identifying [`TopoWitnessBlob`] frames.
pub const TOPO_WITNESS_BLOB_MAGIC: [u8; 4] = *b"TOPO";
/// Current `AnyFrame v1` format version for [`TopoWitnessBlob`].
pub const TOPO_WITNESS_BLOB_VER: u16 = 1;
const MAX_TOPO_WITNESS_BLOB_BYTES: usize = 64 * 1024 * 1024;

/// Unified topology witness snapshot payload carrying `route_alg_ver` and optional drain state (`FD2_08` + `FD2_16`).
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub struct TopoWitnessBlob {
  /// Current virtual shard count.
  pub shard_count: u32,
  /// Bound cluster routing algorithm version (`ROUTE_ALG_MEMENTO_V1` / `ROUTE_ALG_ADSF_V2`).
  pub route_alg_ver: u16,
  /// Typed topology snapshot.
  pub snap: WireTopoSnapshot,
  /// Persisted per-node incarnation high-water marks.
  pub hwm_li: Vec<TopoIncarnationHwm>,
  /// Persisted retired `(shard, owner, epoch)` lease bounds across compaction.
  pub retired_li: Vec<(u64, u64, u64)>,
  /// Optional active or terminal coordinated drain batch snapshot.
  pub drain: Option<TopoDrainSnapshot>,
}

impl TopoWitnessBlob {
  /// Validates single-source shard format bounds carried by this witness blob.
  #[inline]
  pub fn validate(&self) -> TopoResult<()> {
    validate_shard_format(self.shard_count, self.route_alg_ver)
  }

  /// Encodes this witness snapshot payload inside an `AnyFrame v1` envelope (`TOPO`, v1).
  pub fn encode_frame(&self) -> TopoResult<Vec<u8>> {
    self.validate()?;
    let body = icode::encode(self);
    let spec = FrameSpec {
      magic: TOPO_WITNESS_BLOB_MAGIC,
      format_ver: TOPO_WITNESS_BLOB_VER,
      checksum_alg: ChecksumAlg::Crc32c,
      comp_alg: CompAlg::Raw,
      enc_alg: EncAlg::None,
      ext_hdr_words: 0,
      compat_flags: 0,
      incompat_flags: INCOMPAT_CANONICAL_STRICT,
    };
    encode_frame(spec, &body).map_err(|_| TopoErr::Codec("failed to encode TopoWitnessBlob frame"))
  }

  /// Decodes and verifies an `AnyFrame v1`-wrapped [`TopoWitnessBlob`] strictly via `decode_exact`.
  pub fn decode_frame(raw: &[u8]) -> TopoResult<Self> {
    let frame = decode_frame(
      raw,
      Some(TOPO_WITNESS_BLOB_MAGIC),
      INCOMPAT_CANONICAL_STRICT,
      MAX_TOPO_WITNESS_BLOB_BYTES,
    )
    .map_err(|_| TopoErr::Codec("invalid TopoWitnessBlob AnyFrame header or checksum"))?;
    if frame.hdr.format_ver != TOPO_WITNESS_BLOB_VER {
      return Err(TopoErr::Codec("unsupported TopoWitnessBlob format version"));
    }
    let blob: Self = icode::decode_exact(frame.payload)
      .map_err(|_| TopoErr::Codec("corrupt TopoWitnessBlob body"))?;
    blob.validate()?;
    Ok(blob)
  }
}
