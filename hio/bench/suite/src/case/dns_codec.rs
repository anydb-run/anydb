//! DNS wire codec microbench: the stack-buffer `hio_dns` encoder and parser
//! against `hickory-proto`.
//!
//! The resolver scenes of [`super::dns`] measure a full datagram round trip,
//! which hides the codec behind the kernel. These two scenes isolate the wire
//! work: one builds and encodes an `A` query, the other parses a reply carrying
//! four address records. Both rows receive the same name and the same packet,
//! so the row compares the encoder and parser rather than the transport stack.

use std::hint::black_box;

use hickory_proto::{
  op::{Edns, Message, MessageType, OpCode, Query},
  rr::{Name, RecordType},
};
use hio_buf::LocalBufMut;
use hio_dns::{AddrQType, EDNS_OPT_LEN, MAX_PKT_LEN, decode_reply, encode_query};

use crate::{
  Registry, RowMeta,
  base::{SyncCase, Work},
  lib_meta::META_HIO_DNS_CODEC,
};

/// Name the encode scene writes.
const QNAME: &str = "www.example.com";
/// Transaction id stamped into every packet.
const ID: u16 = 0x1234;
/// Address records of the canned reply.
const ANSWER_LI: [[u8; 4]; 4] = [
  [203, 0, 113, 7],
  [203, 0, 113, 8],
  [203, 0, 113, 9],
  [198, 51, 100, 1],
];
/// TTL of the canned answer records.
const TTL: u32 = 60;
/// UDP payload hio advertises through its EDNS0 record.
const EDNS_UDP_SIZE: u16 = 1232;
/// Reply flag: message is a response, recursion desired and available.
const FLAGS_REPLY: u16 = 0x8180;
/// Answer class: internet.
const CLASS_IN: u16 = 1;
/// Record type: IPv4 address.
const TYPE_A: u16 = 1;
/// First two bits of a compression pointer.
const LABEL_PTR: u8 = 0xC0;
/// Bytes of the fixed DNS header, where the question name starts.
const HEADER_LEN: usize = 12;
// The question name offset must stay inside the 14-bit pointer range.
const _: () = assert!(HEADER_LEN < 0x4000);

/// `hio_dns` stack-buffer query encoder.
struct HioEncode;

impl SyncCase for HioEncode {
  const NAME: &'static str = "hio";

  fn run(&mut self, iter: u64) -> u64 {
    // The buffer is reused across rounds: clearing it inside the loop keeps the
    // encoder appending at offset zero without a fresh allocation per iteration.
    let mut pkt = LocalBufMut::with_cap(MAX_PKT_LEN);
    for i in 0..iter {
      pkt.clear();
      black_box(
        encode_query(
          &mut pkt,
          ID.wrapping_add(i as u16),
          black_box(QNAME),
          AddrQType::A,
        )
        .expect("hio encode"),
      );
    }
    iter
  }
}

/// `hickory-proto` message build and encode.
struct HickoryEncode;

impl SyncCase for HickoryEncode {
  const NAME: &'static str = "hickory";

  fn run(&mut self, iter: u64) -> u64 {
    let name = Name::from_ascii(QNAME).expect("hickory name");
    for i in 0..iter {
      let mut msg = Message::new(ID.wrapping_add(i as u16), MessageType::Query, OpCode::Query);
      msg.metadata.recursion_desired = true;
      let mut edns = Edns::new();
      edns.set_max_payload(EDNS_UDP_SIZE);
      msg.set_edns(edns);
      let query = Query::query(name.clone(), RecordType::A);
      msg.add_query(query);
      black_box(msg.to_vec().expect("hickory encode"));
    }
    iter
  }
}

/// `hio_dns` in-place reply parser.
struct HioDecode {
  /// Canned reply packet shared by every iteration.
  pkt: Vec<u8>,
}

impl SyncCase for HioDecode {
  const NAME: &'static str = "hio";

  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      black_box(decode_reply(black_box(&self.pkt), ID, QNAME, AddrQType::A).expect("hio decode"));
    }
    iter
  }
}

/// `hickory-proto` reply parser.
struct HickoryDecode {
  /// Canned reply packet shared by every iteration.
  pkt: Vec<u8>,
}

impl SyncCase for HickoryDecode {
  const NAME: &'static str = "hickory";

  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      black_box(Message::from_vec(black_box(&self.pkt)).expect("hickory decode"));
    }
    iter
  }
}

/// Builds one A reply with [`ANSWER_LI`] records for [`QNAME`].
fn reply_pkt() -> Vec<u8> {
  // The question section is written by the encoder under test, so the canned
  // reply cannot drift from it; only the reply flags, the answer count and the
  // records are patched in afterwards.
  let mut query = LocalBufMut::with_cap(MAX_PKT_LEN);
  let len = encode_query(&mut query, ID, QNAME, AddrQType::A).expect("canned query");
  // A reply echoes the question only; the query's EDNS0 OPT is not repeated.
  let mut pkt = query.as_slice()[..len - EDNS_OPT_LEN].to_vec();
  pkt[2..4].copy_from_slice(&FLAGS_REPLY.to_be_bytes());
  pkt[6..8].copy_from_slice(&(ANSWER_LI.len() as u16).to_be_bytes());
  pkt[8..12].fill(0);
  // The question name starts right after the header, so every answer points
  // back to it with one 14-bit compression pointer.
  for octet in ANSWER_LI {
    // A compression pointer back to the question name at [`HEADER_LEN`].
    pkt.push(LABEL_PTR | (HEADER_LEN >> 8) as u8);
    pkt.push(HEADER_LEN as u8);
    pkt.extend_from_slice(&TYPE_A.to_be_bytes());
    pkt.extend_from_slice(&CLASS_IN.to_be_bytes());
    pkt.extend_from_slice(&TTL.to_be_bytes());
    pkt.extend_from_slice(&(octet.len() as u16).to_be_bytes());
    pkt.extend_from_slice(&octet);
  }
  pkt
}

/// Registers the codec scenes.
pub(crate) fn reg(reg: &mut Registry) {
  reg.set_meta(META_HIO_DNS_CODEC);
  reg.sync("dns/codec_encode_query", Work::Op, Vec::new(), || HioEncode);
  let pkt = reply_pkt();
  reg.sync("dns/codec_decode_reply_a4", Work::Op, Vec::new(), || {
    HioDecode { pkt: pkt.clone() }
  });
  reg.set_meta(RowMeta::new(
    "hickory-proto 0.26",
    "bench-dns",
    0,
    "none",
    false,
  ));
  reg.sync("dns/codec_encode_query", Work::Op, Vec::new(), || {
    HickoryEncode
  });
  reg.sync("dns/codec_decode_reply_a4", Work::Op, Vec::new(), || {
    HickoryDecode { pkt }
  });
  reg.set_meta(RowMeta::default());
}
