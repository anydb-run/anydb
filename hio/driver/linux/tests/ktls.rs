#![cfg(all(target_os = "linux", feature = "tcp", feature = "ktls"))]
#![cfg(not(miri))]

//! Loopback tests for the kernel TLS offload path.
//!
//! The ABI and refusal tests always run. The transfer test first probes whether
//! the host kernel loaded the `tls` upper layer and skips the record exchanges
//! when it did not, so a container without the module still reports a clean
//! result instead of failing the suite.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
pub mod support;

use std::{
  io,
  mem::{MaybeUninit, align_of, offset_of, size_of},
  net::SocketAddr,
  os::fd::AsRawFd,
  ptr,
  time::Instant,
};

use crypto_base::ct_eq;
use hio_linux::{LinuxBackend, LinuxDriver, LinuxSock};
use hio_linux_sys::ktls::{
  SOL_TLS, TCP_ULP, TLS_1_2_VERSION, TLS_1_3_VERSION, TLS_CIPHER_AES_GCM_128,
  TLS_CIPHER_AES_GCM_256, TLS_CIPHER_CHACHA20_POLY1305, TLS_RX, TLS_TX, Tls12CryptoInfoAesGcm128,
  Tls12CryptoInfoAesGcm256, Tls12CryptoInfoChacha20Poly1305, TlsCryptoInfo, install_ktls_key,
};
use hio_trait::{
  AsKtlsFd, Domain, DriverCfg, IoError, KtlsCipher, KtlsKey, KtlsVersion, NetDriver, SockCfg,
  SockType, TcpDriver,
};
use support::{
  OP_TIMEOUT, block_on,
  fd::{fd_lock, open_fd_cnt},
  new_driver,
};

/// Header byte count of a TLS record.
const TLS_HEADER_LEN: usize = 5;

/// AEAD tag byte count of every supported suite.
const TLS_TAG_LEN: usize = 16;

/// Inner content type of application data.
const TLS_APP_DATA: u8 = 0x17;

/// Constant words of the ChaCha20 state.
const CHACHA_INIT: [u32; 4] = [0x6170_7865, 0x3320_646e, 0x7962_2d32, 0x6b20_6574];

/// Whether `err` reports that the kernel lacks the TLS upper layer.
fn is_ktls_unsupported(err: &IoError) -> bool {
  matches!(
    err.raw_os_error(),
    Some(libc::ENOENT | libc::EOPNOTSUPP | libc::ENOPROTOOPT | libc::EPROTONOSUPPORT)
  )
}

/// Opens one IPv4 stream socket adopted by `driver`.
fn open_client(driver: &LinuxDriver, cfg: SockCfg) -> LinuxSock {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &cfg)
    .expect("socket open failed");
  driver.sock_adopt(unbound).expect("adopt failed")
}

/// Binds and listens on an ephemeral loopback port.
fn listen_v4(driver: &LinuxDriver, cfg: SockCfg) -> (LinuxSock, SocketAddr) {
  let sock = open_client(driver, cfg);
  let addr: SocketAddr = "127.0.0.1:0".parse().expect("bad loopback address");
  driver.tcp_bind(&sock, addr).expect("bind failed");
  driver.tcp_listen(&sock, 128).expect("listen failed");
  let local = driver.tcp_local_addr(&sock).expect("local address failed");
  (sock, local)
}

/// Connects one fresh socket to `addr`.
fn connect_client(driver: &LinuxDriver, addr: SocketAddr, cfg: SockCfg) -> LinuxSock {
  let sock = open_client(driver, cfg);
  block_on(driver, driver.tcp_connect(&sock, addr)).expect("connect failed");
  sock
}

/// Accepts one connection and adopts it on the same loop.
fn accept_one(driver: &LinuxDriver, listener: &LinuxSock) -> LinuxSock {
  let (unbound, _peer) =
    block_on(driver, driver.tcp_accept_unbound(listener)).expect("accept failed");
  driver.sock_adopt(unbound).expect("adopt failed")
}

/// Builds one connected loopback pair owned by `driver`.
fn connected_pair(driver: &LinuxDriver, cfg: SockCfg) -> (LinuxSock, LinuxSock) {
  let (listener, addr) = listen_v4(driver, cfg);
  let client = connect_client(driver, addr, cfg);
  let server = accept_one(driver, &listener);
  (client, server)
}

/// Sends `data` in one call and checks that every byte left.
fn send_all(driver: &LinuxDriver, sock: &LinuxSock, data: &[u8]) {
  let (res, _buf) = block_on(driver, driver.tcp_send(sock, data.to_vec()));
  assert_eq!(res.expect("send failed"), data.len(), "short send");
}

/// Receives until exactly `len` bytes arrive.
fn recv_exact(driver: &LinuxDriver, sock: &LinuxSock, len: usize) -> Vec<u8> {
  let mut got = Vec::with_capacity(len);
  let deadline = Instant::now() + OP_TIMEOUT;
  while got.len() < len {
    assert!(Instant::now() < deadline, "receive did not complete");
    let want = len - got.len();
    let (res, buf) = block_on(driver, driver.tcp_recv(sock, vec![0u8; want]));
    let cnt = res.expect("receive failed");
    assert!(cnt > 0, "receive made no progress");
    got.extend_from_slice(&buf[..cnt]);
  }
  got
}

/// Builds key material for `cipher`, distinct per `seed`, starting at `seq`.
fn make_key(version: KtlsVersion, cipher: KtlsCipher, seed: u8, seq: u64) -> KtlsKey {
  let mut key = [0u8; 32];
  for (idx, slot) in key.iter_mut().enumerate() {
    *slot = seed.wrapping_add(idx as u8);
  }
  let mut iv = [0u8; 12];
  for (idx, slot) in iv.iter_mut().enumerate() {
    *slot = seed.wrapping_mul(3).wrapping_add(idx as u8);
  }
  KtlsKey {
    version,
    cipher,
    key,
    iv,
    salt: [0x5a, 0xc3, 0x21, 0x7e],
    seq,
  }
}

/// Reads a little-endian `u32` at byte offset `at`.
fn read_u32(src: &[u8], at: usize) -> u32 {
  let mut word = [0u8; 4];
  word.copy_from_slice(&src[at..at + 4]);
  u32::from_le_bytes(word)
}

/// ChaCha20 quarter round over four state words.
fn quarter_round(state: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
  state[a] = state[a].wrapping_add(state[b]);
  state[d] = (state[d] ^ state[a]).rotate_left(16);
  state[c] = state[c].wrapping_add(state[d]);
  state[b] = (state[b] ^ state[c]).rotate_left(12);
  state[a] = state[a].wrapping_add(state[b]);
  state[d] = (state[d] ^ state[a]).rotate_left(8);
  state[c] = state[c].wrapping_add(state[d]);
  state[b] = (state[b] ^ state[c]).rotate_left(7);
}

/// ChaCha20 block for `key`, `counter` and `nonce`.
fn chacha20_block(key: &[u8; 32], counter: u32, nonce: &[u8; 12]) -> [u8; 64] {
  let mut state = [0u32; 16];
  state[..4].copy_from_slice(&CHACHA_INIT);
  for (slot, word) in state[4..12].iter_mut().zip(key.as_chunks::<4>().0) {
    *slot = read_u32(word, 0);
  }
  state[12] = counter;
  for (slot, word) in state[13..].iter_mut().zip(nonce.as_chunks::<4>().0) {
    *slot = read_u32(word, 0);
  }
  let mut work = state;
  for _ in 0..10 {
    quarter_round(&mut work, 0, 4, 8, 12);
    quarter_round(&mut work, 1, 5, 9, 13);
    quarter_round(&mut work, 2, 6, 10, 14);
    quarter_round(&mut work, 3, 7, 11, 15);
    quarter_round(&mut work, 0, 5, 10, 15);
    quarter_round(&mut work, 1, 6, 11, 12);
    quarter_round(&mut work, 2, 7, 8, 13);
    quarter_round(&mut work, 3, 4, 9, 14);
  }
  let mut out = [0u8; 64];
  for (chunk, (word, base)) in out
    .as_chunks_mut::<4>()
    .0
    .iter_mut()
    .zip(work.iter().zip(state))
  {
    chunk.copy_from_slice(&word.wrapping_add(base).to_le_bytes());
  }
  out
}

/// XORs `data` with the ChaCha20 stream starting at `counter`.
fn chacha20_xor(key: &[u8; 32], nonce: &[u8; 12], counter: u32, data: &mut [u8]) {
  for (idx, chunk) in data.chunks_mut(64).enumerate() {
    let stream = chacha20_block(key, counter.wrapping_add(idx as u32), nonce);
    for (slot, mask) in chunk.iter_mut().zip(stream) {
      *slot ^= mask;
    }
  }
}

/// 26-bit limb mask of the Poly1305 accumulator.
const POLY_MASK: u32 = 0x03ff_ffff;

/// Poly1305 one-time authenticator over `data` under `key`.
fn poly1305(key: &[u8; 32], data: &[u8]) -> [u8; 16] {
  let r = [
    read_u32(key, 0) & 0x03ff_ffff,
    (read_u32(key, 3) >> 2) & 0x03ff_ff03,
    (read_u32(key, 6) >> 4) & 0x03ff_c0ff,
    (read_u32(key, 9) >> 6) & 0x03f0_3fff,
    (read_u32(key, 12) >> 8) & 0x000f_ffff,
  ];
  let pad = [
    read_u32(key, 16),
    read_u32(key, 20),
    read_u32(key, 24),
    read_u32(key, 28),
  ];
  let mut h = [0u32; 5];
  let mut block = [0u8; 16];
  for chunk in data.chunks(16) {
    block.fill(0);
    block[..chunk.len()].copy_from_slice(chunk);
    let full = chunk.len() == 16;
    if !full {
      block[chunk.len()] = 1;
    }
    let hibit = if full { 1u32 << 24 } else { 0 };
    h[0] = h[0].wrapping_add(read_u32(&block, 0) & POLY_MASK);
    h[1] = h[1].wrapping_add((read_u32(&block, 3) >> 2) & POLY_MASK);
    h[2] = h[2].wrapping_add((read_u32(&block, 6) >> 4) & POLY_MASK);
    h[3] = h[3].wrapping_add((read_u32(&block, 9) >> 6) & POLY_MASK);
    h[4] = h[4].wrapping_add((read_u32(&block, 12) >> 8) | hibit);
    let mut d = [0u64; 5];
    for (idx, slot) in d.iter_mut().enumerate() {
      let mut acc = 0u64;
      for (jdx, limb) in h.iter().enumerate() {
        let (word, scale) = if jdx <= idx {
          (r[idx - jdx], 1u64)
        } else {
          (r[idx + 5 - jdx], 5u64)
        };
        acc += u64::from(*limb) * u64::from(word) * scale;
      }
      *slot = acc;
    }
    let mut carry = 0u64;
    for (slot, sum) in h.iter_mut().zip(d) {
      let total = sum + carry;
      carry = total >> 26;
      *slot = (total & u64::from(POLY_MASK)) as u32;
    }
    let wrap = u64::from(h[0]) + carry * 5;
    h[0] = (wrap & u64::from(POLY_MASK)) as u32;
    h[1] += (wrap >> 26) as u32;
  }
  let mut carry = h[1] >> 26;
  h[1] &= POLY_MASK;
  h[2] += carry;
  carry = h[2] >> 26;
  h[2] &= POLY_MASK;
  h[3] += carry;
  carry = h[3] >> 26;
  h[3] &= POLY_MASK;
  h[4] += carry;
  carry = h[4] >> 26;
  h[4] &= POLY_MASK;
  h[0] += carry * 5;
  carry = h[0] >> 26;
  h[0] &= POLY_MASK;
  h[1] += carry;
  let mut g = [0u32; 5];
  let mut carry = 5u32;
  for (slot, limb) in g.iter_mut().zip(h) {
    let sum = limb + carry;
    *slot = sum & POLY_MASK;
    carry = sum >> 26;
  }
  let g4 = i64::from(h[4]) + i64::from(carry) - (1 << 26);
  let take_g = g4 >= 0;
  let mask = if take_g { u32::MAX } else { 0 };
  let limb = [
    (h[0] & !mask) | (g[0] & mask),
    (h[1] & !mask) | (g[1] & mask),
    (h[2] & !mask) | (g[2] & mask),
    (h[3] & !mask) | (g[3] & mask),
    if take_g { g4 as u32 } else { h[4] },
  ];
  let word = [
    limb[0] | (limb[1] << 26),
    (limb[1] >> 6) | (limb[2] << 20),
    (limb[2] >> 12) | (limb[3] << 14),
    (limb[3] >> 18) | (limb[4] << 8),
  ];
  let mut tag = [0u8; 16];
  let mut carry = 0u64;
  for (slot, (word, pad)) in tag
    .as_chunks_mut::<4>()
    .0
    .iter_mut()
    .zip(word.iter().zip(pad))
  {
    let sum = u64::from(*word) + u64::from(pad) + carry;
    slot.copy_from_slice(&(sum as u32).to_le_bytes());
    carry = sum >> 32;
  }
  tag
}

/// AEAD tag over `ciphertext` with `aad` under the one-time key from `key`.
fn aead_tag(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], ciphertext: &[u8]) -> [u8; 16] {
  let block = chacha20_block(key, 0, nonce);
  let mut otk = [0u8; 32];
  otk.copy_from_slice(&block[..32]);
  let mut mac = Vec::with_capacity(aad.len() + ciphertext.len() + 32);
  mac.extend_from_slice(aad);
  mac.resize(mac.len().next_multiple_of(16), 0);
  mac.extend_from_slice(ciphertext);
  mac.resize(mac.len().next_multiple_of(16), 0);
  mac.extend_from_slice(&(aad.len() as u64).to_le_bytes());
  mac.extend_from_slice(&(ciphertext.len() as u64).to_le_bytes());
  poly1305(&otk, &mac)
}

/// RFC 8439 AEAD_CHACHA20_POLY1305 seal, returning ciphertext then tag.
fn aead_seal(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], plaintext: &[u8]) -> Vec<u8> {
  let mut body = plaintext.to_vec();
  chacha20_xor(key, nonce, 1, &mut body);
  let tag = aead_tag(key, nonce, aad, &body);
  body.extend_from_slice(&tag);
  body
}

/// RFC 8439 AEAD_CHACHA20_POLY1305 open of ciphertext plus tag.
fn aead_open(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], sealed: &[u8]) -> Option<Vec<u8>> {
  let split = sealed.len().checked_sub(TLS_TAG_LEN)?;
  let (body, tag) = sealed.split_at(split);
  if !ct_eq(&aead_tag(key, nonce, aad, body), tag) {
    return None;
  }
  let mut out = body.to_vec();
  chacha20_xor(key, nonce, 1, &mut out);
  Some(out)
}

/// Builds the TLS 1.3 record header that also serves as the AEAD `aad`.
fn tls13_aad(body_len: usize) -> [u8; TLS_HEADER_LEN] {
  [
    TLS_APP_DATA,
    0x03,
    0x03,
    (body_len >> 8) as u8,
    body_len as u8,
  ]
}

/// Per-record nonce: `iv` XOR the big-endian sequence number in its low bytes.
fn tls13_nonce(iv: &[u8; 12], seq: u64) -> [u8; 12] {
  let mut nonce = *iv;
  for (slot, byte) in nonce[4..].iter_mut().zip(seq.to_be_bytes()) {
    *slot ^= byte;
  }
  nonce
}

/// Seals `plaintext` into one TLS 1.3 application-data record.
fn tls13_seal(key: &[u8; 32], iv: &[u8; 12], seq: u64, plaintext: &[u8]) -> Vec<u8> {
  let nonce = tls13_nonce(iv, seq);
  let mut inner = Vec::with_capacity(plaintext.len() + 1);
  inner.extend_from_slice(plaintext);
  inner.push(TLS_APP_DATA);
  let aad = tls13_aad(inner.len() + TLS_TAG_LEN);
  let sealed = aead_seal(key, &nonce, &aad, &inner);
  let mut record = Vec::with_capacity(TLS_HEADER_LEN + sealed.len());
  record.extend_from_slice(&aad);
  record.extend_from_slice(&sealed);
  record
}

/// Opens one TLS 1.3 application-data record, stripping outer padding.
fn tls13_open(key: &[u8; 32], iv: &[u8; 12], seq: u64, record: &[u8]) -> Option<Vec<u8>> {
  let header = record.get(..TLS_HEADER_LEN)?;
  let body = record.get(TLS_HEADER_LEN..)?;
  if header[0] != TLS_APP_DATA || header[1] != 0x03 || header[2] != 0x03 {
    return None;
  }
  let declared = (usize::from(header[3]) << 8) | usize::from(header[4]);
  if declared != body.len() {
    return None;
  }
  let nonce = tls13_nonce(iv, seq);
  let mut inner = aead_open(key, &nonce, header, body)?;
  while inner.last() == Some(&0) {
    inner.pop();
  }
  if inner.pop()? != TLS_APP_DATA {
    return None;
  }
  Some(inner)
}

/// Reads `len` bytes starting at `offset` in a dropped-but-still-allocated
/// object and reports whether every one of them is zero.
///
/// No reference (`&Tls12CryptoInfo*` or `&[u8]`) is ever formed over the slot,
/// so the inspection stays sound after [`ptr::drop_in_place`].
///
/// # Safety
///
/// `base` must point to a live allocation of at least `offset + len` bytes,
/// the bytes in that range must be initialized, and no reference into the
/// allocation may exist for the duration of the call.
unsafe fn is_zero_field(base: *const u8, offset: usize, len: usize) -> bool {
  (0..len).all(|idx| {
    // SAFETY: the caller guarantees `offset + len` initialized bytes start at
    // `base`, so `offset + idx` stays in bounds for every `idx < len`; `read`
    // copies one `u8` without creating a reference.
    unsafe { base.add(offset + idx).read() == 0 }
  })
}

/// Drops one crypto-info value in place, then asserts every secret field was
/// zeroed.
macro_rules! assert_secret_wipe {
  ($ty:ident, $value:expr, $iv_len:expr, $key_len:expr, $salt_len:expr) => {{
    let mut slot = MaybeUninit::new($value);
    let base = slot.as_mut_ptr();
    // SAFETY: `slot` holds one initialized value and its destructor runs
    // exactly once here; `MaybeUninit` suppresses any second drop.
    unsafe { ptr::drop_in_place(base) };
    let base = base.cast::<u8>();
    // SAFETY: `base` still addresses the whole value, whose destructor left the
    // secret ranges initialized to zero, and every `offset_of!` read stays
    // inside the object.
    unsafe {
      assert!(
        is_zero_field(base, offset_of!($ty, iv), $iv_len),
        "iv survived drop"
      );
      assert!(
        is_zero_field(base, offset_of!($ty, key), $key_len),
        "key survived drop"
      );
      assert!(
        is_zero_field(base, offset_of!($ty, salt), $salt_len),
        "salt survived drop"
      );
      assert!(
        is_zero_field(base, offset_of!($ty, rec_seq), 8),
        "rec_seq survived drop"
      );
    }
  }};
}

#[test]
fn ktls_abi_and_secret_guard() {
  // The socket-option names come straight from `libc`; the remaining codes are
  // mirrored here because `libc` does not export them. Every check folds at
  // compile time, so a layout drift breaks the build instead of one test run.
  const _: () = {
    assert!(SOL_TLS == libc::SOL_TLS);
    assert!(TCP_ULP == libc::TCP_ULP);
    assert!(TLS_TX == 1);
    assert!(TLS_RX == 2);
    assert!(TLS_1_2_VERSION == 0x0303);
    assert!(TLS_1_3_VERSION == 0x0304);
    assert!(TLS_CIPHER_AES_GCM_128 == 51);
    assert!(TLS_CIPHER_AES_GCM_256 == 52);
    assert!(TLS_CIPHER_CHACHA20_POLY1305 == 54);

    assert!(size_of::<TlsCryptoInfo>() == 4);
    assert!(align_of::<TlsCryptoInfo>() == 2);
    assert!(offset_of!(TlsCryptoInfo, cipher_type) == 2);

    assert!(size_of::<Tls12CryptoInfoAesGcm128>() == 40);
    assert!(align_of::<Tls12CryptoInfoAesGcm128>() == 2);
    assert!(offset_of!(Tls12CryptoInfoAesGcm128, info) == 0);
    assert!(offset_of!(Tls12CryptoInfoAesGcm128, iv) == 4);
    assert!(offset_of!(Tls12CryptoInfoAesGcm128, key) == 12);
    assert!(offset_of!(Tls12CryptoInfoAesGcm128, salt) == 28);
    assert!(offset_of!(Tls12CryptoInfoAesGcm128, rec_seq) == 32);

    assert!(size_of::<Tls12CryptoInfoAesGcm256>() == 56);
    assert!(align_of::<Tls12CryptoInfoAesGcm256>() == 2);
    assert!(offset_of!(Tls12CryptoInfoAesGcm256, info) == 0);
    assert!(offset_of!(Tls12CryptoInfoAesGcm256, iv) == 4);
    assert!(offset_of!(Tls12CryptoInfoAesGcm256, key) == 12);
    assert!(offset_of!(Tls12CryptoInfoAesGcm256, salt) == 44);
    assert!(offset_of!(Tls12CryptoInfoAesGcm256, rec_seq) == 48);

    assert!(size_of::<Tls12CryptoInfoChacha20Poly1305>() == 56);
    assert!(align_of::<Tls12CryptoInfoChacha20Poly1305>() == 2);
    assert!(offset_of!(Tls12CryptoInfoChacha20Poly1305, info) == 0);
    assert!(offset_of!(Tls12CryptoInfoChacha20Poly1305, iv) == 4);
    assert!(offset_of!(Tls12CryptoInfoChacha20Poly1305, key) == 16);
    assert!(offset_of!(Tls12CryptoInfoChacha20Poly1305, salt) == 48);
    assert!(offset_of!(Tls12CryptoInfoChacha20Poly1305, rec_seq) == 48);
  };

  // Every secret byte is distinct from the header bytes, so a leak is visible.
  const IV_BYTE: u8 = 0x11;
  const KEY_BYTE: u8 = 0x22;
  const SALT_BYTE: u8 = 0x55;
  const SEQ_BYTE: u8 = 0x66;
  // Decimal renderings of those markers, which no Debug output may contain.
  const MARKER_TEXT: [&str; 4] = ["17", "34", "85", "102"];
  let info = TlsCryptoInfo {
    version: TLS_1_3_VERSION,
    cipher_type: TLS_CIPHER_AES_GCM_128,
  };
  let aes128 = Tls12CryptoInfoAesGcm128 {
    info,
    iv: [IV_BYTE; 8],
    key: [KEY_BYTE; 16],
    salt: [SALT_BYTE; 4],
    rec_seq: [SEQ_BYTE; 8],
  };
  let aes256 = Tls12CryptoInfoAesGcm256 {
    info,
    iv: [IV_BYTE; 8],
    key: [KEY_BYTE; 32],
    salt: [SALT_BYTE; 4],
    rec_seq: [SEQ_BYTE; 8],
  };
  let chacha = Tls12CryptoInfoChacha20Poly1305 {
    info,
    iv: [IV_BYTE; 12],
    key: [KEY_BYTE; 32],
    salt: [],
    rec_seq: [SEQ_BYTE; 8],
  };
  for text in [
    format!("{aes128:?}"),
    format!("{aes256:?}"),
    format!("{chacha:?}"),
  ] {
    assert!(
      text.contains("[redacted]"),
      "Debug view lacks the redaction marker: {text}"
    );
    for marker in MARKER_TEXT {
      assert!(
        !text.contains(marker),
        "Debug view exposed a secret byte ({marker}): {text}"
      );
    }
  }

  assert_secret_wipe!(Tls12CryptoInfoAesGcm128, aes128, 8, 16, 4);
  assert_secret_wipe!(Tls12CryptoInfoAesGcm256, aes256, 8, 32, 4);
  assert_secret_wipe!(Tls12CryptoInfoChacha20Poly1305, chacha, 12, 32, 0);
}

#[test]
fn ktls_reject_invalid_input_and_detach() {
  let _lock = fd_lock();
  let before = open_fd_cnt();
  let driver = new_driver(DriverCfg::new());

  // A negative descriptor never reaches a syscall.
  let probe_tx = make_key(KtlsVersion::Tls13, KtlsCipher::Aes128Gcm, 1, 0);
  let probe_rx = make_key(KtlsVersion::Tls13, KtlsCipher::Aes128Gcm, 2, 0);
  assert_eq!(
    install_ktls_key(-1, &probe_tx, &probe_rx)
      .expect_err("negative descriptor was accepted")
      .kind(),
    io::ErrorKind::InvalidInput
  );

  // A plain stream carries plaintext both ways until a real key is installed.
  let (client, server) = connected_pair(&driver, SockCfg::new());
  send_all(&driver, &client, b"still-plain");
  assert_eq!(&recv_exact(&driver, &server, 11)[..], b"still-plain");
  send_all(&driver, &server, b"plain-back");
  assert_eq!(&recv_exact(&driver, &client, 10)[..], b"plain-back");

  // A datagram socket exposes no offload descriptor, and both the handle and
  // the raw installer refuse it instead of writing keys on a non-TCP socket.
  let udp = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("udp open failed");
  let udp = driver.sock_adopt(udp).expect("udp adopt failed");
  assert_eq!(
    udp.ktls_raw_fd(),
    None,
    "datagram socket exposed an offload fd"
  );
  assert_eq!(
    udp
      .install_ktls(&probe_tx, &probe_rx)
      .expect_err("datagram offload was accepted")
      .kind(),
    io::ErrorKind::Unsupported
  );
  assert!(
    install_ktls_key(udp.raw_fd(), &probe_tx, &probe_rx)
      .expect_err("raw datagram offload was accepted")
      .raw_os_error()
      .is_some(),
    "raw datagram install did not report a kernel error"
  );
  block_on(&driver, driver.sock_close(udp)).expect("udp close failed");

  // A stream socket that never connected cannot carry records, so the kernel
  // rejects the upper-layer attach with its own error.
  let unconnected = open_client(&driver, SockCfg::new());
  assert!(
    unconnected
      .install_ktls(&probe_tx, &probe_rx)
      .expect_err("unconnected offload was accepted")
      .raw_os_error()
      .is_some(),
    "unconnected install did not report a kernel error"
  );
  block_on(&driver, driver.sock_close(unconnected)).expect("unconnected close failed");

  // A detached handle hands the descriptor out exactly once, reports no
  // descriptor afterwards, and its kernel number is really closed.
  let mut closed = open_client(&driver, SockCfg::new());
  if driver.backend() == LinuxBackend::Epoll {
    // A readiness handle retains ownership of its registered descriptor.
    assert!(closed.detach_fd().is_none());
    assert_eq!(closed.ktls_raw_fd(), Some(closed.raw_fd()));
    block_on(&driver, driver.sock_close(closed)).expect("close failed");
  } else {
    let owned = closed.detach_fd().expect("detach returned no descriptor");
    let raw = owned.as_raw_fd();
    assert!(
      closed.detach_fd().is_none(),
      "detach handed out two descriptors"
    );
    assert_eq!(
      closed.ktls_raw_fd(),
      None,
      "detached handle kept a descriptor"
    );
    assert_eq!(
      closed
        .install_ktls(&probe_tx, &probe_rx)
        .expect_err("detached handle was accepted")
        .kind(),
      io::ErrorKind::InvalidInput
    );
    drop(owned);
    // SAFETY: `raw` named a descriptor this process owned until the `drop` above;
    // `fcntl` only inspects its flags and cannot fault on a stale number.
    let fd_flag = unsafe { libc::fcntl(raw, libc::F_GETFD) };
    assert_eq!(
      fd_flag, -1,
      "dropping the detached descriptor did not close it"
    );
    assert_eq!(
      IoError::from(io::Error::last_os_error()).raw_os_error(),
      Some(libc::EBADF),
      "closing the detached descriptor reported another error"
    );
    assert_eq!(
      block_on(&driver, driver.sock_close(closed))
        .expect_err("closing an emptied handle succeeded")
        .kind(),
      io::ErrorKind::Other,
      "a closed handle reports the unified closed-handle error"
    );
  }

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
  drop(driver);
  assert_eq!(
    open_fd_cnt(),
    before,
    "invalid-input test leaked a descriptor"
  );
}

#[cfg(feature = "uring")]
#[test]
fn ktls_fixed_fd_pool() {
  let _lock = fd_lock();
  let before = open_fd_cnt();
  let Some(driver) = support::try_uring(DriverCfg::new().with_fixed_fd_cap(8)) else {
    return;
  };
  let (client, server) = connected_pair(&driver, SockCfg::new());
  assert!(
    client.fixed_idx().is_some(),
    "client missed the fixed table"
  );
  assert!(
    server.fixed_idx().is_some(),
    "server missed the fixed table"
  );

  send_all(&driver, &client, b"fixed-plain");
  assert_eq!(&recv_exact(&driver, &server, 11)[..], b"fixed-plain");

  // When the host supports kTLS, the fixed-descriptor ring ops must carry
  // records exactly like the raw-descriptor path.
  let c2s = make_key(KtlsVersion::Tls13, KtlsCipher::Chacha20Poly1305, 0x11, 0);
  let s2c = make_key(KtlsVersion::Tls13, KtlsCipher::Chacha20Poly1305, 0x44, 0);
  match client
    .install_ktls(&c2s, &s2c)
    .and_then(|()| server.install_ktls(&s2c, &c2s))
  {
    Ok(()) => {
      send_all(&driver, &client, b"fixed-sealed");
      assert_eq!(&recv_exact(&driver, &server, 12)[..], b"fixed-sealed");
      send_all(&driver, &server, b"fixed-sealed-back");
      assert_eq!(&recv_exact(&driver, &client, 17)[..], b"fixed-sealed-back");
    }
    Err(err) if is_ktls_unsupported(&err) => {
      eprintln!("ktls_suite_skip: fixed-fd errno={:?}", err.raw_os_error());
    }
    Err(err) => panic!("fixed-fd ktls install failed unexpectedly: {err}"),
  }

  // Detaching a fixed-descriptor socket clears its slot and its offload view.
  let mut server = server;
  let owned = server.detach_fd().expect("detach returned no descriptor");
  let raw = owned.as_raw_fd();
  assert_eq!(server.fixed_idx(), None, "detach kept the fixed slot");
  assert_eq!(
    server.ktls_raw_fd(),
    None,
    "detached handle kept an offload fd"
  );
  drop(owned);
  // SAFETY: `raw` named a descriptor this process owned until the `drop` above;
  // `fcntl` only inspects its flags and cannot fault on a stale number.
  let fd_flag = unsafe { libc::fcntl(raw, libc::F_GETFD) };
  assert_eq!(
    fd_flag, -1,
    "dropping the detached descriptor did not close it"
  );
  assert_eq!(
    IoError::from(io::Error::last_os_error()).raw_os_error(),
    Some(libc::EBADF)
  );

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  drop(server);
  drop(driver);
  assert_eq!(open_fd_cnt(), before, "fixed-fd test leaked a descriptor");
}

#[path = "ktls/interop.rs"]
mod interop;
