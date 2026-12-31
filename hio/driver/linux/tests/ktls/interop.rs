//! RFC 8439 vector and kernel/userspace loopback interop tests.

use super::*;

#[test]
fn chacha20_poly1305_rfc8439_vector() {
  // RFC 8439 section 2.8.2.
  const CIPHERTEXT: [u8; 114] = [
    0xd3, 0x1a, 0x8d, 0x34, 0x64, 0x8e, 0x60, 0xdb, 0x7b, 0x86, 0xaf, 0xbc, 0x53, 0xef, 0x7e, 0xc2,
    0xa4, 0xad, 0xed, 0x51, 0x29, 0x6e, 0x08, 0xfe, 0xa9, 0xe2, 0xb5, 0xa7, 0x36, 0xee, 0x62, 0xd6,
    0x3d, 0xbe, 0xa4, 0x5e, 0x8c, 0xa9, 0x67, 0x12, 0x82, 0xfa, 0xfb, 0x69, 0xda, 0x92, 0x72, 0x8b,
    0x1a, 0x71, 0xde, 0x0a, 0x9e, 0x06, 0x0b, 0x29, 0x05, 0xd6, 0xa5, 0xb6, 0x7e, 0xcd, 0x3b, 0x36,
    0x92, 0xdd, 0xbd, 0x7f, 0x2d, 0x77, 0x8b, 0x8c, 0x98, 0x03, 0xae, 0xe3, 0x28, 0x09, 0x1b, 0x58,
    0xfa, 0xb3, 0x24, 0xe4, 0xfa, 0xd6, 0x75, 0x94, 0x55, 0x85, 0x80, 0x8b, 0x48, 0x31, 0xd7, 0xbc,
    0x3f, 0xf4, 0xde, 0xf0, 0x8e, 0x4b, 0x7a, 0x9d, 0xe5, 0x76, 0xd2, 0x65, 0x86, 0xce, 0xc6, 0x4b,
    0x61, 0x16,
  ];
  const TAG: [u8; 16] = [
    0x1a, 0xe1, 0x0b, 0x59, 0x4f, 0x09, 0xe2, 0x6a, 0x7e, 0x90, 0x2e, 0xcb, 0xd0, 0x60, 0x06, 0x91,
  ];
  let plaintext = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";
  let mut key = [0u8; 32];
  for (idx, slot) in key.iter_mut().enumerate() {
    *slot = 0x80 + idx as u8;
  }
  let nonce = [
    0x07, 0x00, 0x00, 0x00, 0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47,
  ];
  let aad = [
    0x50, 0x51, 0x52, 0x53, 0xc0, 0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7,
  ];

  let sealed = aead_seal(&key, &nonce, &aad, plaintext);
  let (body, tag) = sealed.split_at(plaintext.len());
  assert_eq!(body, &CIPHERTEXT[..], "ciphertext differs from RFC 8439");
  assert_eq!(tag, &TAG[..], "tag differs from RFC 8439");
  assert_eq!(
    aead_open(&key, &nonce, &aad, &sealed).as_deref(),
    Some(&plaintext[..]),
    "round trip changed the plaintext"
  );

  // One flipped tag byte must be rejected.
  let mut broken = sealed;
  broken[plaintext.len() + TAG.len() - 1] ^= 0x01;
  assert!(aead_open(&key, &nonce, &aad, &broken).is_none());
}

#[test]
fn ktls_loopback_kernel_and_userspace_interop() {
  let _lock = fd_lock();
  let before = open_fd_cnt();
  let driver = new_driver(DriverCfg::new());

  // Probe one throwaway pair, so a kernel without the upper layer reports the
  // reason and skips the record exchanges.
  {
    let (client, server) = connected_pair(&driver, SockCfg::new());
    let probe_tx = make_key(KtlsVersion::Tls13, KtlsCipher::Aes128Gcm, 0x10, 0);
    let probe_rx = make_key(KtlsVersion::Tls13, KtlsCipher::Aes128Gcm, 0x20, 0);
    match client.install_ktls(&probe_tx, &probe_rx) {
      Ok(()) => eprintln!("ktls_probe: supported=true"),
      Err(err) => {
        if is_ktls_unsupported(&err) {
          eprintln!("ktls_probe: supported=false errno={:?}", err.raw_os_error());
          block_on(&driver, driver.sock_close(client)).expect("client close failed");
          block_on(&driver, driver.sock_close(server)).expect("server close failed");
          drop(driver);
          assert_eq!(open_fd_cnt(), before, "probe leaked a descriptor");
          return;
        }
        panic!("ktls probe failed unexpectedly: {err}");
      }
    }
    block_on(&driver, driver.sock_close(client)).expect("client close failed");
    block_on(&driver, driver.sock_close(server)).expect("server close failed");
  }

  // (a) Kernel to kernel: every supported suite crosses a loopback pair in both
  // directions, starting from a non-zero record sequence. A suite the kernel
  // rejects is skipped on its own, so one missing cipher does not hide the
  // others.
  let combo_li = [
    (KtlsVersion::Tls13, KtlsCipher::Aes128Gcm),
    (KtlsVersion::Tls13, KtlsCipher::Aes256Gcm),
    (KtlsVersion::Tls13, KtlsCipher::Chacha20Poly1305),
    (KtlsVersion::Tls12, KtlsCipher::Aes128Gcm),
    (KtlsVersion::Tls12, KtlsCipher::Aes256Gcm),
    (KtlsVersion::Tls12, KtlsCipher::Chacha20Poly1305),
  ];
  for (version, cipher) in combo_li {
    let (client, server) = connected_pair(&driver, SockCfg::new());
    let c2s = make_key(version, cipher, 0x11, 7);
    let s2c = make_key(version, cipher, 0x44, 11);
    match client
      .install_ktls(&c2s, &s2c)
      .and_then(|()| server.install_ktls(&s2c, &c2s))
    {
      Ok(()) => {
        for (up, down) in [
          (
            &b"kernel-ktls-client-to-server"[..],
            &b"kernel-ktls-server-to-client"[..],
          ),
          (
            &b"second-record-client-to-server"[..],
            &b"second-record-server-to-client"[..],
          ),
        ] {
          send_all(&driver, &client, up);
          assert_eq!(
            &recv_exact(&driver, &server, up.len())[..],
            up,
            "{version:?}/{cipher:?} client to server"
          );
          send_all(&driver, &server, down);
          assert_eq!(
            &recv_exact(&driver, &client, down.len())[..],
            down,
            "{version:?}/{cipher:?} server to client"
          );
        }
      }
      Err(err) if is_ktls_unsupported(&err) => {
        eprintln!(
          "ktls_suite_skip: {version:?}/{cipher:?} errno={:?}",
          err.raw_os_error()
        );
      }
      Err(err) => panic!("{version:?}/{cipher:?} ktls install failed unexpectedly: {err}"),
    }

    block_on(&driver, driver.sock_close(client)).expect("client close failed");
    block_on(&driver, driver.sock_close(server)).expect("server close failed");
  }

  // (b) Kernel kTLS against a userspace TLS 1.3 ChaCha20-Poly1305 record layer.
  // Only the client is offloaded; the server stays plain TCP and sees records.
  let (client, server) = connected_pair(&driver, SockCfg::new());
  let tx_key = make_key(KtlsVersion::Tls13, KtlsCipher::Chacha20Poly1305, 0x31, 1);
  let rx_key = make_key(KtlsVersion::Tls13, KtlsCipher::Chacha20Poly1305, 0x51, 3);
  if let Err(err) = client.install_ktls(&tx_key, &rx_key) {
    if is_ktls_unsupported(&err) {
      eprintln!(
        "ktls_suite_skip: Tls13/Chacha20Poly1305 errno={:?}",
        err.raw_os_error()
      );
      block_on(&driver, driver.sock_close(client)).expect("client close failed");
      block_on(&driver, driver.sock_close(server)).expect("server close failed");
      drop(driver);
      assert_eq!(open_fd_cnt(), before, "interop test leaked a descriptor");
      return;
    }
    panic!("interop ktls install failed unexpectedly: {err}");
  }

  // Kernel to userspace: each write becomes one record at the next sequence.
  let up_li: [&[u8]; 3] = [
    b"kernel-to-user-0",
    b"kernel-to-user-1",
    b"kernel-to-user-2",
  ];
  for (idx, msg) in up_li.iter().enumerate() {
    send_all(&driver, &client, msg);
    let record = recv_exact(
      &driver,
      &server,
      TLS_HEADER_LEN + msg.len() + 1 + TLS_TAG_LEN,
    );
    let plain = tls13_open(&tx_key.key, &tx_key.iv, tx_key.seq + idx as u64, &record)
      .expect("userspace decryption of a kernel record failed");
    assert_eq!(
      &plain[..],
      *msg,
      "kernel record {idx} decrypted to other bytes"
    );
  }

  // Userspace to kernel: three sealed records go out back to back, so the
  // kernel must split them by the length in each header.
  let down_li: [&[u8]; 3] = [
    b"user-to-kernel-0",
    b"user-to-kernel-1",
    b"user-to-kernel-2",
  ];
  let mut wire = Vec::new();
  for (idx, msg) in down_li.iter().enumerate() {
    let record = tls13_seal(&rx_key.key, &rx_key.iv, rx_key.seq + idx as u64, msg);
    wire.extend_from_slice(&record);
  }
  send_all(&driver, &server, &wire);
  for (idx, msg) in down_li.iter().enumerate() {
    assert_eq!(
      &recv_exact(&driver, &client, msg.len())[..],
      *msg,
      "kernel decrypted userspace record {idx} to other bytes"
    );
  }

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
  drop(driver);
  assert_eq!(open_fd_cnt(), before, "interop test leaked a descriptor");
}
