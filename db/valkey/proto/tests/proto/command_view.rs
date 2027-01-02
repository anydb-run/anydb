//! Zero-copy slicing of the core Valkey command frames.

use anydb_valkey_proto::{
  AuthArg, AuthPair, CmdArg, CmdArgLi, CoreCmd, Error, HelloArg, RespDecoder, RespFrame,
  RespVersion,
};

fn with_core(line: &[u8], check: impl FnOnce(CoreCmd<'_>)) {
  let cmd = CmdArgLi::from_inline(line).unwrap();
  check(cmd.parse_core().unwrap());
}

#[test]
fn hello_parses_version_auth_and_name() {
  with_core(b"HELLO 3 AUTH alice secret SETNAME conn1", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Hello(HelloArg {
        version: Some(RespVersion::Resp3),
        auth: Some(AuthPair {
          user: b"alice",
          pass: b"secret",
        }),
        setname: Some(b"conn1"),
      })
    );
  });
  with_core(b"hello 2", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Hello(HelloArg {
        version: Some(RespVersion::Resp2),
        auth: None,
        setname: None,
      })
    );
  });
  with_core(b"HELLO", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Hello(HelloArg {
        version: None,
        auth: None,
        setname: None,
      })
    );
  });
}

#[test]
fn hello_rejects_bad_option() {
  let cmd = CmdArgLi::from_inline(b"HELLO 4").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::ProtoVersion)));

  let cmd = CmdArgLi::from_inline(b"HELLO two").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Integer)));

  let cmd = CmdArgLi::from_inline(b"HELLO 3 AUTH only").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));

  let cmd = CmdArgLi::from_inline(b"HELLO 3 UNKNOWN").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Command)));
}

#[test]
fn hello_maps_decimal_versions_outside_two_and_three_to_noproto() {
  for line in [
    b"HELLO -1".as_slice(),
    b"HELLO 0",
    b"HELLO 4",
    b"HELLO 5000000000",
    b"HELLO 18446744073709551616",
  ] {
    let cmd = CmdArgLi::from_inline(line).unwrap();
    assert!(
      matches!(cmd.parse_core(), Err(Error::ProtoVersion)),
      "{}",
      String::from_utf8_lossy(line)
    );
  }
  for line in [
    b"HELLO two".as_slice(),
    b"HELLO 3x",
    b"HELLO +3",
    b"HELLO 0003",
    b"HELLO -0",
    b"HELLO -",
  ] {
    let cmd = CmdArgLi::from_inline(line).unwrap();
    assert!(
      matches!(cmd.parse_core(), Err(Error::Integer)),
      "{}",
      String::from_utf8_lossy(line)
    );
  }
}

#[test]
fn hello_rejects_duplicate_auth_and_setname() {
  for line in [
    b"HELLO 3 AUTH alice secret AUTH bob hunter2".as_slice(),
    b"HELLO 3 SETNAME conn1 SETNAME conn2",
    b"HELLO 3 SETNAME conn1 AUTH alice secret SETNAME conn2",
  ] {
    let cmd = CmdArgLi::from_inline(line).unwrap();
    assert!(
      matches!(cmd.parse_core(), Err(Error::Command)),
      "{}",
      String::from_utf8_lossy(line)
    );
  }
}

#[test]
fn auth_arity() {
  with_core(b"AUTH secret", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Auth(AuthArg {
        user: None,
        pass: b"secret",
      })
    );
  });
  with_core(b"AUTH alice secret", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Auth(AuthArg {
        user: Some(b"alice"),
        pass: b"secret",
      })
    );
  });
  let cmd = CmdArgLi::from_inline(b"AUTH").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));
  let cmd = CmdArgLi::from_inline(b"AUTH a b c").unwrap();
  assert!(matches!(cmd.parse_core(), Err(Error::Arity)));
}

#[test]
fn unknown_and_empty_command_map_to_other() {
  for line in [
    b"GET key".as_slice(),
    b"",
    b"PING",
    b"SELECT 0",
    b"ACL LIST",
    b"CLIENT LIST",
    b"COMMAND",
    b"INFO",
  ] {
    with_core(line, |cmd| assert_eq!(cmd, CoreCmd::Other));
  }
}

#[test]
fn command_name_is_ascii_case_insensitive() {
  with_core(b"hElLo 3", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Hello(HelloArg {
        version: Some(RespVersion::Resp3),
        auth: None,
        setname: None,
      })
    );
  });
  with_core(b"aUtH secret", |cmd| {
    assert_eq!(
      cmd,
      CoreCmd::Auth(AuthArg {
        user: None,
        pass: b"secret",
      })
    );
  });
}

#[test]
fn resp_array_slices_without_copying() {
  let raw = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
  let mut decoder = RespDecoder::new(raw);
  let frame = decoder.next_frame().unwrap().unwrap();
  let cmd = CmdArgLi::from_frame(&frame).unwrap();
  assert_eq!(cmd.name(), Some(b"GET".as_slice()));
  assert_eq!(cmd.rest()[0].as_bytes(), b"key");
  assert!(matches!(cmd.arg_li()[0], CmdArg::Borrowed(_)));
  let base = raw.as_ptr() as usize;
  let ptr = cmd.arg_li()[1].as_bytes().as_ptr() as usize;
  assert!((base..base + raw.len()).contains(&ptr));
}

#[test]
fn non_array_request_is_rejected() {
  let frame = RespFrame::Simple(b"PING");
  assert!(matches!(CmdArgLi::from_frame(&frame), Err(Error::Command)));
  let frame = RespFrame::Array(None);
  assert!(matches!(CmdArgLi::from_frame(&frame), Err(Error::Command)));
  let frame = RespFrame::Array(Some(vec![RespFrame::Bulk(None)]));
  assert!(matches!(CmdArgLi::from_frame(&frame), Err(Error::Command)));
  let frame = RespFrame::Array(Some(vec![RespFrame::Integer(1)]));
  assert!(matches!(CmdArgLi::from_frame(&frame), Err(Error::Command)));
  let frame = RespFrame::Array(Some(vec![RespFrame::Simple(b"PING")]));
  assert!(matches!(CmdArgLi::from_frame(&frame), Err(Error::Command)));
}
