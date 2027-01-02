//! Zero-copy slicing of the core Valkey command frames.

use anydb_valkey_proto::{
  AuthArg, AuthPair, CmdArg, CmdArgLi, Error, HelloArg, RequestCursor, RequestDecoder, RespVersion,
};

fn check_hello_err(line: &[u8], check: fn(&Error) -> bool) {
  let cmd = CmdArgLi::from_inline(line).unwrap();
  let err = cmd.parse_hello_args().unwrap_err();
  assert!(check(&err), "{}", String::from_utf8_lossy(line));
}

#[test]
fn hello_parses_version_auth_and_name() {
  let cmd = CmdArgLi::from_inline(b"HELLO 3 AUTH alice secret SETNAME conn1").unwrap();
  assert_eq!(
    cmd.parse_hello_args().unwrap(),
    HelloArg {
      version: Some(RespVersion::Resp3),
      auth: Some(AuthPair {
        user: b"alice",
        pass: b"secret",
      }),
      setname: Some(b"conn1"),
    }
  );
  let cmd = CmdArgLi::from_inline(b"hello 2").unwrap();
  assert_eq!(
    cmd.parse_hello_args().unwrap(),
    HelloArg {
      version: Some(RespVersion::Resp2),
      auth: None,
      setname: None,
    }
  );
  let cmd = CmdArgLi::from_inline(b"HELLO").unwrap();
  assert_eq!(
    cmd.parse_hello_args().unwrap(),
    HelloArg {
      version: None,
      auth: None,
      setname: None,
    }
  );
}

#[test]
fn hello_rejects_bad_option() {
  let cmd = CmdArgLi::from_inline(b"HELLO 4").unwrap();
  assert!(matches!(cmd.parse_hello_args(), Err(Error::ProtoVersion)));

  let cmd = CmdArgLi::from_inline(b"HELLO two").unwrap();
  assert!(matches!(cmd.parse_hello_args(), Err(Error::Integer)));

  let cmd = CmdArgLi::from_inline(b"HELLO 3 AUTH only").unwrap();
  assert!(matches!(cmd.parse_hello_args(), Err(Error::Arity)));

  let cmd = CmdArgLi::from_inline(b"HELLO 3 UNKNOWN").unwrap();
  assert!(matches!(cmd.parse_hello_args(), Err(Error::Command)));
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
    check_hello_err(line, |e| matches!(e, Error::ProtoVersion));
  }
  for line in [
    b"HELLO two".as_slice(),
    b"HELLO 3x",
    b"HELLO +3",
    b"HELLO 0003",
    b"HELLO -0",
    b"HELLO -",
  ] {
    check_hello_err(line, |e| matches!(e, Error::Integer));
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
      matches!(cmd.parse_hello_args(), Err(Error::Command)),
      "{}",
      String::from_utf8_lossy(line)
    );
  }
}

#[test]
fn auth_arity() {
  let cmd = CmdArgLi::from_inline(b"AUTH secret").unwrap();
  assert_eq!(
    cmd.parse_auth_args().unwrap(),
    AuthArg {
      user: None,
      pass: b"secret",
    }
  );
  let cmd = CmdArgLi::from_inline(b"AUTH alice secret").unwrap();
  assert_eq!(
    cmd.parse_auth_args().unwrap(),
    AuthArg {
      user: Some(b"alice"),
      pass: b"secret",
    }
  );
  let cmd = CmdArgLi::from_inline(b"AUTH").unwrap();
  assert!(matches!(cmd.parse_auth_args(), Err(Error::Arity)));
  let cmd = CmdArgLi::from_inline(b"AUTH a b c").unwrap();
  assert!(matches!(cmd.parse_auth_args(), Err(Error::Arity)));
}

#[test]
fn command_name_is_ascii_case_insensitive_and_preserves_rest() {
  let cmd = CmdArgLi::from_inline(b"hElLo 3").unwrap();
  assert!(cmd.name().unwrap().eq_ignore_ascii_case(b"HELLO"));
  assert_eq!(
    cmd.parse_hello_args().unwrap(),
    HelloArg {
      version: Some(RespVersion::Resp3),
      auth: None,
      setname: None,
    }
  );
  let cmd = CmdArgLi::from_inline(b"aUtH secret").unwrap();
  assert!(cmd.name().unwrap().eq_ignore_ascii_case(b"AUTH"));
  assert_eq!(
    cmd.parse_auth_args().unwrap(),
    AuthArg {
      user: None,
      pass: b"secret",
    }
  );
}

#[test]
fn resp_array_slices_without_copying() {
  let raw = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
  let mut decoder = RequestDecoder::new(raw);
  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();
  assert!(decoder.next_cmd_into(&mut cursor, &mut cmd).unwrap());
  assert_eq!(cmd.name(), Some(b"GET".as_slice()));
  assert_eq!(cmd.rest()[0].as_bytes(), b"key");
  assert!(matches!(cmd.arg_li()[0], CmdArg::Borrowed(_)));
  let base = raw.as_ptr() as usize;
  let ptr = cmd.arg_li()[1].as_bytes().as_ptr() as usize;
  assert!((base..base + raw.len()).contains(&ptr));
}

#[test]
fn non_array_command_elements_are_rejected() {
  for bad in [
    b"*-1\r\n".as_slice(),
    b"*1\r\n$-1\r\n",
    b"*1\r\n:1\r\n",
    b"*1\r\n+PING\r\n",
  ] {
    let mut decoder = RequestDecoder::new(bad);
    let mut cursor = RequestCursor::new();
    let mut cmd = CmdArgLi::new();
    assert!(
      decoder.next_cmd_into(&mut cursor, &mut cmd).is_err(),
      "bad={}",
      String::from_utf8_lossy(bad)
    );
  }
  let mut decoder = RequestDecoder::new(b"*0\r\n");
  let mut cursor = RequestCursor::new();
  let mut cmd = CmdArgLi::new();
  assert!(decoder.next_cmd_into(&mut cursor, &mut cmd).unwrap());
  assert!(cmd.is_empty());
}
