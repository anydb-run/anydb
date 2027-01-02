//! Tests for `VK3_38`: handshake `SETNAME` validation, per-connection client
//! metadata, capability flags, `CLIENT INFO` field allowlisting, and re-auth
//! isolation across resources.

use std::error::Error;

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{CmdArg, CmdArgLi, Error as ProtoError, RespVersion};

#[path = "../src/cmd/client.rs"]
mod client;

use client::{
  ClientCapa, ClientCmd, ClientErr, ClientInfoCtx, ClientMeta, MAX_CLIENT_NAME_LEN,
  MAX_LIB_FIELD_LEN, PreparedHelloName, dispatch, next_client_id, parse_client_cmd,
  prepare_hello_name, run, validate_name,
};

type TestResult = Result<(), Box<dyn Error>>;

fn args(items: &[&[u8]]) -> Vec<CmdArg<'static>> {
  items
    .iter()
    .map(|item| CmdArg::Owned(item.to_vec()))
    .collect()
}

fn default_ctx() -> ClientInfoCtx {
  ClientInfoCtx {
    db: 0,
    version: RespVersion::Resp2,
    replica: false,
  }
}

fn decode_bulk_reply(reply: Reply) -> Result<String, Box<dyn Error>> {
  match reply {
    Reply::Bulk(raw) => Ok(String::from_utf8(raw)?),
    other => Err(format!("expected bulk reply, got {other:?}").into()),
  }
}

#[test]
fn setname_and_getname_roundtrip_clear_and_reject_invalid() -> TestResult {
  let mut meta = ClientMeta::with_new_id();
  let ctx = default_ctx();

  assert_eq!(dispatch(&mut meta, &args(&[b"GETNAME"]), ctx)?, Reply::Null);

  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETNAME", b"worker-1_a.b:99"]), ctx)?,
    Reply::status(b"OK")
  );
  assert_eq!(
    decode_bulk_reply(dispatch(&mut meta, &args(&[b"GETNAME"]), ctx)?)?,
    "worker-1_a.b:99"
  );

  // Invalid characters and oversize names fail without clobbering the active name.
  let long_name = vec![b'a'; MAX_CLIENT_NAME_LEN + 1];
  for bad in [
    b"bad name".as_slice(),
    b"tab\there".as_slice(),
    b"line\nbreak".as_slice(),
    b"cr\rhere".as_slice(),
    b"nul\x00byte".as_slice(),
    b"del\x7fbyte".as_slice(),
    b"utf8-\xc3\xa9".as_slice(),
  ] {
    assert_eq!(
      dispatch(&mut meta, &args(&[b"SETNAME", bad]), ctx),
      Err(ClientErr::InvalidName)
    );
    assert_eq!(meta.name(), Some(b"worker-1_a.b:99".as_slice()));
  }
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETNAME", &long_name]), ctx),
    Err(ClientErr::NameTooLong)
  );
  assert_eq!(meta.name(), Some(b"worker-1_a.b:99".as_slice()));

  // Maximum allowed length succeeds.
  let max_name = vec![b'z'; MAX_CLIENT_NAME_LEN];
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETNAME", &max_name]), ctx)?,
    Reply::status(b"OK")
  );
  assert_eq!(meta.name(), Some(max_name.as_slice()));

  // Empty string clears the name back to null.
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETNAME", b""]), ctx)?,
    Reply::status(b"OK")
  );
  assert_eq!(dispatch(&mut meta, &args(&[b"GETNAME"]), ctx)?, Reply::Null);

  // Arity mismatches fail with syntax error.
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETNAME"]), ctx),
    Err(ClientErr::Syntax)
  );
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETNAME", b"a", b"b"]), ctx),
    Err(ClientErr::Syntax)
  );
  assert_eq!(
    dispatch(&mut meta, &args(&[b"GETNAME", b"extra"]), ctx),
    Err(ClientErr::Syntax)
  );
  Ok(())
}

#[test]
fn setinfo_validates_lib_fields_and_preserves_prior_values_on_error() -> TestResult {
  let mut meta = ClientMeta::new(7);
  let ctx = default_ctx();

  assert_eq!(
    dispatch(
      &mut meta,
      &args(&[b"SETINFO", b"LIB-NAME", b"valkey-rs"]),
      ctx
    )?,
    Reply::status(b"OK")
  );
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETINFO", b"lib-ver", b"0.9.1"]), ctx)?,
    Reply::status(b"OK")
  );
  assert_eq!(meta.lib_name(), Some(b"valkey-rs".as_slice()));
  assert_eq!(meta.lib_ver(), Some(b"0.9.1".as_slice()));

  let long_val = vec![b'x'; MAX_LIB_FIELD_LEN + 1];
  for bad in [
    b"bad name".as_slice(),
    b"nul\x00byte".as_slice(),
    b"del\x7fbyte".as_slice(),
    b"utf8-\xc3\xa9".as_slice(),
  ] {
    assert_eq!(
      dispatch(&mut meta, &args(&[b"SETINFO", b"lib-name", bad]), ctx),
      Err(ClientErr::InvalidLibName)
    );
    assert_eq!(meta.lib_name(), Some(b"valkey-rs".as_slice()));
  }
  for bad in [
    b"1.0\r\n".as_slice(),
    b"nul\x00byte".as_slice(),
    b"del\x7fbyte".as_slice(),
    b"utf8-\xc3\xa9".as_slice(),
  ] {
    assert_eq!(
      dispatch(&mut meta, &args(&[b"SETINFO", b"lib-ver", bad]), ctx),
      Err(ClientErr::InvalidLibVer)
    );
    assert_eq!(meta.lib_ver(), Some(b"0.9.1".as_slice()));
  }
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETINFO", b"lib-name", &long_val]), ctx),
    Err(ClientErr::LibFieldTooLong)
  );
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETINFO", b"lib-ver", &long_val]), ctx),
    Err(ClientErr::LibFieldTooLong)
  );
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETINFO", b"other", b"v"]), ctx),
    Err(ClientErr::UnknownSetInfoOption)
  );
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETINFO"]), ctx),
    Err(ClientErr::Syntax)
  );
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETINFO", b"lib-name"]), ctx),
    Err(ClientErr::Syntax)
  );
  assert_eq!(
    dispatch(
      &mut meta,
      &args(&[b"SETINFO", b"lib-name", b"a", b"b"]),
      ctx
    ),
    Err(ClientErr::Syntax)
  );

  // Prior values remain intact after every failed update.
  assert_eq!(meta.lib_name(), Some(b"valkey-rs".as_slice()));
  assert_eq!(meta.lib_ver(), Some(b"0.9.1".as_slice()));

  // Maximum allowed length succeeds for both lib-name and lib-ver.
  let max_val = vec![b'y'; MAX_LIB_FIELD_LEN];
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETINFO", b"lib-name", &max_val]), ctx)?,
    Reply::status(b"OK")
  );
  assert_eq!(
    dispatch(&mut meta, &args(&[b"SETINFO", b"lib-ver", &max_val]), ctx)?,
    Reply::status(b"OK")
  );
  assert_eq!(meta.lib_name(), Some(max_val.as_slice()));
  assert_eq!(meta.lib_ver(), Some(max_val.as_slice()));

  // Empty values clear lib attributes.
  dispatch(&mut meta, &args(&[b"SETINFO", b"lib-name", b""]), ctx)?;
  dispatch(&mut meta, &args(&[b"SETINFO", b"lib-ver", b""]), ctx)?;
  assert_eq!(meta.lib_name(), None);
  assert_eq!(meta.lib_ver(), None);
  Ok(())
}

#[test]
fn capa_supports_redirect_ignores_unknown_and_repeats_idempotently() -> TestResult {
  let mut meta = ClientMeta::new(11);
  let ctx = default_ctx();

  assert!(meta.capa().is_empty());
  assert_eq!(meta.capa().bits(), ClientCapa::NONE.bits());
  assert!(!meta.capa().has_redirect());

  assert_eq!(
    dispatch(&mut meta, &args(&[b"CAPA"]), ctx),
    Err(ClientErr::Syntax)
  );
  // Unknown capabilities are ignored per Valkey 8.0+ / 9.2.2.
  assert_eq!(
    dispatch(&mut meta, &args(&[b"CAPA", b"future-a", b"future-b"]), ctx)?,
    Reply::status(b"OK")
  );
  assert!(meta.capa().is_empty());

  // Repeated groups containing known and unknown tokens set redirect once.
  assert_eq!(
    dispatch(
      &mut meta,
      &args(&[
        b"CAPA",
        b"unknown-1",
        b"REDIRECT",
        b"unknown-2",
        b"redirect"
      ]),
      ctx
    )?,
    Reply::status(b"OK")
  );
  assert!(meta.capa().has_redirect());
  assert!(meta.capa().contains(ClientCapa::REDIRECT));
  assert_eq!(meta.capa(), ClientCapa::REDIRECT);

  // Two consecutive independent calls keep previously enabled capabilities intact.
  assert_eq!(
    dispatch(&mut meta, &args(&[b"CAPA", b"redirect"]), ctx)?,
    Reply::status(b"OK")
  );
  assert_eq!(meta.capa(), ClientCapa::REDIRECT);
  assert_eq!(
    dispatch(&mut meta, &args(&[b"CAPA", b"future-c"]), ctx)?,
    Reply::status(b"OK")
  );
  assert_eq!(meta.capa(), ClientCapa::REDIRECT);
  Ok(())
}

#[test]
fn id_info_help_and_parallel_connection_isolation() -> TestResult {
  let id_a = next_client_id();
  let id_b = next_client_id();
  assert!(id_a > 0 && id_b > id_a);

  let mut conn_a = ClientMeta::new(id_a);
  let mut conn_b = ClientMeta::new(id_b);

  let ctx_a = ClientInfoCtx {
    db: 3,
    version: RespVersion::Resp3,
    replica: false,
  };
  let ctx_b = ClientInfoCtx {
    db: 9,
    version: RespVersion::Resp2,
    replica: true,
  };

  dispatch(&mut conn_a, &args(&[b"SETNAME", b"alpha"]), ctx_a)?;
  dispatch(
    &mut conn_a,
    &args(&[b"SETINFO", b"lib-name", b"lib-a"]),
    ctx_a,
  )?;
  dispatch(
    &mut conn_a,
    &args(&[b"SETINFO", b"lib-ver", b"1.2.3"]),
    ctx_a,
  )?;
  dispatch(&mut conn_a, &args(&[b"CAPA", b"redirect"]), ctx_a)?;

  dispatch(&mut conn_b, &args(&[b"SETNAME", b"beta"]), ctx_b)?;

  let id_reply_a = dispatch(&mut conn_a, &args(&[b"ID"]), ctx_a)?;
  let id_reply_b = dispatch(&mut conn_b, &args(&[b"ID"]), ctx_b)?;
  assert_eq!(id_reply_a, Reply::Integer(i64::try_from(id_a)?));
  assert_eq!(id_reply_b, Reply::Integer(i64::try_from(id_b)?));

  let info_a = decode_bulk_reply(dispatch(&mut conn_a, &args(&[b"INFO"]), ctx_a)?)?;
  assert_eq!(
    info_a,
    format!(
      "id={id_a} name=alpha db=3 lib-name=lib-a lib-ver=1.2.3 resp=3 flags=N capa=redirect\n"
    )
  );
  let info_b = decode_bulk_reply(dispatch(&mut conn_b, &args(&[b"INFO"]), ctx_b)?)?;
  assert_eq!(
    info_b,
    format!("id={id_b} name=beta db=9 lib-name= lib-ver= resp=2 flags=S capa=\n")
  );
  for forbidden in [
    "org", "resource", "prefix", "token", "addr", "source", "upstream",
  ] {
    assert!(!info_a.contains(forbidden), "unexpected field {forbidden}");
    assert!(!info_b.contains(forbidden), "unexpected field {forbidden}");
  }

  // Invalid client ids fail cleanly without integer truncation.
  let mut bad_id = ClientMeta::new(0);
  assert_eq!(
    dispatch(&mut bad_id, &args(&[b"ID"]), ctx_a),
    Err(ClientErr::InvalidClientId)
  );
  let mut overflow_id = ClientMeta::new((i64::MAX as u64) + 1);
  assert_eq!(
    dispatch(&mut overflow_id, &args(&[b"ID"]), ctx_a),
    Err(ClientErr::InvalidClientId)
  );

  // HELP lists only supported subcommands and rejects extra arguments.
  let Reply::Array(help_lines) = dispatch(&mut conn_a, &args(&[b"HELP"]), ctx_a)? else {
    return Err("expected array reply from CLIENT HELP".into());
  };
  let mut help_text = Vec::with_capacity(help_lines.len());
  for line in help_lines {
    help_text.push(decode_bulk_reply(line)?);
  }
  assert!(help_text.len() >= 8);
  for subcmd in [
    "CAPA", "GETNAME", "HELP", "ID", "INFO", "SETINFO", "SETNAME",
  ] {
    assert!(
      help_text.iter().any(|line| {
        line
          .split_whitespace()
          .next()
          .is_some_and(|head| head == subcmd)
      }),
      "missing CLIENT HELP entry for {subcmd}"
    );
  }
  assert_eq!(
    dispatch(&mut conn_a, &args(&[b"HELP", b"extra"]), ctx_a),
    Err(ClientErr::Syntax)
  );
  assert_eq!(
    dispatch(&mut conn_a, &args(&[b"ID", b"extra"]), ctx_a),
    Err(ClientErr::Syntax)
  );
  assert_eq!(
    dispatch(&mut conn_a, &args(&[b"INFO", b"extra"]), ctx_a),
    Err(ClientErr::Syntax)
  );
  assert_eq!(
    dispatch(&mut conn_a, &args(&[]), ctx_a),
    Err(ClientErr::Syntax)
  );
  assert_eq!(
    dispatch(&mut conn_a, &args(&[b"UNKNOWN"]), ctx_a),
    Err(ClientErr::Syntax)
  );

  // Re-authentication reset keeps connection id while clearing scoped attributes.
  conn_a.reset_for_reauth();
  assert_eq!(conn_a.id(), id_a);
  assert_eq!(conn_a.name(), None);
  assert_eq!(conn_a.lib_name(), None);
  assert_eq!(conn_a.lib_ver(), None);
  assert!(conn_a.capa().is_empty());
  assert_eq!(conn_b.name(), Some(b"beta".as_slice()));
  Ok(())
}

#[test]
fn hello_setname_shares_validation_and_commits_atomically() -> TestResult {
  let req = CmdArgLi::from_inline(b"HELLO 3 AUTH 42 secret SETNAME worker-9")?;
  assert!(req.name().is_some_and(|n| n.eq_ignore_ascii_case(b"HELLO")));
  let hello = req.parse_hello_args()?;
  assert_eq!(hello.version, Some(RespVersion::Resp3));
  assert_eq!(hello.setname, Some(b"worker-9".as_slice()));

  let mut meta = ClientMeta::new(21);
  let prepared = prepare_hello_name(hello.setname)?;
  // Before commit, name is unchanged.
  assert_eq!(meta.name(), None);
  prepared.apply_to(&mut meta);
  assert_eq!(meta.name(), Some(b"worker-9".as_slice()));

  // Omitted SETNAME is a no-op that preserves the existing name.
  PreparedHelloName::unchanged().apply_to(&mut meta);
  prepare_hello_name(None)?.apply_to(&mut meta);
  assert_eq!(meta.name(), Some(b"worker-9".as_slice()));

  // Invalid HELLO SETNAME fails pre-validation and preserves the prior name.
  assert_eq!(
    prepare_hello_name(Some(b"bad name")),
    Err(ClientErr::InvalidName)
  );
  assert_eq!(validate_name(b"bad\nname"), Err(ClientErr::InvalidName));
  assert_eq!(
    ClientErr::InvalidName.wire_bytes(),
    b"ERR Client names cannot contain spaces, newlines or special characters."
  );
  assert_eq!(meta.name(), Some(b"worker-9".as_slice()));

  // Empty HELLO SETNAME clears the name on commit.
  let clear = prepare_hello_name(Some(b""))?;
  clear.apply_to(&mut meta);
  assert_eq!(meta.name(), None);

  // Illegal HELLO SETNAME combinations are rejected at parse time.
  let dup_req = CmdArgLi::from_inline(b"HELLO 3 SETNAME first SETNAME second")?;
  assert!(matches!(
    dup_req.parse_hello_args(),
    Err(ProtoError::Command)
  ));
  let missing_req = CmdArgLi::from_inline(b"HELLO 3 SETNAME")?;
  assert!(matches!(
    missing_req.parse_hello_args(),
    Err(ProtoError::Arity)
  ));

  // parse_client_cmd + run path matches dispatch.
  let raw_cmd = args(&[b"setname", b"via-run"]);
  let (parsed_cmd, sub_args) = parse_client_cmd(&raw_cmd)?;
  assert_eq!(parsed_cmd, ClientCmd::SetName);
  assert_eq!(
    run(&mut meta, parsed_cmd, sub_args, default_ctx())?,
    Reply::status(b"OK")
  );
  assert_eq!(meta.name(), Some(b"via-run".as_slice()));
  Ok(())
}
