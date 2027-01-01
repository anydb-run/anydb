//! Regression tests for fail-closed SCRAM handshake, clock error propagation,
//! and replication stream cleanup/validation.

use core::cell::Cell;
use std::{rc::Rc, time::Duration};

use anydb_base::{AuthCredential, SQLSTATE_INTERNAL_ERROR, TimeoutBudget};
use anydb_pg_net::Error as NetError;
use anydb_pg_proto::{
  AuthLookup, ClientExchange, FeMessage, PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome,
  ReplStreamSpi, SaslInitialResponse, SaslResponse, pg_error,
};
use anydb_pg_server::{Error as ServerError, Incoming, Server, SessionOpenSpi, idle_deadline_ms};
use anydb_spi_tenant::{
  AuthSession, CapMask, ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity, TenantGate,
  TenantResult,
};
use anydb_spi_type::{DeadlineMs, ResourceId, TenantId};
use hio_sync::{AbortSource, AbortToken};
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg, serve_one},
  hook::NoHook,
  repl::MockOpen,
  session::MockSession,
  wire::{error_response, expect_ready, expect_tag},
};

use crate::support;

struct VerifierAuth {
  inner: MockAuth,
  credential: AuthCredential,
}

impl EngineAuthSpi for VerifierAuth {
  type Lookup = AuthLookup;

  fn check_gate(&self, tenant_id: TenantId) -> TenantGate {
    self.inner.check_gate(tenant_id)
  }

  async fn authorize(
    &self,
    session: &AuthSession,
    resource_id: ResourceId,
    cap: CapMask,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<bool> {
    self
      .inner
      .authorize(session, resource_id, cap, deadline, abort)
      .await
  }

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<Self::Lookup> {
    let mut lookup = self.inner.resolve_auth(req, deadline, abort).await?;
    lookup.credential = self.credential.clone();
    Ok(lookup)
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<ConnLease> {
    self.inner.acquire_conn_lease(lookup, deadline, abort).await
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> TenantResult<()> {
    self.inner.release_conn_lease(lease).await
  }
}

#[hio::test]
async fn corrupt_scram_verifier_reports_xx000_instead_of_28p01() {
  for bad_bytes in [b"\xff\xfe".to_vec(), b"SCRAM-SHA-256$bad".to_vec()] {
    let config = cfg(false);
    let listener = bind(&config, None).expect("bind");
    let addr = listener.tcp_addr().expect("addr");
    let auth = VerifierAuth {
      inner: MockAuth::new(),
      credential: AuthCredential::ScramSha256(bad_bytes),
    };
    let mut server = Server::<MockSession, support::repl::MockRepl, VerifierAuth, NoHook>::new(
      config, auth, None, NoHook,
    )
    .expect("server");
    let server_task = async move {
      let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
        panic!("expected connection");
      };
      let mut open = MockOpen;
      let abort = AbortSource::new();
      server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .expect("corrupt verifier should reject cleanly");
    };
    let client_task = async move {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .startup(&[("user", USER), ("database", "appdb")], 0x0003_0000)
        .await
        .expect("startup");
      let err = expect_tag(&mut client, b'E').await;
      assert_eq!(error_response(&err).sqlstate.as_str(), "XX000");
    };
    hio::join(server_task, client_task).await;
  }
}

#[hio::test]
async fn malformed_sasl_frames_report_08p01_and_disconnect_propagates_io() {
  let bad_cases: Vec<Vec<u8>> = vec![
    // Non-'p' tag ('Q') during SASL exchange.
    {
      let mut out = Vec::new();
      FeMessage::Query { query: "SELECT 1" }
        .encode(&mut out)
        .expect("encode query");
      out
    },
    // Unsupported SASL mechanism.
    {
      let mut out = Vec::new();
      FeMessage::SaslInitialResponse(SaslInitialResponse {
        mechanism: "SCRAM-SHA-1",
        data: Some(b"n,,n=,r=abc"),
      })
      .encode(&mut out)
      .expect("encode sasl");
      out
    },
    // Missing initial response payload (-1 length).
    {
      let mut out = Vec::new();
      FeMessage::SaslInitialResponse(SaslInitialResponse {
        mechanism: "SCRAM-SHA-256",
        data: None,
      })
      .encode(&mut out)
      .expect("encode sasl");
      out
    },
    // Non-UTF-8 initial response payload.
    {
      let mut out = Vec::new();
      FeMessage::SaslInitialResponse(SaslInitialResponse {
        mechanism: "SCRAM-SHA-256",
        data: Some(b"\xff\xfe"),
      })
      .encode(&mut out)
      .expect("encode sasl");
      out
    },
    // Malformed SCRAM client-first message syntax.
    {
      let mut out = Vec::new();
      FeMessage::SaslInitialResponse(SaslInitialResponse {
        mechanism: "SCRAM-SHA-256",
        data: Some(b"invalid-scram"),
      })
      .encode(&mut out)
      .expect("encode sasl");
      out
    },
  ];

  for payload in bad_cases {
    let config = cfg(false);
    let listener = bind(&config, None).expect("bind");
    let addr = listener.tcp_addr().expect("addr");
    let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
    let server_task = async move { serve_one(&listener, server, None).await };
    let client_task = async move {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .startup(&[("user", USER), ("database", "appdb")], 0x0003_0000)
        .await
        .expect("startup");
      let challenge = expect_tag(&mut client, b'R').await;
      assert_eq!(&challenge.body()[..4], 10_i32.to_be_bytes());
      client.write(&payload).await.expect("send malformed sasl");
      let err = expect_tag(&mut client, b'E').await;
      assert_eq!(error_response(&err).sqlstate.as_str(), "08P01");
    };
    hio::join(server_task, client_task).await;
  }

  // Nonce mismatch in client-final message must report 08P01.
  {
    let config = cfg(false);
    let listener = bind(&config, None).expect("bind");
    let addr = listener.tcp_addr().expect("addr");
    let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
    let server_task = async move { serve_one(&listener, server, None).await };
    let client_task = async move {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .startup(&[("user", USER), ("database", "appdb")], 0x0003_0000)
        .await
        .expect("startup");
      let _ = expect_tag(&mut client, b'R').await;
      let scram = ClientExchange::new(USER, PASSWORD).expect("scram");
      let first = scram.first();
      client
        .send(&FeMessage::SaslInitialResponse(SaslInitialResponse {
          mechanism: "SCRAM-SHA-256",
          data: Some(first.as_bytes()),
        }))
        .await
        .expect("first");
      let _ = expect_tag(&mut client, b'R').await;
      client
        .send(&FeMessage::SaslResponse(SaslResponse {
          data: b"c=biws,r=wrong-nonce,p=AAAA",
        }))
        .await
        .expect("final");
      let err = expect_tag(&mut client, b'E').await;
      assert_eq!(error_response(&err).sqlstate.as_str(), "08P01");
    };
    hio::join(server_task, client_task).await;
  }

  // Client EOF during SCRAM handshake must propagate I/O error instead of writing 28P01.
  {
    let config = cfg(false);
    let listener = bind(&config, None).expect("bind");
    let addr = listener.tcp_addr().expect("addr");
    let mut server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
    let server_task = async move {
      let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
        panic!("expected connection");
      };
      let mut open = MockOpen;
      let abort = AbortSource::new();
      let err = server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .expect_err("EOF during SCRAM must propagate transport error");
      assert!(!err.to_string().is_empty());
    };
    let client_task = async move {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .startup(&[("user", USER), ("database", "appdb")], 0x0003_0000)
        .await
        .expect("startup");
      let _ = expect_tag(&mut client, b'R').await;
      drop(client);
    };
    hio::join(server_task, client_task).await;
  }
}

#[test]
fn idle_deadline_ms_propagates_missing_clock_when_timeout_enabled() {
  assert_eq!(idle_deadline_ms(0).expect("disabled timeout"), None);
  let err = idle_deadline_ms(500).expect_err("missing hio executor clock must fail closed");
  assert!(err.to_string().contains("clock"), "{err}");
}

#[hio::test]
async fn idle_deadline_ms_succeeds_inside_executor() {
  let deadline = idle_deadline_ms(500)
    .expect("clock available inside hio")
    .expect("deadline present");
  assert!(deadline.get() >= 500);
}

#[hio::test]
async fn repl_copy_fail_rejects_missing_or_embedded_nul_and_propagates_finish_err() {
  struct ScriptedReplStream {
    step: usize,
    fail_standby: bool,
    fail_finish: bool,
    finish_cnt: Rc<Cell<usize>>,
  }

  impl ReplStreamSpi for ScriptedReplStream {
    async fn next_frame<'s>(&'s mut self, abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
      if self.step == 0 {
        self.step = 1;
        return Ok(Some(ReplFrame::CopyBothStart));
      }
      abort.aborted().await;
      Ok(None)
    }

    async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
      if self.fail_standby {
        return Err(pg_error("XX000", "primary standby error"));
      }
      Ok(())
    }

    async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
      self.finish_cnt.set(self.finish_cnt.get() + 1);
      if self.fail_finish {
        return Err(pg_error("XX000", "lease finish failed"));
      }
      Ok(())
    }
  }

  struct ScriptedRepl {
    fail_standby: bool,
    fail_finish: bool,
    finish_cnt: Rc<Cell<usize>>,
  }

  impl ReplHandlerSpi for ScriptedRepl {
    type Stream = ScriptedReplStream;

    async fn cleanup(&mut self) {}

    async fn handle_command<'s>(
      &'s mut self,
      _session: &SessionIdentity,
      _cmd: &str,
      _timeout: TimeoutBudget,
      _abort: &AbortToken,
    ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
      Ok(ReplOutcome::Stream(ScriptedReplStream {
        step: 0,
        fail_standby: self.fail_standby,
        fail_finish: self.fail_finish,
        finish_cnt: Rc::clone(&self.finish_cnt),
      }))
    }
  }

  struct ScriptedOpen {
    fail_standby: bool,
    fail_finish: bool,
    finish_cnt: Rc<Cell<usize>>,
  }

  impl SessionOpenSpi for ScriptedOpen {
    type Session = MockSession;
    type Repl = ScriptedRepl;

    async fn open_session(&self, _: &SessionIdentity, _: bool) -> PgResult<Self::Session> {
      Ok(MockSession::new())
    }

    async fn open_repl(&self, _: &SessionIdentity) -> PgResult<Self::Repl> {
      Ok(ScriptedRepl {
        fail_standby: self.fail_standby,
        fail_finish: self.fail_finish,
        finish_cnt: Rc::clone(&self.finish_cnt),
      })
    }
  }

  // Case 1: CopyFail missing trailing NUL, embedded NUL, or invalid UTF-8 -> 08P01.
  for raw_frame in [
    vec![b'f', 0, 0, 0, 9, b'a', b'b', b'c', b'd', b'e'],
    vec![b'f', 0, 0, 0, 8, b'a', 0, b'b', 0],
    vec![b'f', 0, 0, 0, 6, 0xff, 0],
  ] {
    let config = cfg(false);
    let listener = bind(&config, None).expect("bind");
    let addr = listener.tcp_addr().expect("addr");
    let finish_cnt = Rc::new(Cell::new(0));
    let srv_cnt = Rc::clone(&finish_cnt);
    let mut server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
    let server_task = async move {
      let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
        panic!("expected conn");
      };
      let abort = AbortSource::new();
      let mut open = ScriptedOpen {
        fail_standby: false,
        fail_finish: false,
        finish_cnt: srv_cnt,
      };
      server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .expect("serve");
    };
    let client_task = async move {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .login_with(
          &[
            ("user", USER),
            ("database", "appdb"),
            ("replication", "database"),
          ],
          PASSWORD,
          0x0003_0000,
        )
        .await
        .expect("login");
      client
        .query("START_REPLICATION SLOT s LOGICAL 0/0")
        .await
        .expect("start");
      assert_eq!(expect_tag(&mut client, b'W').await.tag(), b'W');
      client.write(&raw_frame).await.expect("bad CopyFail");
      let err = expect_tag(&mut client, b'E').await;
      assert_eq!(error_response(&err).sqlstate.as_str(), "08P01");
      assert_eq!(expect_ready(&mut client).await, b'I');
      client.send(&FeMessage::Terminate).await.expect("term");
    };
    hio::join(server_task, client_task).await;
    assert_eq!(finish_cnt.get(), 1);
  }

  // Case 2: valid CopyFail when stream.finish fails propagates finish error while live.
  {
    let config = cfg(false);
    let listener = bind(&config, None).expect("bind");
    let addr = listener.tcp_addr().expect("addr");
    let finish_cnt = Rc::new(Cell::new(0));
    let srv_cnt = Rc::clone(&finish_cnt);
    let mut server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
    let server_task = async move {
      let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
        panic!("expected conn");
      };
      let abort = AbortSource::new();
      let mut open = ScriptedOpen {
        fail_standby: false,
        fail_finish: true,
        finish_cnt: srv_cnt,
      };
      server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .expect("serve");
    };
    let client_task = async move {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .login_with(
          &[
            ("user", USER),
            ("database", "appdb"),
            ("replication", "database"),
          ],
          PASSWORD,
          0x0003_0000,
        )
        .await
        .expect("login");
      client
        .query("START_REPLICATION SLOT s LOGICAL 0/0")
        .await
        .expect("start");
      assert_eq!(expect_tag(&mut client, b'W').await.tag(), b'W');
      client
        .send(&FeMessage::CopyFail { message: "abort" })
        .await
        .expect("CopyFail");
      let err = expect_tag(&mut client, b'E').await;
      let resp = error_response(&err);
      assert_eq!(resp.sqlstate.as_str(), SQLSTATE_INTERNAL_ERROR);
      assert!(resp.message.contains("lease finish failed"));
      assert_eq!(expect_ready(&mut client).await, b'I');
      client.send(&FeMessage::Terminate).await.expect("term");
    };
    hio::join(server_task, client_task).await;
    assert_eq!(finish_cnt.get(), 1);
  }

  // Case 3: standby error + stream.finish failure preserves primary standby diagnostic.
  {
    let config = cfg(false);
    let listener = bind(&config, None).expect("bind");
    let addr = listener.tcp_addr().expect("addr");
    let finish_cnt = Rc::new(Cell::new(0));
    let srv_cnt = Rc::clone(&finish_cnt);
    let mut server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
    let server_task = async move {
      let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
        panic!("expected conn");
      };
      let abort = AbortSource::new();
      let mut open = ScriptedOpen {
        fail_standby: true,
        fail_finish: true,
        finish_cnt: srv_cnt,
      };
      server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .expect("serve");
    };
    let client_task = async move {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .login_with(
          &[
            ("user", USER),
            ("database", "appdb"),
            ("replication", "database"),
          ],
          PASSWORD,
          0x0003_0000,
        )
        .await
        .expect("login");
      client
        .query("START_REPLICATION SLOT s LOGICAL 0/0")
        .await
        .expect("start");
      assert_eq!(expect_tag(&mut client, b'W').await.tag(), b'W');
      client
        .send(&FeMessage::CopyData(b"r"))
        .await
        .expect("standby");
      let err = expect_tag(&mut client, b'E').await;
      assert!(
        error_response(&err)
          .message
          .contains("primary standby error")
      );
      assert_eq!(expect_ready(&mut client).await, b'I');
      client.send(&FeMessage::Terminate).await.expect("term");
    };
    hio::join(server_task, client_task).await;
    assert_eq!(finish_cnt.get(), 1);
  }
}

#[hio::test]
async fn repl_transport_error_runs_finish_and_preserves_primary_error() {
  struct DropStream {
    step: usize,
    finish_cnt: Rc<Cell<usize>>,
  }

  impl ReplStreamSpi for DropStream {
    async fn next_frame<'s>(&'s mut self, abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
      if self.step == 0 {
        self.step = 1;
        return Ok(Some(ReplFrame::CopyBothStart));
      }
      abort.aborted().await;
      Ok(None)
    }
    async fn on_standby_status(&mut self, _: &[u8], _: &AbortToken) -> PgResult<()> {
      Ok(())
    }
    async fn finish(&mut self, _: &AbortToken) -> PgResult<()> {
      self.finish_cnt.set(self.finish_cnt.get() + 1);
      Err(pg_error("XX000", "finish failed on disconnect"))
    }
  }

  struct DropRepl(Rc<Cell<usize>>);
  impl ReplHandlerSpi for DropRepl {
    type Stream = DropStream;
    async fn cleanup(&mut self) {}
    async fn handle_command<'s>(
      &'s mut self,
      _: &SessionIdentity,
      _: &str,
      _: TimeoutBudget,
      _: &AbortToken,
    ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
      Ok(ReplOutcome::Stream(DropStream {
        step: 0,
        finish_cnt: Rc::clone(&self.0),
      }))
    }
  }

  struct DropOpen(Rc<Cell<usize>>);
  impl SessionOpenSpi for DropOpen {
    type Session = MockSession;
    type Repl = DropRepl;
    async fn open_session(&self, _: &SessionIdentity, _: bool) -> PgResult<Self::Session> {
      Ok(MockSession::new())
    }
    async fn open_repl(&self, _: &SessionIdentity) -> PgResult<Self::Repl> {
      Ok(DropRepl(Rc::clone(&self.0)))
    }
  }

  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let finish_cnt = Rc::new(Cell::new(0));
  let srv_cnt = Rc::clone(&finish_cnt);
  let mut server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
      panic!("expected conn");
    };
    let abort = AbortSource::new();
    let mut open = DropOpen(srv_cnt);
    let err = server
      .serve_conn(*conn, None, &abort.token(), &mut open)
      .await
      .expect_err("truncated frame EOF must propagate primary transport error");
    assert!(
      !err.to_string().contains("finish failed on disconnect"),
      "finish error must not mask primary transport error: {err}"
    );
    assert!(
      matches!(
        &err,
        ServerError::Net(net) if matches!(net.as_ref(), NetError::UnexpectedEof)
      ),
      "expected UnexpectedEof primary error, got {err:?}"
    );
  };
  let client_task = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("replication", "database"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("login");
    client
      .query("START_REPLICATION SLOT s LOGICAL 0/0")
      .await
      .expect("start");
    assert_eq!(expect_tag(&mut client, b'W').await.tag(), b'W');
    // Partial frame followed by abrupt socket close triggers UnexpectedEof inside drain_repl_inbound.
    client.write(&[b'd', 0, 0]).await.expect("partial");
    drop(client);
    hio_exec::sleep(Duration::from_millis(20)).await;
  };
  hio::join(server_task, client_task).await;
  assert_eq!(finish_cnt.get(), 1);
}
