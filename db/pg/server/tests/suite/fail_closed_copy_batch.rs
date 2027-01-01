//! Regression tests for `COPY` 08007 preservation / tag formatting and
//! truncated `FlatRowBatch` fail-closed handling.

use std::{borrow::Cow, io::ErrorKind, time::Duration};

use anydb_base::{Oid, SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN, TimeoutBudget, TimeoutCfg};
use anydb_pg_proto::{
  BindReq, CopyOutStep, ExecOutput, FeMessage, FieldDescription, FlatRowBatch, FormatCode,
  GucDelta, NotificationItem, PgResult, SqlSessionSpi, StmtDescription, TransactionStatus,
  pg_error,
};
use anydb_pg_server::{Incoming, Server, SessionOpenSpi};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::SqlType;
use hio_sync::{AbortSource, AbortToken};
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::MockRepl,
  session::MockSession,
  wire::{
    bind_frame, error_response, execute_frame, expect_command, expect_ready, expect_tag,
    frame_timeout, parse_frame, sync_frame,
  },
};

use crate::support;

#[hio::test]
async fn copy_in_finish_formats_row_count_and_preserves_08007_on_copy_fail_and_unexpected() {
  struct CopyCommitSession {
    inner: MockSession,
    row_cnt: u64,
    abort_08007: bool,
  }

  impl SqlSessionSpi for CopyCommitSession {
    fn txn_status(&self) -> TransactionStatus {
      self.inner.txn_status()
    }
    fn can_dehydrate(&self) -> bool {
      self.inner.can_dehydrate()
    }
    fn is_terminated(&self) -> bool {
      self.inner.is_terminated()
    }
    fn set_backend_pid(&mut self, pid: u32) {
      self.inner.set_backend_pid(pid);
    }
    fn set_foreign_key_checks(&mut self, enabled: bool) {
      self.inner.set_foreign_key_checks(enabled);
    }
    async fn execute_simple<'s>(
      &'s mut self,
      sql: &str,
      timeout: TimeoutBudget,
      abort: &AbortToken,
    ) -> PgResult<Vec<ExecOutput<'s>>> {
      self.inner.execute_simple(sql, timeout, abort).await
    }
    async fn begin_simple_batch(&mut self, t: TimeoutBudget, a: &AbortToken) -> PgResult<()> {
      self.inner.begin_simple_batch(t, a).await
    }
    async fn end_simple_batch(&mut self, commit: bool) -> PgResult<()> {
      self.inner.end_simple_batch(commit).await
    }
    async fn sync(&mut self, commit: bool) -> PgResult<()> {
      self.inner.sync(commit).await
    }
    async fn parse(
      &mut self,
      n: &str,
      s: &str,
      o: &[Oid],
      t: TimeoutBudget,
      a: &AbortToken,
    ) -> PgResult<()> {
      self.inner.parse(n, s, o, t, a).await
    }
    async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
      self.inner.bind(req).await
    }
    async fn describe_stmt<'s>(&'s self, stmt: &str) -> PgResult<StmtDescription<'s>> {
      self.inner.describe_stmt(stmt).await
    }
    async fn describe_portal<'s>(&'s self, portal: &str) -> PgResult<Vec<FieldDescription<'s>>> {
      self.inner.describe_portal(portal).await
    }
    async fn execute_portal<'s>(
      &'s mut self,
      p: &str,
      m: u32,
      t: TimeoutBudget,
      a: &AbortToken,
    ) -> PgResult<ExecOutput<'s>> {
      self.inner.execute_portal(p, m, t, a).await
    }
    async fn next_copy_out(&mut self, t: TimeoutBudget, a: &AbortToken) -> PgResult<CopyOutStep> {
      self.inner.next_copy_out(t, a).await
    }
    async fn copy_in_data(&mut self, d: &[u8], t: TimeoutBudget, a: &AbortToken) -> PgResult<()> {
      self.inner.copy_in_data(d, t, a).await
    }
    async fn copy_in_finish(&mut self, _t: TimeoutBudget, _a: &AbortToken) -> PgResult<u64> {
      Ok(self.row_cnt)
    }
    async fn copy_in_abort(&mut self) -> PgResult<()> {
      if self.abort_08007 {
        return Err(pg_error(
          SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN,
          "commit outcome unknown",
        ));
      }
      Ok(())
    }
    async fn wait_notification(&mut self, abort: &AbortToken) {
      self.inner.wait_notification(abort).await;
    }
    fn take_notification_li(&mut self) -> Vec<NotificationItem> {
      self.inner.take_notification_li()
    }
    fn has_listen(&self) -> bool {
      self.inner.has_listen()
    }
    async fn close_stmt(&mut self, stmt: &str) -> PgResult<()> {
      self.inner.close_stmt(stmt).await
    }
    async fn close_portal(&mut self, portal: &str) -> PgResult<()> {
      self.inner.close_portal(portal).await
    }
    async fn set_guc(&mut self, key: &str, val: &str) -> PgResult<()> {
      self.inner.set_guc(key, val).await
    }
    fn get_guc(&self, key: &str) -> Option<Cow<'_, str>> {
      self.inner.get_guc(key)
    }
    fn timeout_cfg(&self) -> TimeoutCfg {
      self.inner.timeout_cfg()
    }
    async fn abort_and_rollback(&mut self) -> PgResult<()> {
      self.inner.abort_and_rollback().await
    }
    async fn mark_failed(&mut self) -> PgResult<()> {
      self.inner.mark_failed().await
    }
    fn guc_delta(&self) -> GucDelta {
      self.inner.guc_delta()
    }
    async fn restore_guc_delta(&mut self, delta: &GucDelta) -> PgResult<()> {
      self.inner.restore_guc_delta(delta).await
    }
  }

  struct CopyCommitOpen {
    row_cnt: u64,
    abort_08007: bool,
  }

  impl SessionOpenSpi for CopyCommitOpen {
    type Session = CopyCommitSession;
    type Repl = MockRepl;

    async fn open_session(&self, _: &SessionIdentity, _: bool) -> PgResult<Self::Session> {
      Ok(CopyCommitSession {
        inner: MockSession::new(),
        row_cnt: self.row_cnt,
        abort_08007: self.abort_08007,
      })
    }

    async fn open_repl(&self, _: &SessionIdentity) -> PgResult<Self::Repl> {
      Ok(MockRepl)
    }
  }

  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let mut server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
      panic!("expected conn");
    };
    let abort = AbortSource::new();
    let mut open = CopyCommitOpen {
      row_cnt: 42,
      abort_08007: true,
    };
    server
      .serve_conn(*conn, None, &abort.token(), &mut open)
      .await
      .expect("serve");
  };
  let client_task = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    // 1. CopyDone formats row count cleanly.
    client.query("COPY t FROM STDIN").await.expect("copy");
    assert_eq!(expect_tag(&mut client, b'G').await.tag(), b'G');
    client.send(&FeMessage::CopyDone).await.expect("done");
    assert_eq!(expect_command(&mut client).await, "COPY 42");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // 2. CopyFail preserves 08007 when copy_in_abort fails at commit boundary.
    client.query("COPY t FROM STDIN").await.expect("copy");
    assert_eq!(expect_tag(&mut client, b'G').await.tag(), b'G');
    client
      .send(&FeMessage::CopyFail { message: "abort" })
      .await
      .expect("fail");
    let err = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&err).sqlstate.as_str(), "08007");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // 3. Unexpected frame during COPY FROM STDIN preserves 08007 from copy_in_abort.
    client.query("COPY t FROM STDIN").await.expect("copy");
    assert_eq!(expect_tag(&mut client, b'G').await.tag(), b'G');
    client.query("SELECT 1").await.expect("unexpected query");
    let err = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&err).sqlstate.as_str(), "08007");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("term");
  };
  hio::join(server_task, client_task).await;
}

#[hio::test]
async fn truncated_flat_row_batch_errors_without_command_complete_or_portal_suspended() {
  struct TruncatedFlatSession {
    inner: MockSession,
    flat_buf: Vec<u8>,
    flat_span_li: Vec<(u32, u32)>,
  }

  impl TruncatedFlatSession {
    fn truncated_batch(&self) -> ExecOutput<'_> {
      // Declares 2 rows, 1 column, but provides only 1 span entry so row_spans(1) is None.
      ExecOutput::FlatRowSet(FlatRowBatch {
        col_li: vec![FieldDescription::new("v", SqlType::Text, FormatCode::Text)],
        flat_buf: &self.flat_buf,
        flat_span_li: &self.flat_span_li,
        row_cnt: 2,
        col_cnt: 1,
        cmd_tag: Cow::Borrowed("SELECT 2"),
        suspended: true,
      })
    }
  }

  impl SqlSessionSpi for TruncatedFlatSession {
    fn txn_status(&self) -> TransactionStatus {
      self.inner.txn_status()
    }
    fn can_dehydrate(&self) -> bool {
      self.inner.can_dehydrate()
    }
    fn is_terminated(&self) -> bool {
      self.inner.is_terminated()
    }
    fn set_backend_pid(&mut self, pid: u32) {
      self.inner.set_backend_pid(pid);
    }
    fn set_foreign_key_checks(&mut self, enabled: bool) {
      self.inner.set_foreign_key_checks(enabled);
    }
    async fn execute_simple<'s>(
      &'s mut self,
      _sql: &str,
      _timeout: TimeoutBudget,
      _abort: &AbortToken,
    ) -> PgResult<Vec<ExecOutput<'s>>> {
      Ok(vec![self.truncated_batch()])
    }
    async fn begin_simple_batch(&mut self, t: TimeoutBudget, a: &AbortToken) -> PgResult<()> {
      self.inner.begin_simple_batch(t, a).await
    }
    async fn end_simple_batch(&mut self, commit: bool) -> PgResult<()> {
      self.inner.end_simple_batch(commit).await
    }
    async fn sync(&mut self, commit: bool) -> PgResult<()> {
      self.inner.sync(commit).await
    }
    async fn parse(
      &mut self,
      n: &str,
      s: &str,
      o: &[Oid],
      t: TimeoutBudget,
      a: &AbortToken,
    ) -> PgResult<()> {
      self.inner.parse(n, s, o, t, a).await
    }
    async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
      self.inner.bind(req).await
    }
    async fn describe_stmt<'s>(&'s self, stmt: &str) -> PgResult<StmtDescription<'s>> {
      self.inner.describe_stmt(stmt).await
    }
    async fn describe_portal<'s>(&'s self, portal: &str) -> PgResult<Vec<FieldDescription<'s>>> {
      self.inner.describe_portal(portal).await
    }
    async fn execute_portal<'s>(
      &'s mut self,
      _p: &str,
      _m: u32,
      _t: TimeoutBudget,
      _a: &AbortToken,
    ) -> PgResult<ExecOutput<'s>> {
      Ok(self.truncated_batch())
    }
    async fn next_copy_out(&mut self, t: TimeoutBudget, a: &AbortToken) -> PgResult<CopyOutStep> {
      self.inner.next_copy_out(t, a).await
    }
    async fn copy_in_data(&mut self, d: &[u8], t: TimeoutBudget, a: &AbortToken) -> PgResult<()> {
      self.inner.copy_in_data(d, t, a).await
    }
    async fn copy_in_finish(&mut self, t: TimeoutBudget, a: &AbortToken) -> PgResult<u64> {
      self.inner.copy_in_finish(t, a).await
    }
    async fn copy_in_abort(&mut self) -> PgResult<()> {
      self.inner.copy_in_abort().await
    }
    async fn wait_notification(&mut self, abort: &AbortToken) {
      self.inner.wait_notification(abort).await;
    }
    fn take_notification_li(&mut self) -> Vec<NotificationItem> {
      self.inner.take_notification_li()
    }
    fn has_listen(&self) -> bool {
      self.inner.has_listen()
    }
    async fn close_stmt(&mut self, stmt: &str) -> PgResult<()> {
      self.inner.close_stmt(stmt).await
    }
    async fn close_portal(&mut self, portal: &str) -> PgResult<()> {
      self.inner.close_portal(portal).await
    }
    async fn set_guc(&mut self, key: &str, val: &str) -> PgResult<()> {
      self.inner.set_guc(key, val).await
    }
    fn get_guc(&self, key: &str) -> Option<Cow<'_, str>> {
      self.inner.get_guc(key)
    }
    fn timeout_cfg(&self) -> TimeoutCfg {
      self.inner.timeout_cfg()
    }
    async fn abort_and_rollback(&mut self) -> PgResult<()> {
      self.inner.abort_and_rollback().await
    }
    async fn mark_failed(&mut self) -> PgResult<()> {
      self.inner.mark_failed().await
    }
    fn guc_delta(&self) -> GucDelta {
      self.inner.guc_delta()
    }
    async fn restore_guc_delta(&mut self, delta: &GucDelta) -> PgResult<()> {
      self.inner.restore_guc_delta(delta).await
    }
  }

  struct TruncatedOpen;

  impl SessionOpenSpi for TruncatedOpen {
    type Session = TruncatedFlatSession;
    type Repl = MockRepl;

    async fn open_session(&self, _: &SessionIdentity, _: bool) -> PgResult<Self::Session> {
      Ok(TruncatedFlatSession {
        inner: MockSession::new(),
        flat_buf: b"row0".to_vec(),
        flat_span_li: vec![(0, 4)],
      })
    }

    async fn open_repl(&self, _: &SessionIdentity) -> PgResult<Self::Repl> {
      Ok(MockRepl)
    }
  }

  // Case 1: Simple query hitting encode::send_flat_row_stream.
  {
    let config = cfg(false);
    let listener = bind(&config, None).expect("bind");
    let addr = listener.tcp_addr().expect("addr");
    let mut server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
    let server_task = async move {
      let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
        panic!("expected conn");
      };
      let abort = AbortSource::new();
      let mut open = TruncatedOpen;
      let err = server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .expect_err("truncated FlatRowBatch must fail closed");
      assert!(err.to_string().contains("flat row batch"), "{err}");
    };
    let client_task = async move {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .login(USER, PASSWORD, 0x0003_0000)
        .await
        .expect("login");
      client.query("SELECT 1").await.expect("query");
      loop {
        match frame_timeout(&mut client, Duration::from_secs(2)).await {
          Ok(frame) => {
            assert!(
              !matches!(frame.tag(), b'C' | b's' | b'Z'),
              "must not emit CommandComplete/PortalSuspended/Ready on truncated batch, got {:?}",
              frame.tag() as char
            );
          }
          Err(err) => {
            assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
            break;
          }
        }
      }
    };
    hio::join(server_task, client_task).await;
  }

  // Case 2: Extended query hitting do_execute FlatRowSet fast path.
  {
    let config = cfg(false);
    let listener = bind(&config, None).expect("bind");
    let addr = listener.tcp_addr().expect("addr");
    let mut server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
    let server_task = async move {
      let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
        panic!("expected conn");
      };
      let abort = AbortSource::new();
      let mut open = TruncatedOpen;
      let err = server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .expect_err("truncated FlatRowBatch in extended Execute must fail closed");
      assert!(err.to_string().contains("flat row batch"), "{err}");
    };
    let client_task = async move {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .login(USER, PASSWORD, 0x0003_0000)
        .await
        .expect("login");
      let mut batch = parse_frame("s", "SELECT 1", &[]);
      batch.extend_from_slice(&bind_frame("p", "s"));
      batch.extend_from_slice(&execute_frame("p", 0));
      batch.extend_from_slice(&sync_frame());
      client.write(&batch).await.expect("extended batch");
      loop {
        match frame_timeout(&mut client, Duration::from_secs(2)).await {
          Ok(frame) => {
            assert!(
              !matches!(frame.tag(), b'C' | b's' | b'Z'),
              "must not emit CommandComplete/PortalSuspended/Ready on truncated batch, got {:?}",
              frame.tag() as char
            );
          }
          Err(err) => {
            assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
            break;
          }
        }
      }
    };
    hio::join(server_task, client_task).await;
  }
}
