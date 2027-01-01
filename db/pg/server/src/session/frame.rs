//! Frame dispatch portion of the active session state machine.

use anydb_base::SQLSTATE_PROGRAM_LIMIT_EXCEEDED;
use anydb_pg_proto::{BindValueList, SimpleStreamChunk, SimpleStreamStart};

use super::*;

const SCRATCH_VEC_HIGH_WATER: usize = 512;
const SCRATCH_VEC_LOW_WATER: usize = 64;

thread_local! {
  static BIND_SCRATCH: Cell<BindMessage<'static>> = Cell::new(BindMessage::default());
  static PARSE_SCRATCH: Cell<ParseMessage<'static>> = Cell::new(ParseMessage::default());
}

#[inline]
fn recycle_param_li<'src, 'dst>(sv: &mut BindValueList<'src>) -> BindValueList<'dst> {
  sv.clear();
  if !sv.spilled() {
    return BindValueList::default();
  }
  let mut vec = take(sv).into_vec();
  if vec.capacity() > SCRATCH_VEC_HIGH_WATER {
    vec.shrink_to(SCRATCH_VEC_LOW_WATER);
  }
  BindValueList::from_vec(vec.into_iter().map(|_| None).collect())
}

macro_rules! recycle_sv {
  ($field:expr) => {{
    $field.clear();
    if $field.spilled() {
      let mut vec = take(&mut $field).into_vec();
      if vec.capacity() > SCRATCH_VEC_HIGH_WATER {
        vec.shrink_to(SCRATCH_VEC_LOW_WATER);
      }
      vec.into()
    } else {
      take(&mut $field)
    }
  }};
}

/// Reuses `BindMessage` heap vector capacities across `Bind` frames with bounded trim.
struct BindScratchGuard<'a>(BindMessage<'a>);

impl BindScratchGuard<'_> {
  #[inline]
  fn take() -> Self {
    let mut b = BIND_SCRATCH.with(Cell::take);
    Self(BindMessage {
      portal: "",
      statement: "",
      param_format_li: take(&mut b.param_format_li),
      param_li: recycle_param_li(&mut b.param_li),
      result_format_li: take(&mut b.result_format_li),
    })
  }
}

impl Drop for BindScratchGuard<'_> {
  fn drop(&mut self) {
    let msg = BindMessage {
      portal: "",
      statement: "",
      param_format_li: recycle_sv!(self.0.param_format_li),
      param_li: recycle_param_li(&mut self.0.param_li),
      result_format_li: recycle_sv!(self.0.result_format_li),
    };
    BIND_SCRATCH.with(|c| c.set(msg));
  }
}

/// Reuses `ParseMessage` OID vector capacity across `Parse` frames with bounded trim.
struct ParseScratchGuard<'a>(ParseMessage<'a>);

impl ParseScratchGuard<'_> {
  #[inline]
  fn take() -> Self {
    let mut p = PARSE_SCRATCH.with(Cell::take);
    Self(ParseMessage {
      statement: "",
      query: "",
      param_oid_li: take(&mut p.param_oid_li),
    })
  }
}

impl Drop for ParseScratchGuard<'_> {
  fn drop(&mut self) {
    let msg = ParseMessage {
      statement: "",
      query: "",
      param_oid_li: recycle_sv!(self.0.param_oid_li),
    };
    PARSE_SCRATCH.with(|c| c.set(msg));
  }
}

#[cold]
fn unexpected_fe_diag() -> PgDiag {
  PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, "unexpected frontend message")
}

/// Outcome of serving one frame or a coalesced extended-protocol batch.
pub(super) enum BatchEnd {
  Done(Control),
  Eof,
  Abort,
  Deadline(TimeoutKind),
}

#[inline]
fn stash_buf(buf: &mut Vec<u8>, body: &[u8]) {
  buf.clear();
  buf.extend_from_slice(body);
}

#[inline]
fn take_tag_body(conn: &mut Conn, tag: u8) -> Result<StdResult<&[u8], PgDiag>> {
  let Some(frame) = conn.try_read_buffered_frame()? else {
    return Ok(Err(PgDiag::new(
      SQLSTATE_PROTOCOL_VIOLATION,
      "missing buffered frame",
    )));
  };
  if frame.tag != tag {
    return Ok(Err(unexpected_fe_diag()));
  }
  Ok(Ok(frame.body))
}

enum BindAction {
  Complete,
  Fallback(u8),
  Error(Box<PgDiag>),
}

enum ParseAction {
  Complete,
  CapErr,
  DecodeErr(Box<PgDiag>),
  ExecErr(Box<PgDiag>),
  Stop(Option<TimeoutKind>),
}

enum QueryAction {
  None,
  Fallback,
  DecodeErr(PgDiag),
  CopyIn(TimeoutBudget),
  BufferedDone(bool, bool, TimeoutBudget, AbortToken),
  StreamTail(TimeoutBudget, AbortToken, u32),
  ExecErr(Box<PgDiag>, u32),
  Stop(Option<TimeoutKind>),
}

enum FastFrame {
  Skip,
  Execute(LocalHipStr<'static>, u32),
  Describe(StatementOrPortal, LocalHipStr<'static>),
  Close(StatementOrPortal, LocalHipStr<'static>),
  Sync,
  Flush,
  Terminate,
  Fallback(u8),
  ParseErr(u8, PgDiag),
}

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Serves one frame and coalesces already-buffered extended-protocol frames.
  pub(super) async fn serve_wire_batch(&mut self) -> Result<BatchEnd> {
    loop {
      let (cur_tag, control) = self.serve_buffered_frame().await?;
      if !matches!(control, Control::Continue)
        || !matches!(cur_tag, b'P' | b'B' | b'D' | b'E' | b'C')
        || !self.mode.is_coalescing()
        || !self.conn.stream.has_buffered_input()
      {
        return Ok(BatchEnd::Done(control));
      }
      if self.conn.stream.has_complete_buffered_frame()? {
        continue;
      }
      match self.read_frame(false).await? {
        ReadOut::Frame => {}
        ReadOut::Eof => return Ok(BatchEnd::Eof),
        ReadOut::Abort => return Ok(BatchEnd::Abort),
        ReadOut::Deadline(kind) => return Ok(BatchEnd::Deadline(kind)),
      }
    }
  }

  /// Serves one already-buffered frame directly from `conn.stream` on hot paths.
  async fn serve_buffered_frame(&mut self) -> Result<(u8, Control)> {
    if !self.mode.skip_until_sync() && self.mode.copy_in_extended().is_none() {
      match self.conn.stream.peek_buffered_tag() {
        Some(b'B') => return self.serve_buffered_bind().await,
        Some(b'P') => return self.serve_buffered_parse().await,
        Some(b'Q') => return self.serve_buffered_query().await,
        _ => {}
      }
    }
    let Some((tag, fast)) = self.decode_buffered_fast()? else {
      return Ok((0, Control::Continue));
    };
    let control = match fast {
      FastFrame::Skip => return Ok((tag, Control::Continue)),
      FastFrame::Execute(p, n) => self.pipe_execute(p.as_str(), n).await?,
      FastFrame::Sync => self.do_sync().await?,
      FastFrame::Describe(t, n) => self.pipe_describe(t, n.as_str()).await?,
      FastFrame::Close(t, n) => pinned(|| self.do_close_frame(t, n.as_str())).await?,
      FastFrame::Flush => pinned(|| self.flush_frame()).await?,
      FastFrame::Terminate => Control::Close,
      FastFrame::ParseErr(t, diag) => pinned(|| self.fail_frame(t, diag)).await?,
      FastFrame::Fallback(t) => self.serve_frame(t).await?,
    };
    Ok((tag, self.finish_frame(control).await?))
  }

  fn decode_buffered_fast(&mut self) -> Result<Option<(u8, FastFrame)>> {
    let skip = self.mode.skip_until_sync();
    let copy_in = self.mode.copy_in_extended().is_some();
    let Self { conn, read_buf, .. } = self;
    let Some(frame) = conn.try_read_buffered_frame()? else {
      return Ok(None);
    };
    let tag = frame.tag;
    if skip && !matches!(tag, b'S' | b'H' | b'X') {
      return Ok(Some((tag, FastFrame::Skip)));
    }
    if !skip && (copy_in || !matches!(tag, b'E' | b'S' | b'D' | b'C' | b'H' | b'X')) {
      stash_buf(read_buf, frame.body);
      return Ok(Some((tag, FastFrame::Fallback(tag))));
    }
    let fast = match encode::parse_fe_body(tag, frame.body, AuthKind::Password) {
      Ok(FeMessage::Execute(e)) if !skip => {
        FastFrame::Execute(LocalHipStr::from(e.portal), e.max_row)
      }
      Ok(FeMessage::Describe(d)) if !skip => {
        FastFrame::Describe(d.target, LocalHipStr::from(d.name))
      }
      Ok(FeMessage::Close(c)) if !skip => FastFrame::Close(c.target, LocalHipStr::from(c.name)),
      Ok(FeMessage::Sync) => FastFrame::Sync,
      Ok(FeMessage::Flush) => FastFrame::Flush,
      Ok(FeMessage::Terminate) => FastFrame::Terminate,
      Ok(_) if skip => FastFrame::ParseErr(tag, unexpected_fe_diag()),
      Ok(_) => {
        stash_buf(read_buf, frame.body);
        FastFrame::Fallback(tag)
      }
      Err(err) => FastFrame::ParseErr(tag, err.diag()),
    };
    Ok(Some((tag, fast)))
  }

  #[inline]
  async fn open_pipeline(&mut self) -> Result<bool> {
    if let Control::Close = self.begin_pipeline().await? {
      return Ok(false);
    }
    self.mode.enter_pipeline();
    Ok(true)
  }

  #[inline]
  async fn pipe_execute(&mut self, portal: &str, max_row: u32) -> Result<Control> {
    if self.open_pipeline().await? {
      self.do_execute(portal, max_row).await
    } else {
      Ok(Control::Close)
    }
  }

  #[inline]
  async fn pipe_describe(&mut self, target: StatementOrPortal, name: &str) -> Result<Control> {
    if self.open_pipeline().await? {
      self.do_describe(target, name).await
    } else {
      Ok(Control::Close)
    }
  }

  async fn enter_buffered_pipeline(&mut self, tag: u8) -> Result<Option<(u8, Control)>> {
    if !self.open_pipeline().await? {
      let _ = self.conn.try_read_buffered_frame()?;
      return Ok(Some((tag, self.finish_frame(Control::Close).await?)));
    }
    if self.mode.skip_until_sync() {
      let _ = self.conn.try_read_buffered_frame()?;
      return Ok(Some((tag, self.finish_frame(Control::Continue).await?)));
    }
    Ok(None)
  }

  async fn serve_buffered_bind(&mut self) -> Result<(u8, Control)> {
    if let Some(early) = self.enter_buffered_pipeline(b'B').await? {
      return Ok(early);
    }
    let control = match self.run_buffered_bind().await? {
      BindAction::Complete => {
        encode::send_be(&mut self.conn, &BeMessage::BindComplete)?;
        Control::Continue
      }
      BindAction::Fallback(tag) => self.serve_frame(tag).await?,
      BindAction::Error(diag) => pinned(|| self.pipeline_error(diag)).await?,
    };
    Ok((b'B', self.finish_frame(control).await?))
  }

  async fn run_buffered_bind(&mut self) -> Result<BindAction> {
    let Self {
      conn,
      session,
      portals,
      pending_parse,
      read_buf,
      ..
    } = self;
    let body = match take_tag_body(conn, b'B')? {
      Ok(body) => body,
      Err(diag) => return Ok(BindAction::Error(Box::new(diag))),
    };
    let mut g = BindScratchGuard::take();
    if let Err(err) = encode::decode_bind_into(&mut g.0, body) {
      return Ok(BindAction::Error(Box::new(err.diag())));
    }
    if !pending_parse.is_empty() && pending_parse.contains(g.0.statement) {
      stash_buf(read_buf, body);
      return Ok(BindAction::Fallback(b'B'));
    }
    if let Err(diag) = portals.check_capacity(g.0.portal) {
      return Ok(BindAction::Error(diag));
    }
    let req = BindReq {
      portal: g.0.portal,
      stmt: g.0.statement,
      param_format_li: &g.0.param_format_li,
      param_val_li: &g.0.param_li,
      result_format_li: &g.0.result_format_li,
    };
    match session.bind(req).await {
      Ok(()) => {
        portals.set(g.0.portal, g.0.statement);
        Ok(BindAction::Complete)
      }
      Err(diag) => Ok(BindAction::Error(diag)),
    }
  }

  async fn serve_buffered_parse(&mut self) -> Result<(u8, Control)> {
    if let Some(early) = self.enter_buffered_pipeline(b'P').await? {
      return Ok(early);
    }
    let control = match self.run_buffered_parse().await? {
      ParseAction::Complete => {
        encode::send_be(&mut self.conn, &BeMessage::ParseComplete)?;
        Control::Continue
      }
      ParseAction::DecodeErr(diag) => pinned(|| self.fail_frame(b'P', *diag)).await?,
      ParseAction::CapErr => {
        let diag = PgDiag::new(
          SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
          "too many prepared statements in this session",
        );
        encode::send_error(&mut self.conn, &diag)?;
        self.mode.arm_skip();
        Control::Continue
      }
      ParseAction::ExecErr(diag) => {
        if self.shutdown_terminate().await? {
          Control::Close
        } else {
          self.rearm_cancel();
          pinned(|| self.pipeline_error(diag)).await?
        }
      }
      ParseAction::Stop(kind) => self.finish_buffered_stop(kind, true).await?,
    };
    Ok((b'P', self.finish_frame(control).await?))
  }

  async fn run_buffered_parse(&mut self) -> Result<ParseAction> {
    let Self {
      conn,
      session,
      prep,
      pending_parse,
      timeout,
      cancel,
      ..
    } = self;
    let body = match take_tag_body(conn, b'P')? {
      Ok(body) => body,
      Err(diag) => return Ok(ParseAction::DecodeErr(Box::new(diag))),
    };
    let mut g = ParseScratchGuard::take();
    if let Err(err) = encode::decode_parse_into(&mut g.0, body) {
      return Ok(ParseAction::DecodeErr(Box::new(err.diag())));
    }
    if !prep.contains_key(g.0.statement) && prep.len() >= PREP_CAP {
      return Ok(ParseAction::CapErr);
    }
    let budget = timeout.statement_budget_now();
    let abort = cancel.token.clone();
    let fut = session.parse(g.0.statement, g.0.query, &g.0.param_oid_li, budget, &abort);
    match timeout::race(fut, budget, &abort).await {
      timeout::Race::Done(Ok(())) => {
        prep_upsert(prep, g.0.statement, g.0.query, &g.0.param_oid_li);
        pending_parse.remove(g.0.statement);
        Ok(ParseAction::Complete)
      }
      timeout::Race::Done(Err(diag)) => Ok(ParseAction::ExecErr(diag)),
      timeout::Race::Abort => Ok(ParseAction::Stop(None)),
      timeout::Race::Timeout(kind) => Ok(ParseAction::Stop(Some(kind))),
    }
  }

  #[cold]
  async fn finish_buffered_stop(
    &mut self,
    kind: Option<TimeoutKind>,
    extended: bool,
  ) -> Result<Control> {
    if kind.is_none() && self.shutdown_terminate().await? {
      return Ok(Control::Close);
    }
    let diag = self.interrupt_execution(kind).await;
    if let Some(k) = kind {
      encode::send_diag(&mut self.conn, &diag, timeout::timeout_severity(k))?;
      if k.is_fatal() {
        return Ok(Control::Close);
      }
    } else {
      encode::send_error(&mut self.conn, &diag)?;
    }
    self.rearm_cancel();
    if extended {
      self.mode.arm_skip();
    }
    self.sync_txn();
    Ok(if extended {
      Control::Continue
    } else {
      Control::StopBatch
    })
  }

  #[cold]
  async fn send_buffered_query_err(&mut self, diag: PgDiag, char_base: u32) -> Result<bool> {
    if self.shutdown_terminate().await? {
      return Ok(true);
    }
    self.rearm_cancel();
    encode::send_error(&mut self.conn, &query::offset_diag(diag, char_base))?;
    Ok(false)
  }

  async fn serve_buffered_query(&mut self) -> Result<(u8, Control)> {
    if !self.conn.stream.has_complete_buffered_frame()? {
      return Ok((0, Control::Continue));
    }
    let sync = self.mode.take_sync();
    if sync.batch {
      self.finish_sync_batch(sync).await?;
    }
    let close = match self.run_buffered_query().await? {
      QueryAction::None => return Ok((0, Control::Continue)),
      QueryAction::Fallback => {
        let ctrl = self.serve_frame(b'Q').await?;
        return Ok((b'Q', self.finish_frame(ctrl).await?));
      }
      QueryAction::DecodeErr(diag) => {
        let ctrl = pinned(|| self.fail_frame(b'Q', diag)).await?;
        return Ok((b'Q', self.finish_frame(ctrl).await?));
      }
      QueryAction::Stop(kind) => matches!(
        self.finish_buffered_stop(kind, false).await?,
        Control::Close
      ),
      QueryAction::CopyIn(budget) => {
        self.mode.enter_copy_in(false);
        self.copy_budget = Some(budget);
        self.conn.flush().await?;
        self.refresh_timeout();
        self.sync_txn();
        return Ok((b'Q', self.finish_frame(Control::StopBatch).await?));
      }
      QueryAction::BufferedDone(guc, copy_out, budget, abort) => {
        let closed = copy_out
          && matches!(
            self.stream_copy_out(budget, &abort, false).await?,
            Control::Close
          );
        self.refresh_timeout();
        if !closed && guc {
          self.sync_guc_from_session()?;
        }
        closed
      }
      QueryAction::StreamTail(budget, abort, char_base) => {
        self
          .finish_buffered_stream(budget, &abort, char_base)
          .await?
      }
      QueryAction::ExecErr(diag, char_base) => {
        self.send_buffered_query_err(*diag, char_base).await?
      }
    };
    self.sync_txn();
    let control = if close {
      Control::Close
    } else {
      encode::send_ready(&mut self.conn, self.txn)?;
      Control::StopBatch
    };
    Ok((b'Q', self.finish_frame(control).await?))
  }

  #[cold]
  async fn finish_buffered_stream(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
    char_base: u32,
  ) -> Result<bool> {
    let stop_kind = loop {
      match timeout::race(self.session.next_simple_chunk(budget, abort), budget, abort).await {
        timeout::Race::Done(Ok(SimpleStreamChunk::Rows(r))) => {
          let s = encode::send_row_stream(&mut self.conn, &r).await;
          drop(r);
          if let Err(err) = s {
            self.session.abort_simple_stream().await;
            return Err(err);
          }
        }
        timeout::Race::Done(Ok(SimpleStreamChunk::End {
          row_li: r,
          cmd_tag: c,
        })) => {
          let s = encode::send_row_stream(&mut self.conn, &r)
            .await
            .and_then(|()| encode::send_command(&mut self.conn, &c));
          drop((r, c));
          s?;
          self.refresh_timeout();
          self.sync_guc_from_session()?;
          return Ok(false);
        }
        timeout::Race::Done(Err(diag)) => {
          self.session.abort_simple_stream().await;
          return self.send_buffered_query_err(*diag, char_base).await;
        }
        timeout::Race::Abort => break None,
        timeout::Race::Timeout(k) => break Some(k),
      }
    };
    self.session.abort_simple_stream().await;
    Ok(matches!(
      self.finish_buffered_stop(stop_kind, false).await?,
      Control::Close
    ))
  }

  /// Borrows a buffered `Query` frame straight from `conn.stream` on single statements.
  async fn run_buffered_query(&mut self) -> Result<QueryAction> {
    let Self {
      conn,
      session,
      repl,
      timeout,
      cancel,
      read_buf,
      txn,
      ..
    } = self;
    let Some(frame) = conn.try_read_buffered_frame()? else {
      return Ok(QueryAction::None);
    };
    let query = match (
      frame.tag,
      encode::parse_fe_body(frame.tag, frame.body, AuthKind::Password),
    ) {
      (b'Q', Ok(FeMessage::Query { query })) => query,
      (b'Q', Err(err)) => return Ok(QueryAction::DecodeErr(err.diag())),
      _ => {
        stash_buf(read_buf, frame.body);
        return Ok(QueryAction::Fallback);
      }
    };
    let mut split = query::SimpleSplitter::new(query);
    let first = match split.next_fragment() {
      Ok(Some(frag))
        if split.next_fragment().is_ok_and(|s| s.is_none())
          && !(repl.is_some() && R::is_repl_cmd(frag.text))
          && guc::detect_guc_cmd(frag.text).is_none()
          && !(text::is_set_local(frag.text)
            && session.txn_status() == TransactionStatus::Idle)
          && !(query::set_transaction_snapshot(frag.text).is_some()
            && *txn == TransactionStatus::Idle) =>
      {
        frag
      }
      _ => {
        stash_buf(read_buf, frame.body);
        return Ok(QueryAction::Fallback);
      }
    };
    let (sql, char_base) = (first.text, first.char_base);
    let mut syncs_guc = text::contains_set_config(sql);
    let budget = timeout.statement_budget_now();
    let abort = cancel.token.clone();
    match timeout::race(
      session.execute_simple_stream_flat(sql, budget, &abort),
      budget,
      &abort,
    )
    .await
    {
      timeout::Race::Done(Ok(SimpleStreamStart::Buffered(out_li))) => {
        let mut copy_out = false;
        for out in &out_li {
          syncs_guc |= output_syncs_guc(out);
          encode::send_output(conn, out).await?;
          if let ExecOutput::CopyIn { .. } = out {
            return Ok(QueryAction::CopyIn(budget));
          }
          copy_out |= matches!(out, ExecOutput::CopyOut(_));
        }
        drop(out_li);
        Ok(QueryAction::BufferedDone(
          syncs_guc, copy_out, budget, abort,
        ))
      }
      timeout::Race::Done(Ok(SimpleStreamStart::Streaming {
        col_li,
        first_row_li,
      })) => {
        let s1 = encode::send_row_description(conn, &col_li);
        drop(col_li);
        let s2 = match s1 {
          Ok(()) => encode::send_row_stream(conn, &first_row_li).await,
          Err(e) => Err(e),
        };
        drop(first_row_li);
        if let Err(err) = s2 {
          session.abort_simple_stream().await;
          return Err(err);
        }
        Ok(QueryAction::StreamTail(budget, abort, char_base))
      }
      timeout::Race::Done(Err(diag)) => Ok(QueryAction::ExecErr(diag, char_base)),
      timeout::Race::Abort => Ok(QueryAction::Stop(None)),
      timeout::Race::Timeout(kind) => Ok(QueryAction::Stop(Some(kind))),
    }
  }

  /// Dispatches one copied frame currently stored in `read_buf` without outer `Box::pin`.
  pub(super) async fn serve_frame(&mut self, tag: u8) -> Result<Control> {
    let payload = take(&mut self.read_buf);
    let outcome = self.dispatch_frame_bytes(tag, &payload).await;
    self.read_buf = payload;
    outcome
  }

  async fn finish_frame(&mut self, control: Control) -> Result<Control> {
    let notified = self.send_notification_li()?;
    let coalesce = self.mode.is_coalescing()
      && self.conn.stream.pending_out() < RESULT_FLUSH_BYTES
      && self.conn.stream.buffered_in() >= 5;
    if notified || !coalesce {
      let flush_start = now_instant();
      self.conn.flush().await?;
      if let Some(kind) = self.session.last_point_kind() {
        record_point_stage(kind, PointStage::WireFlush, elapsed_micros(flush_start));
      }
    }
    Ok(control)
  }

  /// Parses and dispatches one frontend frame without reallocating `read_buf`.
  pub(super) async fn handle_frame_bytes(&mut self, tag: u8, payload: &[u8]) -> Result<Control> {
    self.dispatch_frame_bytes(tag, payload).await
  }

  async fn dispatch_frame_bytes(&mut self, tag: u8, payload: &[u8]) -> Result<Control> {
    if self.mode.copy_in_extended().is_none() && !self.mode.skip_until_sync() {
      match tag {
        b'P' => {
          let mut g = ParseScratchGuard::take();
          return match encode::decode_parse_into(&mut g.0, payload) {
            Err(e) => pinned(|| self.fail_frame(tag, e.diag())).await,
            Ok(()) if !self.open_pipeline().await? => Ok(Control::Close),
            Ok(()) => {
              self
                .do_parse(g.0.statement, g.0.query, &g.0.param_oid_li)
                .await
            }
          };
        }
        b'B' => {
          let mut g = BindScratchGuard::take();
          return match encode::decode_bind_into(&mut g.0, payload) {
            Err(e) => pinned(|| self.fail_frame(tag, e.diag())).await,
            Ok(()) if !self.open_pipeline().await? => Ok(Control::Close),
            Ok(()) => {
              self
                .do_bind(
                  g.0.portal,
                  g.0.statement,
                  &g.0.param_format_li,
                  &g.0.param_li,
                  &g.0.result_format_li,
                )
                .await
            }
          };
        }
        _ => {}
      }
    }
    match encode::parse_fe_body(tag, payload, AuthKind::Password) {
      Ok(message) => self.dispatch_fe_message(message).await,
      Err(err) => pinned(|| self.fail_frame(tag, err.diag())).await,
    }
  }

  async fn dispatch_fe_message<'a>(&mut self, message: FeMessage<'a>) -> Result<Control> {
    if self.mode.copy_in_extended().is_some() {
      return pinned(|| self.handle_copy_in_frame(message)).await;
    }
    if self.mode.skip_until_sync() {
      return match message {
        FeMessage::Sync => self.do_sync().await,
        FeMessage::Terminate => Ok(Control::Close),
        FeMessage::Flush => pinned(|| self.flush_frame()).await,
        _ => Ok(Control::Continue),
      };
    }
    match message {
      FeMessage::Query { query } => pinned(|| self.simple_query(query)).await,
      FeMessage::Describe(d) => self.pipe_describe(d.target, d.name).await,
      FeMessage::Execute(e) => self.pipe_execute(e.portal, e.max_row).await,
      FeMessage::Close(c) => pinned(|| self.do_close_frame(c.target, c.name)).await,
      FeMessage::Sync => self.do_sync().await,
      FeMessage::Flush => pinned(|| self.flush_frame()).await,
      FeMessage::Terminate => Ok(Control::Close),
      _ => pinned(|| self.fail_to_sync(unexpected_fe_diag())).await,
    }
  }

  #[cold]
  async fn flush_frame(&mut self) -> Result<Control> {
    self.conn.flush().await?;
    Ok(Control::Continue)
  }

  #[cold]
  async fn do_close_frame(&mut self, target: StatementOrPortal, name: &str) -> Result<Control> {
    if self.open_pipeline().await? {
      self.do_close(target, name).await
    } else {
      Ok(Control::Close)
    }
  }

  /// Reports a frame failure with the recovery its protocol mode requires.
  pub(super) async fn fail_frame(&mut self, tag: u8, diag: PgDiag) -> Result<Control> {
    if self.mode.is_idle() && tag == b'Q' {
      if self.txn != TransactionStatus::Idle {
        self.mark_failed().await;
      }
      encode::send_error(&mut self.conn, &diag)?;
      self.sync_txn();
      encode::send_ready(&mut self.conn, self.txn)?;
      Ok(Control::StopBatch)
    } else {
      self.fail_to_sync(diag).await
    }
  }

  async fn fail_to_sync(&mut self, diag: PgDiag) -> Result<Control> {
    encode::send_error(&mut self.conn, &diag)?;
    if self.txn != TransactionStatus::Idle {
      self.mark_failed().await;
    }
    self.mode.arm_skip();
    Ok(Control::StopBatch)
  }
}
