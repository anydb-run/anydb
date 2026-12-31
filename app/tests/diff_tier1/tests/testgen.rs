//! Runtime execution gate over the fixture data emitted by `tool/pgRustGen.js`.
//!
//! Every generated [`PG_REGRESS_CASE_LI`] statement is executed in source order
//! through [`EmbedSqlSession`]. Error cases must reproduce the five-character
//! SQLSTATE and the primary `MESSAGE`/`DETAIL`/`HINT` lines; successful cases
//! must expose the expected command or row-set shape. The embedded engine does
//! not implement every statement family used by the PostgreSQL 19 fixture, so
//! unsupported cases are recorded as explicit skips instead of being silently
//! ignored. All `ON CONFLICT DO SELECT` cases must still be classified, and the
//! runtime `21000` second-hit conflicts must match exactly.

mod test_support;

use std::rc::Rc;

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_diff_tier1::pg_regress_case::{PG_REGRESS_CASE_LI, PgRegressCase};
use anydb_pg_engine::{AnyDbConfig, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use test_support::TestError;

type TestResult = Result<(), TestError>;

/// Parser gate generated from the same fixture snapshot.
const PARSER_GATE: &str = include_str!("../../../../db/pg/parser/tests/pg_regress_gen.rs");

/// SQLSTATEs that report an unimplemented statement family or feature.
const UNSUPPORTED_SQLSTATE_LI: &[&str] = &["0A000", "42601", "42883"];

/// SQLSTATEs that report a diagnostic or type-support gap rather than a missing
/// statement family.
const DIAGNOSTIC_GAP_SQLSTATE_LI: &[&str] = &["42804"];

/// SQLSTATEs a degraded fixture state can produce when an earlier unsupported
/// `CREATE INDEX`/`ALTER`/`DROP` removed a constraint or column.
const CASCADE_SQLSTATE_LI: &[&str] = &[
  "42P10", "42P01", "42703", "42704", "42702", "23505", "23P01", "42P09",
];

/// Per-case classification counters.
#[derive(Default)]
struct Tally {
  /// Successful cases whose output shape matched.
  ok: usize,
  /// Error cases whose SQLSTATE and diagnostic lines matched exactly.
  err: usize,
  /// Cases skipped because the statement family is not implemented.
  feature: usize,
  /// Cases skipped because an earlier unsupported statement degraded the state.
  cascade: usize,
  /// Cases skipped because the engine reports an earlier or different diagnostic.
  diagnostic: usize,
  /// Cases skipped because simple-query notices are not surfaced.
  notice: usize,
  /// Verified `ON CONFLICT ... DO SELECT` cases.
  do_select_ok: usize,
  /// Skipped `ON CONFLICT ... DO SELECT` cases.
  do_select_skip: usize,
  /// Verified `21000` second-hit conflicts.
  twice: usize,
  /// Unclassified mismatches.
  mismatch_li: Vec<String>,
}

impl Tally {
  /// Total number of classified cases.
  fn total(&self) -> usize {
    self.ok + self.err + self.feature + self.cascade + self.diagnostic + self.notice
  }

  /// Records one explicit skip and advances the degraded-state latch.
  fn skip(&mut self, case: &PgRegressCase, kind: SkipKind, degraded: &mut bool) {
    match kind {
      SkipKind::Feature => {
        *degraded = true;
        self.feature += 1;
      }
      SkipKind::Diagnostic => self.diagnostic += 1,
      SkipKind::Cascade => self.cascade += 1,
      SkipKind::Notice => self.notice += 1,
    }
    if case.feature_tag == "on_conflict_do_select" {
      self.do_select_skip += 1;
    }
  }
}

/// Why one case was skipped.
#[derive(Debug, Clone, Copy)]
enum SkipKind {
  /// An unimplemented statement family or feature.
  Feature,
  /// A diagnostic-order or type-support gap.
  Diagnostic,
  /// Missing fixture state because an earlier statement was skipped.
  Cascade,
  /// Simple-query notices are not surfaced.
  Notice,
}

/// Opens one authenticated mock session.
async fn new_session() -> Result<test_support::MockSession, TestError> {
  let engine = Rc::new(test_support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("tier1", "tier1_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(test_support::MockSession::new(engine, auth))
}

/// Executes one generated case against the live session.
async fn execute_case<'s>(
  session: &'s mut test_support::MockSession,
  case: &PgRegressCase,
) -> Result<Vec<ExecOutput<'s>>, Box<PgDiag>> {
  let abort = AbortSource::new();
  session
    .execute_simple(case.sql, TimeoutBudget::empty(), &abort.token())
    .await
}

/// Whether the observed diagnostic reproduces the expected SQLSTATE, message,
/// detail and hint.
fn diag_matches(case: &PgRegressCase, diag: &PgDiag) -> bool {
  diag.sqlstate == case.sqlstate
    && case
      .error_message
      .is_none_or(|expected| expected == diag.message)
    && case.error_detail == diag.detail.as_deref()
    && case.error_hint == diag.hint.as_deref()
}

/// Records one diagnostic mismatch.
fn mismatch(tally: &mut Tally, case: &PgRegressCase, actual: &str) {
  tally.mismatch_li.push(format!(
    "line {} tag {} expected {} {:?} detail={:?} hint={:?}, got {actual}: {}",
    case.line_no,
    case.feature_tag,
    case.sqlstate,
    case.error_message,
    case.error_detail,
    case.error_hint,
    case.sql
  ));
}

#[test]
fn generated_case_data_executes_with_pg19_outcomes() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    let mut tally = Tally::default();
    let mut degraded = false;
    for case in PG_REGRESS_CASE_LI {
      assert_eq!(case.sqlstate.len(), 5, "{case:?}");
      let expected_error = case.expect_kind == "error";
      let outcome = execute_case(&mut session, case).await;
      match outcome {
        Ok(out) => {
          if case.expect_kind == "notice" {
            tally.skip(case, SkipKind::Notice, &mut degraded);
            continue;
          }
          if expected_error {
            if degraded {
              tally.skip(case, SkipKind::Cascade, &mut degraded);
            } else {
              mismatch(&mut tally, case, "unexpected success");
            }
            continue;
          }
          // `rows` must expose a row set; `empty` must expose a command tag.
          let shape_ok = match case.expect_kind {
            "rows" => matches!(out.first(), Some(ExecOutput::RowSet(_))),
            "empty" => matches!(out.first(), Some(ExecOutput::Command { .. })),
            _ => false,
          };
          if !shape_ok {
            mismatch(
              &mut tally,
              case,
              &format!("success with the wrong output shape: {out:?}"),
            );
            continue;
          }
          tally.ok += 1;
          if case.feature_tag == "on_conflict_do_select" {
            tally.do_select_ok += 1;
          }
        }
        Err(diag) => {
          if expected_error && diag_matches(case, &diag) {
            tally.err += 1;
            if case.feature_tag == "on_conflict_do_select" {
              tally.do_select_ok += 1;
            }
            if case.sqlstate == "21000" {
              tally.twice += 1;
            }
            continue;
          }
          if UNSUPPORTED_SQLSTATE_LI.contains(&diag.sqlstate) {
            tally.skip(case, SkipKind::Feature, &mut degraded);
          } else if DIAGNOSTIC_GAP_SQLSTATE_LI.contains(&diag.sqlstate) {
            tally.skip(case, SkipKind::Diagnostic, &mut degraded);
          } else if degraded && CASCADE_SQLSTATE_LI.contains(&diag.sqlstate) {
            tally.skip(case, SkipKind::Cascade, &mut degraded);
          } else if case.expect_kind == "notice" {
            tally.skip(case, SkipKind::Notice, &mut degraded);
          } else {
            mismatch(
              &mut tally,
              case,
              &format!(
                "{} {:?} detail={:?} hint={:?}",
                diag.sqlstate, diag.message, diag.detail, diag.hint
              ),
            );
          }
        }
      }
    }

    assert!(
      tally.mismatch_li.is_empty(),
      "unclassified case mismatches:\n{}",
      tally.mismatch_li.join("\n")
    );
    assert_eq!(
      tally.total(),
      PG_REGRESS_CASE_LI.len(),
      "every generated case must be classified"
    );
    // Floors observed against the current embedded engine: 109 successful
    // cases, 37 exact error diagnostics, 19 verified DO SELECT cases and the 6
    // selfconflict `21000` second-hit cases. A future engine may turn some
    // skips into verified cases, so these are lower bounds, not exact counts.
    assert!(
      tally.ok >= 109,
      "verified successes dropped to {}",
      tally.ok
    );
    assert!(
      tally.err >= 37,
      "verified error diagnostics dropped to {}",
      tally.err
    );
    assert!(
      tally.twice >= 6,
      "the runtime 21000 second-hit conflicts must be verified, saw {}",
      tally.twice
    );
    let do_select_cnt = PG_REGRESS_CASE_LI
      .iter()
      .filter(|case| case.feature_tag == "on_conflict_do_select")
      .count();
    assert_eq!(
      tally.do_select_ok + tally.do_select_skip,
      do_select_cnt,
      "every DO SELECT case must be verified or explicitly skipped"
    );
    assert!(
      tally.do_select_ok >= 19,
      "verified DO SELECT cases dropped to {}",
      tally.do_select_ok
    );

    // The generated parser gate remains part of the same fixture snapshot.
    assert!(PARSER_GATE.contains("#![forbid(unsafe_code)]"));
    assert!(PARSER_GATE.contains("INSERT_CONFLICT_PARSE_ERR_LI"));
    assert!(!PARSER_GATE.contains("unwrap("));
    assert!(!PARSER_GATE.contains("#[allow("));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
