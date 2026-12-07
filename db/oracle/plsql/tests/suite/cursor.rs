use anydb_base::OwnedDatum;
use anydb_oracle_plsql::{RunOutcome, compile_block, run_block};
use anydb_sql_vm::CallCfg;

use crate::support::{MockHost, block_on, row, text};

fn run(src: &str, row_li: Vec<Vec<OwnedDatum>>) -> (RunOutcome, MockHost) {
  let compiled = compile_block(src).expect("block compiles");
  let mut host = MockHost::new();
  host.set_row_li("FROM t", row_li);
  let outcome =
    block_on(run_block(&compiled, &mut host, CallCfg::default())).expect("block executes");
  (outcome, host)
}

fn val(outcome: &RunOutcome, name: &str) -> String {
  text(outcome.value(name).expect("captured variable"))
}

#[test]
fn explicit_cursor_fetch_rowcount_and_isopen() {
  let (outcome, _host) = run(
    "DECLARE
       CURSOR c IS SELECT id FROM t;
       v NUMBER;
       cnt NUMBER := 0;
       rc NUMBER := 0;
       opened BOOLEAN;
       closed BOOLEAN;
       before BOOLEAN;
     BEGIN
       before := c%ISOPEN;
       OPEN c;
       opened := c%ISOPEN;
       LOOP
         FETCH c INTO v;
         EXIT WHEN c%NOTFOUND;
         cnt := cnt + 1;
         rc := c%ROWCOUNT;
       END LOOP;
       CLOSE c;
       closed := c%ISOPEN;
     END;",
    vec![row(10), row(20), row(30)],
  );
  assert_eq!(val(&outcome, "CNT"), "3");
  assert_eq!(val(&outcome, "RC"), "3");
  assert_eq!(val(&outcome, "BEFORE"), "false");
  assert_eq!(val(&outcome, "OPENED"), "true");
  assert_eq!(val(&outcome, "CLOSED"), "false");
}

#[test]
fn cursor_for_loop_reads_record_fields() {
  let compiled = compile_block(
    "DECLARE
       CURSOR c IS SELECT id FROM t;
       sum NUMBER := 0;
     BEGIN
       FOR rec IN c LOOP
         sum := sum + rec.ID;
       END LOOP;
     END;",
  )
  .expect("block compiles");
  let mut host = MockHost::new();
  host.queue_cursor(vec![row(1), row(2), row(3)]);
  let outcome =
    block_on(run_block(&compiled, &mut host, CallCfg::default())).expect("block executes");
  assert_eq!(val(&outcome, "SUM"), "6");
}

#[test]
fn implicit_cursor_for_loop() {
  let (outcome, _host) = run(
    "DECLARE sum NUMBER := 0;
     BEGIN
       FOR rec IN (SELECT id FROM t) LOOP
         sum := sum + rec.ID;
       END LOOP;
     END;",
    vec![row(4), row(5)],
  );
  assert_eq!(val(&outcome, "SUM"), "9");
}

#[test]
fn bulk_collect_select_exposes_count_and_elements() {
  let (outcome, _host) = run(
    "DECLARE coll NUMBER; n NUMBER; second NUMBER;
     BEGIN
       SELECT id BULK COLLECT INTO coll FROM t;
       n := coll.COUNT;
       second := coll(2);
     END;",
    vec![row(4), row(5), row(6)],
  );
  assert_eq!(val(&outcome, "N"), "3");
  assert_eq!(val(&outcome, "SECOND"), "5");
}

#[test]
fn bulk_collect_fetch_honours_limit() {
  let (outcome, _host) = run(
    "DECLARE
       CURSOR c IS SELECT id FROM t;
       coll NUMBER;
       n NUMBER;
     BEGIN
       OPEN c;
       FETCH c BULK COLLECT INTO coll LIMIT 2;
       n := coll.COUNT;
       CLOSE c;
     END;",
    vec![row(7), row(8), row(9)],
  );
  assert_eq!(val(&outcome, "N"), "2");
}

#[test]
fn sql_isopen_is_always_false_for_implicit_cursors() {
  let (outcome, _host) = run(
    "DECLARE v BOOLEAN;
     BEGIN
       v := SQL%ISOPEN;
     END;",
    Vec::new(),
  );
  assert_eq!(val(&outcome, "V"), "false");
}
