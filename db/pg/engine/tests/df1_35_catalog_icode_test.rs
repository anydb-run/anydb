//! Regression coverage for `DF1_35`, `UR2_21`, and `UR2_26`:
//! - Round-trip persistence of `icode`-encoded catalog objects across cold node reloads
//!   (range/list/hash partitions, decimal bounds, RLS policies, sequences, views,
//!   enums, altered defaults, triggers, publications, subscriptions, ACLs, and
//!   explicit-transaction / autocommit `LANGUAGE C` functions).

use hio_sync::AbortSource;
#[cfg(feature = "pg_abi")]
#[path = "../../../../plugin/pg_abi/tests/fixture_path/mod.rs"]
pub mod fixture_path;

use core::str::from_utf8;
use std::rc::Rc;

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;

mod support;
use support::SimEngine;

type TestResult = Result<(), String>;

async fn exec_rows(
  sess: &mut EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, String> {
  let abort = AbortSource::new();
  let mut out = sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{sql} failed: {} ({})", diag.message, diag.sqlstate))?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(Vec::new());
  };
  batch
    .row_li
    .into_iter()
    .map(|row| {
      row
        .iter()
        .map(|cell| {
          cell
            .map(|raw| {
              from_utf8(raw)
                .map(str::to_owned)
                .map_err(|e| format!("utf8 cell: {e}"))
            })
            .transpose()
        })
        .collect::<Result<Vec<Option<String>>, String>>()
    })
    .collect()
}

async fn exec_ok(
  sess: &mut EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
  sql: &str,
) -> TestResult {
  exec_rows(sess, sql).await.map(|_| ())
}

fn cell_text(rows: &[Vec<Option<String>>], row: usize, col: usize) -> Result<&str, String> {
  rows
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(Option::as_deref)
    .ok_or_else(|| format!("missing cell ({row}, {col})"))
}

#[test]
fn catalog_store_icode_roundtrip_across_cold_reload() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed("df1_35_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| format!("seed: {e:?}"))?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec_ok(
      &mut sess,
      r#"
      CREATE ROLE reader LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
      CREATE SEQUENCE item_seq START WITH 10 INCREMENT BY 2;
      CREATE TABLE parent_num (k numeric(10,2) PRIMARY KEY) PARTITION BY RANGE (k);
      CREATE TABLE parent_num_p1 PARTITION OF parent_num FOR VALUES FROM (0.00) TO (100.50);
      CREATE TABLE parent_num_def PARTITION OF parent_num DEFAULT;
      CREATE TABLE child_items (
        id int8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        tag text,
        state mood DEFAULT 'ok',
        seq_val int8 DEFAULT nextval('item_seq')
      );
      ALTER TABLE child_items ENABLE ROW LEVEL SECURITY;
      CREATE POLICY child_rls ON child_items FOR SELECT TO reader USING (id > 0 AND NOT (tag = 'hidden'));
      CREATE VIEW child_v AS SELECT id, state FROM child_items;
      ALTER TABLE child_items ADD COLUMN extra text DEFAULT 'v1';
      CREATE FUNCTION child_trg_fn() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        NEW.extra := COALESCE(NEW.extra, 'v1') || '_trg';
        RETURN NEW;
      END;
      $$;
      CREATE TRIGGER child_trg BEFORE INSERT ON child_items FOR EACH ROW EXECUTE FUNCTION child_trg_fn();
      CREATE PUBLICATION df1_35_pub FOR TABLE child_items;
      CREATE SUBSCRIPTION df1_35_sub CONNECTION 'host=127.0.0.1' PUBLICATION df1_35_pub;
      GRANT SELECT ON child_items TO reader WITH GRANT OPTION;
      GRANT USAGE ON SEQUENCE item_seq TO reader;
      GRANT USAGE ON TYPE mood TO reader;
      "#,
    )
    .await?;

    let reloaded = Rc::new(engine.clone_node(&cfg).map_err(|e| e.to_string())?);
    reloaded
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| format!("reload: {e:?}"))?;

    let org_id = OrgId::new(org.tenant_id);
    {
      let dir = reloaded.probe().dir.borrow();
      let public_id = dir
        .schema(org_id, db.db_id, "public")
        .ok_or_else(|| String::from("reloaded public schema missing"))?
        .schema_id;
      if dir
        .sequence_in(org_id, db.db_id, public_id, "item_seq")
        .is_none()
      {
        return Err(String::from("reloaded sequence missing"));
      }
      if dir.view_in(org_id, db.db_id, public_id, "child_v").is_none() {
        return Err(String::from("reloaded view missing"));
      }
      if dir.enum_in(org_id, db.db_id, public_id, "mood").is_none() {
        return Err(String::from("reloaded enum missing"));
      }
      if dir.table(org_id, db.db_id, "parent_num").is_none() {
        return Err(String::from("reloaded partitioned table missing"));
      }
      if !dir.has_publication(org_id, db.db_id, "df1_35_pub") {
        return Err(String::from("reloaded publication missing"));
      }
      if !dir.has_subscription(org_id, db.db_id, "df1_35_sub") {
        return Err(String::from("reloaded subscription missing"));
      }
    }

    let mut reloaded_sess = EmbedSqlSession::new(
      Rc::clone(&reloaded),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let trg_out = exec_rows(
      &mut reloaded_sess,
      "SELECT count(*) FROM pg_trigger WHERE tgname = 'child_trg'",
    )
    .await?;
    assert_eq!(cell_text(&trg_out, 0, 0)?, "1");

    exec_ok(
      &mut reloaded_sess,
      "INSERT INTO child_items (tag) VALUES ('after_reload')",
    )
    .await?;
    let row_out = exec_rows(
      &mut reloaded_sess,
      "SELECT extra FROM child_items WHERE tag = 'after_reload'",
    )
    .await?;
    assert_eq!(cell_text(&row_out, 0, 0)?, "v1_trg");
    Ok(())
  }))
}

#[cfg(feature = "pg_abi")]
#[test]
fn cfunc_txn_and_autocommit_cold_reload_roundtrip() -> TestResult {
  use std::path::Path;

  use anydb_catalog::{CatalogNameKind, MetaKind, MetaObject, meta_name_key, meta_object_key};
  use anydb_plugin_core::PluginSet;

  let so_path = fixture_path::fixture_so_path().ok_or_else(|| String::from("missing C fixture"))?;
  let so_str = so_path
    .to_str()
    .ok_or_else(|| String::from("fixture path is not UTF-8"))?
    .to_owned();
  let native_dir = Path::new(&so_str)
    .parent()
    .ok_or_else(|| String::from("fixture path has no parent"))?
    .to_path_buf();

  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    engine
      .apply_plugin_set(&PluginSet::new().with_native_dir(native_dir.clone()))
      .map_err(|e| e.to_string())?;
    let (org, db, role) = engine
      .seed("df1_35_c_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| format!("seed: {e:?}"))?;
    let identity = try_auth_lookup(org.clone(), db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity.clone());

    let org_id = OrgId::new(org.tenant_id);
    let schema_id = engine
      .probe()
      .dir
      .borrow()
      .schema(org_id, db.db_id, "public")
      .ok_or_else(|| String::from("public schema missing"))?
      .schema_id;

    let read_cfunc_payload = |name: &str| {
      let kv = Rc::clone(engine.probe().kv);
      let tid = org.tenant_id;
      let did = db.db_id.get();
      let sid = schema_id.get();
      let fname = name.to_owned();
      async move {
        let name_key = meta_name_key(tid, did, sid, CatalogNameKind::CFunc, &fname);
        let oid_raw = kv
          .get_raw(&name_key, TimeoutBudget::empty())
          .await
          .map_err(|e| e.to_string())?
          .ok_or_else(|| format!("missing CFunc name key for {fname}"))?;
        let oid_arr: [u8; 8] = oid_raw
          .try_into()
          .map_err(|_| String::from("corrupt CFunc name key value"))?;
        let oid = u64::from_be_bytes(oid_arr);
        let obj_key = meta_object_key(MetaKind::Extension.table_id(), tid, did, sid, oid);
        let obj_raw = kv
          .get_raw(&obj_key, TimeoutBudget::empty())
          .await
          .map_err(|e| e.to_string())?
          .ok_or_else(|| format!("missing CFunc MetaObject for {fname}"))?;
        let meta = MetaObject::decode(&obj_raw).map_err(|e| e.to_string())?;
        Ok::<Vec<u8>, String>(meta.payload)
      }
    };

    // Autocommit vs explicit transaction on the exact same CFunc definition must
    // produce identical `MetaObject.payload` bytes.
    exec_ok(
      &mut sess,
      &format!(
        "CREATE FUNCTION c_cmp_fn(int4, int4) RETURNS int4 AS '{so_str}', 'add_mul' LANGUAGE C STRICT"
      ),
    )
    .await?;
    let auto_payload = read_cfunc_payload("c_cmp_fn").await?;
    exec_ok(&mut sess, "DROP FUNCTION c_cmp_fn(int4, int4)").await?;

    exec_ok(&mut sess, "BEGIN").await?;
    exec_ok(
      &mut sess,
      &format!(
        "CREATE FUNCTION c_cmp_fn(int4, int4) RETURNS int4 AS '{so_str}', 'add_mul' LANGUAGE C STRICT"
      ),
    )
    .await?;
    exec_ok(
      &mut sess,
      &format!(
        "CREATE FUNCTION c_txn_only(int4, int4) RETURNS int4 AS '{so_str}', 'add_mul' LANGUAGE C STRICT"
      ),
    )
    .await?;
    exec_ok(&mut sess, "COMMIT").await?;
    let txn_payload = read_cfunc_payload("c_cmp_fn").await?;
    assert_eq!(
      txn_payload, auto_payload,
      "explicit-txn and autocommit CFunc MetaObject.payload must be byte-identical"
    );

    let pre_proc = exec_rows(
      &mut sess,
      "SELECT proname, probin, prosrc, provolatile, proisstrict FROM pg_proc WHERE proname IN ('c_cmp_fn', 'c_txn_only') ORDER BY proname",
    )
    .await?;

    let reloaded = Rc::new(engine.clone_node(&cfg).map_err(|e| e.to_string())?);
    reloaded
      .apply_plugin_set(&PluginSet::new().with_native_dir(native_dir))
      .map_err(|e| e.to_string())?;
    reloaded
      .ensure_db_loaded(org_id, db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| format!("reload: {e:?}"))?;

    let mut reloaded_sess = EmbedSqlSession::new(Rc::clone(&reloaded), identity);
    let post_proc = exec_rows(
      &mut reloaded_sess,
      "SELECT proname, probin, prosrc, provolatile, proisstrict FROM pg_proc WHERE proname IN ('c_cmp_fn', 'c_txn_only') ORDER BY proname",
    )
    .await?;
    assert_eq!(post_proc, pre_proc);

    let out1 = exec_rows(&mut reloaded_sess, "SELECT c_cmp_fn(2, 3)").await?;
    assert_eq!(cell_text(&out1, 0, 0)?, "50");
    let out2 = exec_rows(&mut reloaded_sess, "SELECT c_txn_only(4, 5)").await?;
    assert_eq!(cell_text(&out2, 0, 0)?, "90");
    Ok(())
  }))
}

#[test]
fn catalog_codec_rejects_truncated_and_corrupt_payloads() -> TestResult {
  use anydb_catalog::{MetaKind, PartitionMeta, TableExt, TableExtList, meta_object_key};

  #[derive(icode::Encode, icode::Decode)]
  enum TestRlsNode {
    True,
    False,
    Pred(String, bool),
    And(Vec<u32>),
    Or(Vec<u32>),
    Not(u32),
  }

  #[derive(icode::Encode, icode::Decode)]
  struct TestPolicyMeta(
    u64,
    String,
    Option<String>,
    Option<String>,
    bool,
    bool,
    u8,
    Vec<String>,
  );

  #[derive(icode::Encode, icode::Decode)]
  struct TestRlsPolicy(
    u64,
    u64,
    u8,
    bool,
    Vec<u64>,
    Option<Vec<TestRlsNode>>,
    Option<Vec<TestRlsNode>>,
    bool,
  );

  #[derive(icode::Encode, icode::Decode)]
  struct TestExtWire(String, String, String, bool, String, bool);

  #[derive(icode::Encode, icode::Decode)]
  struct TestCFuncWire(String, String, String, Vec<u32>, u32, bool, bool, u8);

  #[derive(icode::Encode, icode::Decode)]
  struct TestAclGrant(u64, u16, u16, u64);

  #[derive(icode::Encode, icode::Decode)]
  struct TestDefaultAclWire(u64, u64, u8, u64, u16);

  #[derive(icode::Encode, icode::Decode)]
  struct TestRoleDefaultWire(u64, Option<u64>, Option<(u64, String)>, Option<String>);

  #[derive(icode::Encode, icode::Decode)]
  enum TestExtPayload {
    Extension(TestExtWire),
    CFunc(TestCFuncWire),
    Routine(String, Option<u64>),
    TableAcl((u64, Vec<TestAclGrant>)),
    ObjAcl((u8, u64, Vec<TestAclGrant>)),
    ObjOwner((u8, u64, u64)),
    DefaultAcl(TestDefaultAclWire),
    RoleDefaultRole(TestRoleDefaultWire),
    DbAclStrict,
    ColAcl((u64, u32, Vec<TestAclGrant>)),
  }

  #[derive(icode::Encode, icode::Decode)]
  enum TestPartVal {
    Bool(bool),
    Int(i64),
    Float(u64),
    Text(String),
    Bytes(Vec<u8>),
    Null,
    Uint(u64),
    Decimal(i128, u32),
  }

  #[derive(icode::Encode, icode::Decode)]
  enum TestBoundVal {
    Min,
    Value(TestPartVal),
    Max,
  }

  #[derive(icode::Encode, icode::Decode)]
  enum TestPartBound {
    Range(Vec<TestBoundVal>, Vec<TestBoundVal>),
    List(Vec<Vec<TestPartVal>>),
    Hash(u32, u32),
    Default,
  }

  type TestPartChild = (
    String,
    u64,
    i64,
    Option<(u8, u8, u64, u64, u64)>,
    (u8, u64),
    TestPartBound,
  );

  #[derive(icode::Encode, icode::Decode)]
  struct TestPartTree(String, u64, i64, Vec<u8>, Vec<TestPartChild>);

  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed("gv7_10_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| format!("seed: {e:?}"))?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec_ok(
      &mut sess,
      "CREATE ROLE reader LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE TABLE t_hash (id int4 PRIMARY KEY) PARTITION BY HASH (id);\
       CREATE TABLE t_hash_0 PARTITION OF t_hash FOR VALUES WITH (MODULUS 4, REMAINDER 0);\
       CREATE TABLE t_rls (id int4 PRIMARY KEY, tag text);\
       ALTER TABLE t_rls ENABLE ROW LEVEL SECURITY;\
       CREATE POLICY p_rls ON t_rls FOR SELECT TO reader USING (id > 0);\
       CREATE VIEW v_strict AS SELECT id FROM t_rls;\
       GRANT SELECT ON t_rls TO reader WITH GRANT OPTION;",
    )
    .await?;

    let org_id = OrgId::new(sess.auth().tenant_id.get());
    let db_id = db.db_id;
    let budget = TimeoutBudget::empty();
    let kv = Rc::clone(engine.probe().kv);

    let assert_reload_fails = |label: &str| {
      let engine_ref = Rc::clone(&engine);
      let cfg_clone = cfg.clone();
      let label = label.to_owned();
      async move {
        let probe_node = Rc::new(
          engine_ref
            .clone_node(&cfg_clone)
            .map_err(|e| e.to_string())?,
        );
        let res = probe_node.ensure_db_loaded(org_id, db_id, budget).await;
        if res.is_ok() {
          return Err(format!("expected corrupt payload failure for {label}"));
        }
        Ok(())
      }
    };

    // 1) Truncated View payload must be rejected (no #[icode(default)]).
    let view_li = kv
      .list_meta_object_db_li(MetaKind::View, org_id, db_id, budget)
      .await
      .map_err(|e| e.to_string())?;
    let view_orig = view_li
      .into_iter()
      .find(|obj| obj.name.as_str() == "v_strict")
      .ok_or_else(|| String::from("missing v_strict MetaObject"))?;
    let mut view_trunc = view_orig.clone();
    view_trunc.payload.pop();
    kv.put_meta_object(MetaKind::View, &view_trunc, budget)
      .await
      .map_err(|e| e.to_string())?;
    assert_reload_fails("truncated view payload").await?;
    kv.put_meta_object(MetaKind::View, &view_orig, budget)
      .await
      .map_err(|e| e.to_string())?;

    // 2) Truncated Policy payload and orphan RLS expression node must be rejected.
    let policy_li = kv
      .list_meta_object_db_li(MetaKind::Policy, org_id, db_id, budget)
      .await
      .map_err(|e| e.to_string())?;
    let pol_orig = policy_li
      .into_iter()
      .find(|obj| obj.name.as_str() == "p_rls")
      .ok_or_else(|| String::from("missing p_rls MetaObject"))?;
    let mut pol_trunc = pol_orig.clone();
    pol_trunc.payload.pop();
    kv.put_meta_object(MetaKind::Policy, &pol_trunc, budget)
      .await
      .map_err(|e| e.to_string())?;
    assert_reload_fails("truncated policy payload").await?;

    let (pm, mut rls): (TestPolicyMeta, TestRlsPolicy) =
      icode::decode(&pol_orig.payload).map_err(|e| format!("decode policy wire: {e}"))?;
    rls.5 = Some(vec![TestRlsNode::True, TestRlsNode::False]);
    let mut pol_orphan = pol_orig.clone();
    pol_orphan.payload = icode::encode(&(pm, rls));
    kv.put_meta_object(MetaKind::Policy, &pol_orphan, budget)
      .await
      .map_err(|e| e.to_string())?;
    assert_reload_fails("orphan rls expr node").await?;
    kv.put_meta_object(MetaKind::Policy, &pol_orig, budget)
      .await
      .map_err(|e| e.to_string())?;

    // 3) Grant option bits exceeding granted bits must be rejected.
    let ext_li = kv
      .list_meta_object_db_li(MetaKind::Extension, org_id, db_id, budget)
      .await
      .map_err(|e| e.to_string())?;
    let mut acl_orig = None;
    for obj in ext_li {
      if let Ok(TestExtPayload::TableAcl(..)) = icode::decode::<TestExtPayload>(&obj.payload) {
        acl_orig = Some(obj);
        break;
      }
    }
    let acl_orig = acl_orig.ok_or_else(|| String::from("missing TableAcl MetaObject"))?;
    let TestExtPayload::TableAcl((tid, mut grants)) =
      icode::decode::<TestExtPayload>(&acl_orig.payload).map_err(|e| e.to_string())?
    else {
      return Err(String::from("unexpected extension variant"));
    };
    if let Some(first) = grants.first_mut() {
      first.2 = first.1 | 0x0040;
    }
    let acl_key = meta_object_key(
      MetaKind::Extension.table_id(),
      org_id.get(),
      db_id.get(),
      acl_orig.schema_id.get(),
      acl_orig.object_id,
    );
    let mut acl_bad = acl_orig.clone();
    acl_bad.payload = icode::encode(&TestExtPayload::TableAcl((tid, grants)));
    let acl_bad_raw = acl_bad.encode().map_err(|e| e.to_string())?;
    kv.put_raw(&acl_key, &acl_bad_raw, budget)
      .await
      .map_err(|e| e.to_string())?;
    assert_reload_fails("excessive grant_option_bits").await?;
    let acl_orig_raw = acl_orig.encode().map_err(|e| e.to_string())?;
    kv.put_raw(&acl_key, &acl_orig_raw, budget)
      .await
      .map_err(|e| e.to_string())?;

    // 4) Hash partition bound with zero modulus must be rejected.
    let table_li = kv
      .list_table_with_ext_li(org_id, db_id, budget)
      .await
      .map_err(|e| e.to_string())?;
    let (hash_meta, hash_ext) = table_li
      .into_iter()
      .find(|(m, _)| m.name.as_str() == "t_hash")
      .ok_or_else(|| String::from("missing t_hash table"))?;
    let orig_part = hash_ext
      .partition()
      .ok_or_else(|| String::from("missing t_hash partition ext"))?
      .clone();
    let mut tree: TestPartTree =
      icode::decode(&orig_part.tree_raw).map_err(|e| format!("decode part tree: {e}"))?;
    if let Some(child) = tree.4.first_mut() {
      child.5 = TestPartBound::Hash(0, 5);
    }
    let bad_part = PartitionMeta {
      tree_raw: icode::encode(&tree),
      ..orig_part
    };
    let bad_ext = TableExtList::new(
      hash_ext
        .ext_li
        .iter()
        .map(|item| match item {
          TableExt::Partition(_) => TableExt::Partition(bad_part.clone()),
          other => other.clone(),
        })
        .collect(),
    );
    kv.put_table_with_ext(&hash_meta, 1, &bad_ext, budget)
      .await
      .map_err(|e| e.to_string())?;
    assert_reload_fails("invalid hash partition modulus").await?;
    kv.put_table_with_ext(&hash_meta, 1, &hash_ext, budget)
      .await
      .map_err(|e| e.to_string())?;
    Ok(())
  }))
}
