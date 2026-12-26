#![cfg(feature = "role-sql")]
//! Regression tests for `R2L10_02`:
//! 1. Host-enforced `force_read_only` on embedded PG sessions prevents `set_config`, `SET`,
//!    `RESET`, `DISCARD ALL`, and transaction-mode escape vectors from writing.
//! 2. Column OID metadata and structured `BindParam` execution preserve exact `'42'::text` vs
//!    `42::bigint` and `'1.5'::text` vs `1.5::float8` types without string-guessing coercion.

use core::fmt::Debug;
use std::{error::Error, rc::Rc};

use anydb_base::{OidMap, OrgId, RoleId, SqlType, TimeoutCeiling};
use anydb_mock_kv::spi::MemKvStore;
use anydb_pg_engine::{AnyDbConfig, BindParam, EngineCtx, SessionHandle};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use hio::{Backend, Runtime, RuntimeBuilder};

type TestRes = Result<(), Box<dyn Error>>;

fn runtime() -> Result<Runtime, Box<dyn Error>> {
  RuntimeBuilder::new()
    .backend(Backend::Epoll)
    .build()
    .map_err(|err| format!("runtime init failed: {err}").into())
}

fn to_err<E: Debug>(err: E) -> Box<dyn Error> {
  format!("{err:?}").into()
}

async fn setup_pg_identity() -> Result<(Rc<EngineCtx<MemKvStore>>, SessionIdentity), Box<dyn Error>>
{
  let kv = MemKvStore::new();
  let admin = TenantPlane::new(kv.clone()).map_err(to_err)?;
  admin
    .bootstrap_root(EngineMask::ALL)
    .await
    .map_err(to_err)?;
  let t_meta = admin
    .create_tenant(TenantId::ROOT, TenantId::ROOT, "r2l10_02_org", None)
    .await
    .map_err(to_err)?;
  let tid = TenantId::new(t_meta.tenant_id).ok_or("invalid tenant id")?;
  let engine = Rc::new(EngineCtx::from_backend(kv, &AnyDbConfig::default()).map_err(to_err)?);
  let org_id = OrgId::new(tid.get());
  engine
    .ensure_org_id(org_id, "r2l10_02_org", TimeoutCeiling::default())
    .await
    .map_err(to_err)?;
  let db_meta = engine
    .ensure_database(org_id, "appdb", RoleId::new(1))
    .await
    .map_err(to_err)?;
  let principal_id = PrincipalId::new(1).ok_or("invalid principal id")?;
  let identity = SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: tid,
    tenant_name: Box::from("r2l10_02_org"),
    db_id: DatabaseId::new(db_meta.db_id.get()),
    db_name: Box::from("appdb"),
    principal_id,
    principal_name: Box::from("anydb_worker"),
    is_superuser: false,
    is_system: false,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  };
  Ok((engine, identity))
}

#[test]
fn r2l10_02_force_read_only_blocks_set_config_and_tx_escape() -> TestRes {
  runtime()?.block_on(async {
    let (engine, identity) = setup_pg_identity().await?;
    let mut rw = SessionHandle::new(Rc::clone(&engine), identity.clone(), false);
    rw.execute("CREATE TABLE t (id int8)")
      .await
      .map_err(to_err)?;

    for payload in [
      "SELECT set_config('default_transaction_read_only', 'off', false); INSERT INTO t VALUES (1);",
      "SELECT set_config('transaction_read_only', 'off', false); INSERT INTO t VALUES (2);",
      "SELECT set_config('default_transaction_read_only', NULL, false); INSERT INTO t VALUES (3);",
      "SET default_transaction_read_only = off; INSERT INTO t VALUES (4);",
      "SET default_transaction_read_only TO DEFAULT; INSERT INTO t VALUES (5);",
      "RESET default_transaction_read_only; INSERT INTO t VALUES (6);",
      "RESET ALL; INSERT INTO t VALUES (7);",
      "DISCARD ALL; INSERT INTO t VALUES (8);",
      "BEGIN READ WRITE; INSERT INTO t VALUES (9); COMMIT;",
      "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE; INSERT INTO t VALUES (10);",
    ] {
      let mut ro =
        SessionHandle::new(Rc::clone(&engine), identity.clone(), false).with_force_read_only(true);
      assert!(ro.force_read_only());
      assert!(
        ro.execute(payload).await.is_err(),
        "forced read-only session must reject escape payload: {payload}"
      );
    }

    // Also block parameterized `set_config('default_transaction_read_only', $1, false)`.
    let mut ro_param =
      SessionHandle::new(Rc::clone(&engine), identity.clone(), false).with_force_read_only(true);
    let param_res = ro_param
      .execute_params(
        "SELECT set_config('default_transaction_read_only', $1, false)",
        &[BindParam {
          oid: OidMap::oid(SqlType::Text),
          binary: false,
          val: Some(b"off"),
        }],
      )
      .await;
    assert!(
      param_res.is_err(),
      "forced read-only session must reject parameterized set_config"
    );

    // Block explicit-tx escape (matching `ServerSqlTx` started with `BEGIN READ ONLY`).
    for tx_payload in [
      "SELECT set_config('default_transaction_read_only', 'off', false); COMMIT; BEGIN; INSERT INTO t VALUES (11);",
      "SELECT set_config('default_transaction_read_only', 'off', true); INSERT INTO t VALUES (12);",
      "COMMIT; BEGIN; INSERT INTO t VALUES (13);",
      "SET TRANSACTION READ WRITE; INSERT INTO t VALUES (14);",
    ] {
      let mut ro_tx =
        SessionHandle::new(Rc::clone(&engine), identity.clone(), false).with_force_read_only(true);
      ro_tx.execute("BEGIN READ ONLY").await.map_err(to_err)?;
      assert!(
        ro_tx.execute(tx_payload).await.is_err(),
        "forced read-only tx must reject escape payload: {tx_payload}"
      );
      let _ = ro_tx.execute("ROLLBACK").await;
    }

    let cnt = rw.execute("SELECT count(*) FROM t").await.map_err(to_err)?;
    assert_eq!(cnt.row_li, vec![vec![Some(b"0".to_vec())]]);
    Ok(())
  })
}

#[test]
fn r2l10_02_session_oids_distinguish_text_vs_numeric_projections() -> TestRes {
  runtime()?.block_on(async {
    let (engine, identity) = setup_pg_identity().await?;
    let mut rw = SessionHandle::new(Rc::clone(&engine), identity, false);

    let out = rw
      .execute_params(
        "SELECT '42'::text AS t_int, 42::bigint AS n_int, '1.5'::text AS t_flt, 1.5::float8 AS n_flt",
        &[],
      )
      .await
      .map_err(to_err)?;
    assert_eq!(
      out.col_oid_li,
      vec![
        OidMap::oid(SqlType::Text),
        OidMap::oid(SqlType::Int8),
        OidMap::oid(SqlType::Text),
        OidMap::oid(SqlType::Float8),
      ]
    );
    assert_eq!(
      out.row_li,
      vec![vec![
        Some(b"42".to_vec()),
        Some(b"42".to_vec()),
        Some(b"1.5".to_vec()),
        Some(b"1.5".to_vec()),
      ]]
    );

    rw.execute("CREATE TABLE typed_vals (id int8, label text, ratio float8)")
      .await
      .map_err(to_err)?;
    rw.execute_params(
      "INSERT INTO typed_vals (id, label, ratio) VALUES ($1, $2, $3)",
      &[
        BindParam {
          oid: OidMap::oid(SqlType::Int8),
          binary: false,
          val: Some(b"42"),
        },
        BindParam {
          oid: OidMap::oid(SqlType::Text),
          binary: false,
          val: Some(b"42"),
        },
        BindParam {
          oid: OidMap::oid(SqlType::Float8),
          binary: false,
          val: Some(b"1.5"),
        },
      ],
    )
    .await
    .map_err(to_err)?;

    let selected = rw
      .execute_params(
        "SELECT id, label, ratio, '1.5'::text FROM typed_vals WHERE id = $1",
        &[BindParam {
          oid: OidMap::oid(SqlType::Int8),
          binary: false,
          val: Some(b"42"),
        }],
      )
      .await
      .map_err(to_err)?;
    assert_eq!(
      selected.col_oid_li,
      vec![
        OidMap::oid(SqlType::Int8),
        OidMap::oid(SqlType::Text),
        OidMap::oid(SqlType::Float8),
        OidMap::oid(SqlType::Text),
      ]
    );
    assert_eq!(
      selected.row_li,
      vec![vec![
        Some(b"42".to_vec()),
        Some(b"42".to_vec()),
        Some(b"1.5".to_vec()),
        Some(b"1.5".to_vec()),
      ]]
    );
    Ok(())
  })
}

#[cfg(feature = "worker_workerd")]
mod worker_binding_tests {
  use std::rc::Rc;

  use anydb_mock_obj::MemObjStore;
  use anydb_spi_type::OwnedDatum;
  use anydb_spi_worker::{
    DbBindingSpec, FnPath, SqlHost, SqlStmt, SqlTx, WorkerBundle, WorkerErr, WorkerHost,
    WorkerQuota,
  };
  use anydb_srv::worker_host::ServerWorkerHost;

  use super::{TestRes, runtime, setup_pg_identity, to_err};

  #[test]
  fn r2l10_02_worker_binding_and_tx_block_set_config_and_decode_exact_types() -> TestRes {
    runtime()?.block_on(async {
      let (engine, identity) = setup_pg_identity().await?;
      let host = ServerWorkerHost::new(engine, MemObjStore::new(), &[], &[])?;
      let tid = identity.tenant_id;
      host.prepare_bundle(&WorkerBundle {
        path: FnPath::parse_single(tid, "r2l10_02_fn", Some("v1"))?,
        compat_date: Box::from("2026-01-01"),
        compat_flag_li: Vec::new(),
        entry: Box::from("index.js"),
        chunk_li: Vec::new(),
        db_binding_li: vec![
          DbBindingSpec {
            binding: Box::from("RW"),
            tenant_id: tid,
            db_name: identity.db_name.clone(),
            read_only: false,
          },
          DbBindingSpec {
            binding: Box::from("RO"),
            tenant_id: tid,
            db_name: identity.db_name,
            read_only: true,
          },
        ],
        bucket_binding_li: Vec::new(),
        email_binding_li: Vec::new(),
        env_var_li: Vec::new(),
        quota: WorkerQuota::default(),
      })?;

      let rw = host.sql_binding("RW")?;
      let ro = host.sql_binding("RO")?;
      rw.exec(&SqlStmt::new("CREATE TABLE t (id int8)"))
        .await
        .map_err(to_err)?;

      let res_ro = ro
        .exec(&SqlStmt::new(
          "SELECT set_config('default_transaction_read_only', 'off', false); INSERT INTO t VALUES (1);",
        ))
        .await;
      assert!(matches!(res_ro, Err(WorkerErr::Db(_))));

      let mut ro_tx = ro.begin_tx().await?;
      let res_tx = ro_tx
        .exec(&SqlStmt::new(
          "SELECT set_config('default_transaction_read_only', 'off', false); COMMIT; BEGIN; INSERT INTO t VALUES (1);",
        ))
        .await;
      assert!(matches!(res_tx, Err(WorkerErr::Db(_))));
      let _ = ro_tx.rollback().await;

      let cnt = rw.query_all(&SqlStmt::new("SELECT count(*) FROM t")).await?;
      assert_eq!(cnt.row_li, vec![vec![OwnedDatum::Int8(0)]]);

      let typed = rw
        .query_all(&SqlStmt::new(
          "SELECT '42'::text, 42::bigint, '1.5'::text, 1.5::float8",
        ))
        .await?;
      assert_eq!(
        typed.row_li,
        vec![vec![
          OwnedDatum::Text(Box::from("42")),
          OwnedDatum::Int8(42),
          OwnedDatum::Text(Box::from("1.5")),
          OwnedDatum::Float8(1.5),
        ]]
      );
      Ok(())
    })
  }
}
