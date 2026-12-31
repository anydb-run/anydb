//! KV-owning core executor for envelope-encrypted `worker_secret` CRUD (`SO1_05`).

use anydb_net::Shutdown;
use anydb_rel_sys::{
  WORKER_SECRET_SCHEMA, WorkerSecretRow, WorkerSecretRowKey, validate_worker_secret_row,
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{
  DecodedKey, RelRow, RelStaticTable, RelTxn, RowKeyAad, SpiRowCodec, decode_kv_key, prefix_upper,
  row_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, EngineId, KeyspaceId, RowScratch, SchemaId, TableId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_worker_host::{WorkerSecretKeyring, seal_worker_secret};
use hio_exec::{Either, select};

use super::types::{
  SecretText, WorkerSecretCmd, WorkerSecretDeleteResp, WorkerSecretEntryResp, WorkerSecretErr,
  WorkerSecretListResp, WorkerSecretRx, WorkerSecretUpsertResp,
};

const SECRET_SCAN_PAGE_LIMIT: usize = 256;

fn err_status(status: u16, msg: impl Into<String>) -> WorkerSecretErr {
  WorkerSecretErr {
    status,
    message: msg.into(),
  }
}

struct UpsertSecretReq<'a> {
  tenant_id: u64,
  worker_name: String,
  secret_key: String,
  secret_value: &'a SecretText,
  now_ms: u64,
}

async fn exec_upsert_secret<B: KvStore + Clone + 'static>(
  plane: &TenantPlane<B>,
  keyring: &WorkerSecretKeyring,
  req: UpsertSecretReq<'_>,
) -> Result<WorkerSecretUpsertResp, WorkerSecretErr> {
  let tid = TenantId::new(req.tenant_id).ok_or_else(|| err_status(400, "invalid tenant_id"))?;
  let meta = plane
    .load_tenant(tid)
    .await
    .map_err(|_| err_status(503, "tenant lookup failed"))?
    .ok_or_else(|| err_status(404, "tenant not found"))?;
  if meta.gate().blocks_engine(EngineId::WORKER) {
    return Err(err_status(403, "tenant suspended or retired"));
  }
  let (key_ver, ciphertext) = seal_worker_secret(
    keyring,
    req.tenant_id,
    &req.worker_name,
    &req.secret_key,
    req.secret_value.as_bytes(),
  )
  .map_err(|_| err_status(500, "failed sealing worker secret"))?;
  let row = WorkerSecretRow {
    tenant_id: req.tenant_id,
    worker_name: req.worker_name.clone(),
    secret_key: req.secret_key.clone(),
    ciphertext,
    key_ver,
    updated_ms: req.now_ms,
  };
  validate_worker_secret_row(&row).map_err(|e| err_status(400, e.to_string()))?;
  let mut txn = plane
    .rel()
    .begin(
      tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      WorkerSecretRow::TABLE,
    )
    .await
    .map_err(|_| err_status(503, "worker_secret begin failed"))?;
  WorkerSecretRow::put(&mut txn, &row)
    .await
    .map_err(|_| err_status(500, "worker_secret write failed"))?;
  txn
    .commit()
    .await
    .map_err(|_| err_status(500, "worker_secret commit failed"))?;
  Ok(WorkerSecretUpsertResp {
    ok: true,
    tenant_id: req.tenant_id,
    worker_name: req.worker_name,
    secret_key: req.secret_key,
    key_ver,
    updated_ms: req.now_ms,
  })
}

async fn exec_delete_secret<B: KvStore + Clone + 'static>(
  plane: &TenantPlane<B>,
  tenant_id: u64,
  worker_name: String,
  secret_key: String,
) -> Result<WorkerSecretDeleteResp, WorkerSecretErr> {
  let tid = TenantId::new(tenant_id).ok_or_else(|| err_status(400, "invalid tenant_id"))?;
  let mut txn = plane
    .rel()
    .begin(
      tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      WorkerSecretRow::TABLE,
    )
    .await
    .map_err(|_| err_status(503, "worker_secret begin failed"))?;
  let key = WorkerSecretRowKey {
    tenant_id,
    worker_name: worker_name.clone(),
    secret_key: secret_key.clone(),
  };
  let existed = WorkerSecretRow::get(&txn, &key)
    .await
    .map_err(|_| err_status(500, "worker_secret read failed"))?
    .is_some();
  if existed {
    WorkerSecretRow::remove(&mut txn, &key)
      .await
      .map_err(|_| err_status(500, "worker_secret delete failed"))?;
    txn
      .commit()
      .await
      .map_err(|_| err_status(500, "worker_secret commit failed"))?;
  } else {
    let _ = txn.rollback().await;
  }
  Ok(WorkerSecretDeleteResp {
    ok: true,
    tenant_id,
    worker_name,
    secret_key,
    deleted: existed,
  })
}

fn is_secret_table(table: TableId) -> bool {
  table == WorkerSecretRow::TABLE || table == sys_table_id::WORKER_SECRET
}

async fn exec_list_secrets<B: KvStore + Clone + 'static>(
  plane: &TenantPlane<B>,
  tenant_id: u64,
  worker_name: String,
) -> Result<WorkerSecretListResp, WorkerSecretErr> {
  let _ = TenantId::new(tenant_id).ok_or_else(|| err_status(400, "invalid tenant_id"))?;
  let shard = tenant_id.to_be_bytes();
  let handle_prefix = WorkerSecretRowKey::worker_prefix(tenant_id, &worker_name);
  let prefix = row_key(true, &shard, WorkerSecretRow::TABLE, &handle_prefix)
    .map_err(|_| err_status(400, "invalid worker_secret prefix"))?
    .into_vec();
  let end = prefix_upper(&prefix).map_err(|_| err_status(400, "worker_secret range overflow"))?;

  let mut secret_li = Vec::new();
  let mut cursor = prefix;
  let mut scratch = RowScratch::new();
  while cursor.as_slice() < end.as_slice() {
    let pairs = plane
      .store()
      .scan(
        &KeyRange::forward(cursor, end.clone(), SECRET_SCAN_PAGE_LIMIT),
        None,
        None,
      )
      .await
      .map_err(|_| err_status(500, "worker_secret scan failed"))?;
    let Some(last) = pairs.last() else {
      break;
    };
    let next =
      (pairs.len() == SECRET_SCAN_PAGE_LIMIT).then(|| [last.key.as_slice(), &[0]].concat());
    for pair in pairs {
      if matches!(decode_kv_key(&pair.key), Ok(Some(DecodedKey::Row { table, .. })) if is_secret_table(table))
      {
        scratch.clear();
        let aad = RowKeyAad::new(KeyspaceId::default(), pair.key.as_slice());
        let decoded = SpiRowCodec
          .decode_row_with_aad(
            WORKER_SECRET_SCHEMA.col_li,
            &pair.val,
            &[],
            &mut scratch,
            aad,
          )
          .map_err(|_| err_status(500, "corrupt worker_secret row"))?;
        let row = WorkerSecretRow::decode(&decoded)
          .map_err(|_| err_status(500, "corrupt worker_secret columns"))?;
        if row.tenant_id == tenant_id && row.worker_name == worker_name {
          secret_li.push(WorkerSecretEntryResp {
            secret_key: row.secret_key,
            updated_ms: row.updated_ms,
          });
        }
      }
    }
    let Some(next_key) = next else {
      break;
    };
    cursor = next_key;
  }
  secret_li.sort_unstable_by(|a, b| a.secret_key.cmp(&b.secret_key));
  Ok(WorkerSecretListResp {
    ok: true,
    tenant_id,
    worker_name,
    secret_li,
  })
}

/// Services queued [`WorkerSecretCmd`] requests on a KV-owning core holding `TenantPlane`.
pub async fn serve_worker_secrets<B: KvStore + Clone + 'static>(
  plane: TenantPlane<B>,
  keyring: WorkerSecretKeyring,
  rx: WorkerSecretRx,
  stop: Shutdown,
) {
  loop {
    match select(rx.recv(), stop.wait()).await {
      Either::Left(Ok(cmd)) => match cmd {
        WorkerSecretCmd::Upsert {
          tenant_id,
          worker_name,
          secret_key,
          secret_value,
          now_ms,
          reply,
        } => {
          let res = exec_upsert_secret(
            &plane,
            &keyring,
            UpsertSecretReq {
              tenant_id,
              worker_name,
              secret_key,
              secret_value: &secret_value,
              now_ms,
            },
          )
          .await;
          let _ = reply.send(res).await;
        }
        WorkerSecretCmd::Delete {
          tenant_id,
          worker_name,
          secret_key,
          reply,
        } => {
          let res = exec_delete_secret(&plane, tenant_id, worker_name, secret_key).await;
          let _ = reply.send(res).await;
        }
        WorkerSecretCmd::List {
          tenant_id,
          worker_name,
          reply,
        } => {
          let res = exec_list_secrets(&plane, tenant_id, worker_name).await;
          let _ = reply.send(res).await;
        }
      },
      Either::Left(Err(_)) | Either::Right(()) => break,
    }
  }
}
