//! GIN backfill host for the online `engine/ddl` index executor.
//!
//! The executor owns paging, deadlines and the durable job cursor; this host
//! turns one page of encoded table rows into sharded posting writes, committing
//! them on a dedicated auxiliary transaction before the executor marks the
//! descriptor `Public`.

use anydb_base::{ColId, DatabaseId, IndexId, OwnedDatum, ScopeId, TenantId, TimeoutKind};
use anydb_ddl::{Error as DdlError, GinBackfillHost, GinPage, Result as DdlResult};
use anydb_fts::{GinConfig, GinDocAlloc, GinDocKey, GinWriteKey, ShardedGin, TiKvGinStore};
use anydb_fts_core::{TsConfig, TsVector, parse_or_tokenize_vector};
use hio::sync::AbortToken;

use crate::{
  engine::EngineCtx,
  error::Error as EmbedError,
};

/// Catalog and clock facts of one GIN build.
pub(super) struct EmbedGinCfg {
  pub(super) phys_table_id: i64,
  pub(super) index_id: u64,
  pub(super) tokenizer: TsConfig,
  pub(super) expression: bool,
  pub(super) tenant_id: u64,
  pub(super) db_id: u64,
  pub(super) scope_id: Option<ScopeId>,
  pub(super) registrable: bool,
  pub(super) col_id: ColId,
  pub(super) now_ms: u64,
}

/// GIN build bound to one engine core and one document allocator.
pub(super) struct EmbedGinHost<'a, A: GinDocAlloc> {
  engine: &'a EngineCtx,
  gin: ShardedGin,
  alloc: &'a A,
  tenant_id: u64,
  db_id: u64,
  col_id: ColId,
  tokenizer: TsConfig,
  expression: bool,
  registrable: bool,
  now_ms: u64,
}

impl<'a, A: GinDocAlloc> EmbedGinHost<'a, A> {
  /// Builds a host over one index definition.
  pub(super) fn new(
    engine: &'a EngineCtx,
    cfg: EmbedGinCfg,
    alloc: &'a A,
  ) -> DdlResult<Self> {
    let gin_cfg = GinConfig::new(
      cfg.phys_table_id,
      IndexId::new(cfg.index_id),
      cfg.scope_id,
    )
    .with_tokenizer(cfg.tokenizer);
    let gin = ShardedGin::new(gin_cfg)?;
    Ok(Self {
      engine,
      gin,
      alloc,
      tenant_id: cfg.tenant_id,
      db_id: cfg.db_id,
      col_id: cfg.col_id,
      tokenizer: cfg.tokenizer,
      expression: cfg.expression,
      registrable: cfg.registrable,
      now_ms: cfg.now_ms,
    })
  }
}

/// Maps an embedded engine failure into a DDL host error.
fn embed_err(err: EmbedError) -> DdlError {
  match err {
    EmbedError::Store(store) => DdlError::Store(store),
    EmbedError::Kv(kv) => DdlError::Kv(kv),
    _ => DdlError::Host("GIN backfill could not open an auxiliary transaction"),
  }
}

impl<A: GinDocAlloc> GinBackfillHost for EmbedGinHost<'_, A> {
  fn validate(&self) -> DdlResult<()> {
    // A non-registrable GIN family (`jsonb`, partition child) has no text
    // postings to build; the descriptor alone is the durable definition.
    Ok(())
  }

  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    budget: anydb_base::TimeoutBudget,
    abort: &AbortToken,
  ) -> DdlResult<usize> {
    if abort.is_aborted() {
      return Err(DdlError::Timeout(TimeoutKind::Statement));
    }
    if !self.registrable {
      return Ok(page.row_li.len());
    }
    let write = GinWriteKey::new(
      GinDocKey::new(TenantId::new(self.tenant_id), DatabaseId::new(self.db_id)),
      self.now_ms,
      budget,
    );
    // Postings must be durable before the executor publishes `Public`, so the
    // host owns and commits its own transaction instead of borrowing the
    // statement one.
    let mut txn = self
      .engine
      .begin_aux_txn(budget)
      .await
      .map_err(embed_err)?;
    let mut store = TiKvGinStore::new(&mut txn);
    let mut applied = 0;
    for (key, value) in page.row_li {
      let handle = page.store.decode_row_handle(key)?;
      let value_li = page.store.decode_projected(value, &[self.col_id])?;
      if let Some(OwnedDatum::Text(text)) = value_li.first() {
        // Expression indexes tokenize raw text; a stored `tsvector` column
        // already holds a serialized vector to parse.
        let vector = if self.expression {
          TsVector::from_text(text.as_str(), self.tokenizer)
        } else {
          parse_or_tokenize_vector(text.as_str(), self.tokenizer)
        };
        self
          .gin
          .insert(&mut store, self.alloc, write, &handle, &vector)
          .await?;
      }
      applied += 1;
    }
    drop(store);
    txn.commit().await?;
    Ok(applied)
  }
}
