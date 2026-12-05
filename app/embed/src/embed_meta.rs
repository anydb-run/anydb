//! Binary codec persisting [`CatalogDirectory`] and [`Tier2State`] metadata in the embedded snapshot row.

use core::str::from_utf8;

use anydb_base::{
  ColId, DatabaseId, Oid, RoleId, SchemaId, ScopeId, SqlType, StorageEpoch, StorageTier, TableId,
  TenantId, TierPolicy, TierWritePolicy, Tso,
};
use anydb_catalog::{EnumLabelMeta, EnumTypeMeta, TableMeta};
use anydb_fts_core::TsConfig;
use anydb_parser::PolicyCommand;
use anydb_partition::{
  BoundValue, DecimalKey, FloatKey, PartBound, PartValue, PartitionMeta, PartitionStrategy,
};
use anydb_pg_binder::rls::{PolicyCmd, RlsExpr, RlsPolicy, RlsPred};
use anydb_pg_err::OidMap;
use anydb_plan::{ForeignKey, PolicyMeta, SchemaMeta, SequenceMeta, ViewColumn, ViewMeta};
use anydb_trigger::{Enable, Event, EventSet, Level, Timing, TransitionName, TriggerMeta};
use anydb_tuple::{TABLE_PREFIX, encode_i64};
use hipstr::LocalHipStr;

use crate::{
  engine::{
    CatalogDirectory, DirExport, PublicationEntry, SequenceEntry, SubscriptionEntry, ViewEntry,
  },
  error::{Error, Result},
  plugin_host::{PersistedCFunc, PersistedExtension},
  sql::EmbedTable,
  tier2::{GinEntrySnapshot, PartEntrySnapshot, Tier2Snapshot},
};

const MAGIC: [u8; 4] = *b"PGEM";
/// Transitional snapshot row kept until the object-granular catalog lands in
/// wave `04h1`. It is private to the embedded app and never part of the shared
/// catalog surface.
const EMBED_SNAPSHOT_TABLE: i64 = 23;

/// Key of the transitional embedded snapshot row.
pub(crate) fn embed_snapshot_key() -> Vec<u8> {
  let mut out = Vec::with_capacity(14);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(EMBED_SNAPSHOT_TABLE));
  out.extend_from_slice(b"_r");
  out.extend_from_slice(b"dir");
  out
}
const VERSION_V1: u8 = 1;
/// Version adding the extension and C-function tables.
const VERSION_V2: u8 = 2;
/// Version adding schemas and user-defined enum types.
const VERSION: u8 = 3;

/// Full persistent metadata image stored under the embedded snapshot row.
pub(crate) struct EmbedMetaImage {
  pub next_table_seq: u64,
  pub next_schema_id: u64,
  pub next_view_id: u32,
  pub next_sequence_oid: u32,
  pub tenant_li: Vec<(String, TenantId)>,
  pub db_li: Vec<(TenantId, String, DatabaseId)>,
  pub schema_li: Vec<(TenantId, DatabaseId, SchemaMeta)>,
  pub table_li: Vec<(TenantId, DatabaseId, String, EmbedTable)>,
  pub view_li: Vec<(TenantId, DatabaseId, ViewEntry)>,
  pub sequence_li: Vec<(TenantId, DatabaseId, SequenceEntry)>,
  pub enum_li: Vec<(TenantId, DatabaseId, EnumTypeMeta)>,
  pub publication_li: Vec<(TenantId, DatabaseId, PublicationEntry)>,
  pub subscription_li: Vec<(TenantId, DatabaseId, SubscriptionEntry)>,
  pub tier2: Tier2Snapshot,
  pub extension_li: Vec<PersistedExtension>,
  pub c_func_li: Vec<PersistedCFunc>,
}

impl EmbedMetaImage {
  /// Captures the full metadata image including installed extensions and loaded C functions.
  pub(crate) fn capture_with_plugins(
    dir: &CatalogDirectory,
    tier2: Tier2Snapshot,
    next_table_seq: u64,
    extension_li: Vec<PersistedExtension>,
    c_func_li: Vec<PersistedCFunc>,
  ) -> Self {
    let DirExport {
      next_schema_id,
      next_view_id,
      next_sequence_oid,
      tenant_li,
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li,
      publication_li,
      subscription_li,
    } = dir.export_all();
    Self {
      next_table_seq,
      next_schema_id,
      next_view_id,
      next_sequence_oid,
      tenant_li,
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li,
      publication_li,
      subscription_li,
      tier2,
      extension_li,
      c_func_li,
    }
  }

  /// Encodes this metadata image into compact bytes.
  pub(crate) fn encode(&self) -> Result<Vec<u8>> {
    let mut w = Vec::with_capacity(512);
    w.extend_from_slice(&MAGIC);
    w.push(VERSION);
    put_u64(&mut w, self.next_table_seq);
    put_u32(&mut w, self.next_view_id);
    put_u32(&mut w, self.next_sequence_oid);

    put_len(&mut w, self.tenant_li.len());
    for (name, id) in &self.tenant_li {
      put_str(&mut w, name);
      put_u64(&mut w, id.get());
    }

    put_len(&mut w, self.db_li.len());
    for (tid, name, db_id) in &self.db_li {
      put_u64(&mut w, tid.get());
      put_str(&mut w, name);
      put_u64(&mut w, db_id.get());
    }

    put_len(&mut w, self.table_li.len());
    for (tid, db_id, name, tbl) in &self.table_li {
      put_u64(&mut w, tid.get());
      put_u64(&mut w, db_id.get());
      put_str(&mut w, name);
      let raw_meta = tbl.meta.encode(0)?;
      put_bytes(&mut w, &raw_meta);
      put_opt_u32(&mut w, tbl.identity_col.map(ColId::get));
      put_len(&mut w, tbl.policy_li.len());
      for policy in &tbl.policy_li {
        encode_policy_meta(&mut w, policy);
      }
      put_len(&mut w, tbl.fk_li.len());
      for fk in &tbl.fk_li {
        encode_fk(&mut w, fk);
      }
    }

    put_len(&mut w, self.view_li.len());
    for (tid, db_id, entry) in &self.view_li {
      put_u64(&mut w, tid.get());
      put_u64(&mut w, db_id.get());
      encode_view_entry(&mut w, entry);
    }

    put_len(&mut w, self.sequence_li.len());
    for (tid, db_id, entry) in &self.sequence_li {
      put_u64(&mut w, tid.get());
      put_u64(&mut w, db_id.get());
      encode_seq_entry(&mut w, entry);
    }

    put_len(&mut w, self.publication_li.len());
    for (tid, db_id, entry) in &self.publication_li {
      put_u64(&mut w, tid.get());
      put_u64(&mut w, db_id.get());
      put_str(&mut w, &entry.name);
      put_bool(&mut w, entry.all_table);
      put_len(&mut w, entry.table_name_li.len());
      for tname in &entry.table_name_li {
        put_str(&mut w, tname);
      }
    }

    put_len(&mut w, self.subscription_li.len());
    for (tid, db_id, entry) in &self.subscription_li {
      put_u64(&mut w, tid.get());
      put_u64(&mut w, db_id.get());
      put_str(&mut w, &entry.name);
      put_str(&mut w, &entry.conninfo);
      put_len(&mut w, entry.pub_li.len());
      for pub_name in &entry.pub_li {
        put_str(&mut w, pub_name);
      }
      put_bool(&mut w, entry.enabled);
      put_bool(&mut w, entry.binary);
      put_bool(&mut w, entry.copy_data);
      put_bool(&mut w, entry.create_slot);
      put_str(&mut w, &entry.slot_name);
    }

    encode_tier2(&mut w, &self.tier2);
    put_len(&mut w, self.extension_li.len());
    for ext in &self.extension_li {
      put_str(&mut w, &ext.name);
      put_str(&mut w, &ext.schema);
      put_str(&mut w, &ext.version);
      put_bool(&mut w, ext.relocatable);
      put_str(&mut w, &ext.comment);
      put_bool(&mut w, ext.from_native_abi);
    }
    put_len(&mut w, self.c_func_li.len());
    for cf in &self.c_func_li {
      put_str(&mut w, &cf.name);
      put_str(&mut w, &cf.module_path);
      put_str(&mut w, &cf.symbol);
      put_len(&mut w, cf.arg_ty_li.len());
      for ty in &cf.arg_ty_li {
        put_u32(&mut w, OidMap::oid(*ty).get());
      }
      put_u32(&mut w, OidMap::oid(cf.ret_ty).get());
      put_bool(&mut w, cf.returns_set);
      put_bool(&mut w, cf.strict);
      w.push(cf.volatility);
    }
    put_u64(&mut w, self.next_schema_id);
    put_len(&mut w, self.schema_li.len());
    for (tid, db_id, schema) in &self.schema_li {
      put_u64(&mut w, tid.get());
      put_u64(&mut w, db_id.get());
      encode_schema_meta(&mut w, schema);
    }
    put_len(&mut w, self.enum_li.len());
    for (tid, db_id, item) in &self.enum_li {
      put_u64(&mut w, tid.get());
      put_u64(&mut w, db_id.get());
      encode_enum_meta(&mut w, item);
    }
    Ok(w)
  }

  /// Decodes a persisted metadata image.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let mut r = Reader::new(raw);
    let magic = r.take_fixed::<4>()?;
    if magic != MAGIC {
      return Err(corrupt("embed meta magic mismatch"));
    }
    let version = r.u8()?;
    if !(VERSION_V1..=VERSION).contains(&version) {
      return Err(corrupt("unsupported embed meta version"));
    }
    let next_table_seq = r.u64()?;
    let next_view_id = r.u32()?;
    let next_sequence_oid = r.u32()?;

    let tenant_cnt = r.len()?;
    let mut tenant_li = Vec::with_capacity(tenant_cnt);
    for _ in 0..tenant_cnt {
      let name = r.string()?;
      let id = TenantId::new(r.u64()?);
      tenant_li.push((name, id));
    }

    let db_cnt = r.len()?;
    let mut db_li = Vec::with_capacity(db_cnt);
    for _ in 0..db_cnt {
      let tid = TenantId::new(r.u64()?);
      let name = r.string()?;
      let db_id = DatabaseId::new(r.u64()?);
      db_li.push((tid, name, db_id));
    }

    let table_cnt = r.len()?;
    let mut table_li = Vec::with_capacity(table_cnt);
    for _ in 0..table_cnt {
      let tid = TenantId::new(r.u64()?);
      let db_id = DatabaseId::new(r.u64()?);
      let name = r.string()?;
      let meta_raw = r.bytes()?;
      let meta = TableMeta::decode(meta_raw)?;
      let identity_col = r.opt_u32()?.map(ColId::new);
      let policy_cnt = r.len()?;
      let mut policy_li = Vec::with_capacity(policy_cnt);
      for _ in 0..policy_cnt {
        policy_li.push(decode_policy_meta(&mut r)?);
      }
      let fk_cnt = r.len()?;
      let mut fk_li = Vec::with_capacity(fk_cnt);
      for _ in 0..fk_cnt {
        fk_li.push(decode_fk(&mut r)?);
      }
      table_li.push((
        tid,
        db_id,
        name,
        EmbedTable {
          meta,
          identity_col,
          policy_li,
          fk_li,
        },
      ));
    }

    let view_cnt = r.len()?;
    let mut view_li = Vec::with_capacity(view_cnt);
    for _ in 0..view_cnt {
      let tid = TenantId::new(r.u64()?);
      let db_id = DatabaseId::new(r.u64()?);
      let entry = decode_view_entry(&mut r)?;
      view_li.push((tid, db_id, entry));
    }

    let seq_cnt = r.len()?;
    let mut sequence_li = Vec::with_capacity(seq_cnt);
    for _ in 0..seq_cnt {
      let tid = TenantId::new(r.u64()?);
      let db_id = DatabaseId::new(r.u64()?);
      let entry = decode_seq_entry(&mut r)?;
      sequence_li.push((tid, db_id, entry));
    }

    let pub_cnt = r.len()?;
    let mut publication_li = Vec::with_capacity(pub_cnt);
    for _ in 0..pub_cnt {
      let tid = TenantId::new(r.u64()?);
      let db_id = DatabaseId::new(r.u64()?);
      let name = r.string()?;
      let all_table = r.bool()?;
      let tbl_cnt = r.len()?;
      let mut table_name_li = Vec::with_capacity(tbl_cnt);
      for _ in 0..tbl_cnt {
        table_name_li.push(r.string()?);
      }
      publication_li.push((
        tid,
        db_id,
        PublicationEntry {
          name,
          all_table,
          table_name_li,
        },
      ));
    }

    let sub_cnt = r.len()?;
    let mut subscription_li = Vec::with_capacity(sub_cnt);
    for _ in 0..sub_cnt {
      let tid = TenantId::new(r.u64()?);
      let db_id = DatabaseId::new(r.u64()?);
      let name = r.string()?;
      let conninfo = r.string()?;
      let p_cnt = r.len()?;
      let mut pub_li = Vec::with_capacity(p_cnt);
      for _ in 0..p_cnt {
        pub_li.push(r.string()?);
      }
      let enabled = r.bool()?;
      let binary = r.bool()?;
      let copy_data = r.bool()?;
      let create_slot = r.bool()?;
      let slot_name = r.string()?;
      subscription_li.push((
        tid,
        db_id,
        SubscriptionEntry {
          name,
          conninfo,
          pub_li,
          enabled,
          binary,
          copy_data,
          create_slot,
          slot_name,
        },
      ));
    }

    let tier2 = decode_tier2(&mut r)?;
    let (extension_li, c_func_li) = if version >= VERSION_V2 {
      let ext_cnt = r.len()?;
      let mut ext_li = Vec::with_capacity(ext_cnt);
      for _ in 0..ext_cnt {
        ext_li.push(PersistedExtension {
          name: r.string()?,
          schema: r.string()?,
          version: r.string()?,
          relocatable: r.bool()?,
          comment: r.string()?,
          from_native_abi: r.bool()?,
        });
      }
      let cf_cnt = r.len()?;
      let mut cf_li = Vec::with_capacity(cf_cnt);
      for _ in 0..cf_cnt {
        let name = r.string()?;
        let module_path = r.string()?;
        let symbol = r.string()?;
        let arg_cnt = r.len()?;
        let mut arg_ty_li = Vec::with_capacity(arg_cnt);
        for _ in 0..arg_cnt {
          arg_ty_li.push(OidMap::from_oid(Oid::new(r.u32()?)).unwrap_or(SqlType::Unknown));
        }
        let ret_ty = OidMap::from_oid(Oid::new(r.u32()?)).unwrap_or(SqlType::Unknown);
        let returns_set = r.bool()?;
        let strict = r.bool()?;
        let volatility = r.u8()?;
        cf_li.push(PersistedCFunc {
          name,
          module_path,
          symbol,
          arg_ty_li,
          ret_ty,
          returns_set,
          strict,
          volatility,
        });
      }
      (ext_li, cf_li)
    } else {
      (Vec::new(), Vec::new())
    };
    let (next_schema_id, schema_li, enum_li) = if version >= VERSION {
      let next_schema_id = r.u64()?;
      let schema_cnt = r.len()?;
      let mut schema_li = Vec::with_capacity(schema_cnt);
      for _ in 0..schema_cnt {
        let tid = TenantId::new(r.u64()?);
        let db_id = DatabaseId::new(r.u64()?);
        schema_li.push((tid, db_id, decode_schema_meta(&mut r)?));
      }
      let enum_cnt = r.len()?;
      let mut enum_li = Vec::with_capacity(enum_cnt);
      for _ in 0..enum_cnt {
        let tid = TenantId::new(r.u64()?);
        let db_id = DatabaseId::new(r.u64()?);
        enum_li.push((tid, db_id, decode_enum_meta(&mut r)?));
      }
      (next_schema_id, schema_li, enum_li)
    } else {
      (2, Vec::new(), Vec::new())
    };
    Ok(Self {
      next_table_seq,
      next_schema_id,
      next_view_id,
      next_sequence_oid,
      tenant_li,
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li,
      publication_li,
      subscription_li,
      tier2,
      extension_li,
      c_func_li,
    })
  }
}

fn encode_policy_meta(w: &mut Vec<u8>, policy: &PolicyMeta) {
  put_u64(w, policy.table_id.get());
  put_str(w, policy.name.as_str());
  put_opt_str(w, policy.using_expr.as_ref().map(LocalHipStr::as_str));
  put_opt_str(w, policy.check_expr.as_ref().map(LocalHipStr::as_str));
  put_bool(w, policy.enabled);
  put_bool(w, policy.permissive);
  w.push(match policy.command {
    PolicyCommand::All => 0,
    PolicyCommand::Select => 1,
    PolicyCommand::Insert => 2,
    PolicyCommand::Update => 3,
    PolicyCommand::Delete => 4,
  });
  put_len(w, policy.role_li.len());
  for role in &policy.role_li {
    put_str(w, role.as_str());
  }
}

fn decode_policy_meta(r: &mut Reader<'_>) -> Result<PolicyMeta> {
  let table_id = TableId::new(r.u64()?);
  let name = r.hip()?;
  let using_expr = r.opt_hip()?;
  let check_expr = r.opt_hip()?;
  let enabled = r.bool()?;
  let permissive = r.bool()?;
  let command = match r.u8()? {
    0 => PolicyCommand::All,
    1 => PolicyCommand::Select,
    2 => PolicyCommand::Insert,
    3 => PolicyCommand::Update,
    4 => PolicyCommand::Delete,
    _ => return Err(corrupt("invalid policy command")),
  };
  let role_cnt = r.len()?;
  let mut role_li = Vec::with_capacity(role_cnt);
  for _ in 0..role_cnt {
    role_li.push(r.hip()?);
  }
  Ok(PolicyMeta {
    table_id,
    name,
    using_expr,
    check_expr,
    enabled,
    permissive,
    command,
    role_li,
  })
}

fn encode_fk(w: &mut Vec<u8>, fk: &ForeignKey) {
  put_str(w, fk.name.as_str());
  put_len(w, fk.col_li.len());
  for col in &fk.col_li {
    put_u32(w, col.get());
  }
  put_str(w, fk.ref_table.as_str());
  put_opt_str(w, fk.ref_schema.as_ref().map(LocalHipStr::as_str));
  put_len(w, fk.ref_col_name_li.len());
  for col_name in &fk.ref_col_name_li {
    put_str(w, col_name.as_str());
  }
}

fn decode_fk(r: &mut Reader<'_>) -> Result<ForeignKey> {
  let name = r.hip()?;
  let col_cnt = r.len()?;
  let mut col_li = Vec::with_capacity(col_cnt);
  for _ in 0..col_cnt {
    col_li.push(ColId::new(r.u32()?));
  }
  let ref_table = r.hip()?;
  let ref_schema = r.opt_hip()?;
  let ref_cnt = r.len()?;
  let mut ref_col_name_li = Vec::with_capacity(ref_cnt);
  for _ in 0..ref_cnt {
    ref_col_name_li.push(r.hip()?);
  }
  Ok(ForeignKey {
    name,
    col_li,
    ref_table,
    ref_schema,
    ref_col_name_li,
  })
}

fn encode_view_entry(w: &mut Vec<u8>, entry: &ViewEntry) {
  put_u32(w, entry.meta.view_id);
  put_u64(w, entry.meta.schema_id.get());
  put_str(w, entry.meta.name.as_str());
  put_len(w, entry.meta.col_li.len());
  for col in &entry.meta.col_li {
    put_str(w, col.name.as_str());
    put_u32(w, OidMap::oid(col.sql_type).get());
    put_bool(w, col.nullable);
  }
  put_str(w, &entry.query_sql);
  put_bool(w, entry.materialized);
  put_opt_u64(w, entry.backing_table.map(TableId::get));
}

fn decode_view_entry(r: &mut Reader<'_>) -> Result<ViewEntry> {
  let view_id = r.u32()?;
  let schema_id = SchemaId::new(r.u64()?);
  let name = r.hip()?;
  let col_cnt = r.len()?;
  let mut col_li = Vec::with_capacity(col_cnt);
  for _ in 0..col_cnt {
    let cname = r.hip()?;
    let oid = r.u32()?;
    let sql_type = OidMap::from_oid(Oid::new(oid)).unwrap_or(SqlType::Unknown);
    let nullable = r.bool()?;
    col_li.push(ViewColumn {
      name: cname,
      sql_type,
      nullable,
    });
  }
  let query_sql = r.string()?;
  let materialized = r.bool()?;
  let backing_table = r.opt_u64()?.map(TableId::new);
  Ok(ViewEntry {
    meta: ViewMeta {
      view_id,
      schema_id,
      name,
      col_li,
    },
    query_sql,
    materialized,
    backing_table,
  })
}

fn encode_schema_meta(w: &mut Vec<u8>, schema: &SchemaMeta) {
  put_u64(w, schema.schema_id.get());
  put_u64(w, schema.db_id.get());
  put_str(w, schema.name.as_str());
  put_u64(w, schema.owner_role_id.get());
}

fn decode_schema_meta(r: &mut Reader<'_>) -> Result<SchemaMeta> {
  let schema_id = SchemaId::new(r.u64()?);
  let db_id = DatabaseId::new(r.u64()?);
  let name = r.hip()?;
  let owner_role_id = RoleId::new(r.u64()?);
  Ok(SchemaMeta {
    schema_id,
    db_id,
    name,
    owner_role_id,
  })
}

fn encode_enum_meta(w: &mut Vec<u8>, item: &EnumTypeMeta) {
  put_u32(w, item.pg_oid);
  put_u32(w, item.array_oid);
  put_u64(w, item.schema_id.get());
  put_str(w, item.name.as_str());
  put_len(w, item.label_li.len());
  for label in &item.label_li {
    put_str(w, label.name.as_str());
    put_u32(w, label.pg_oid);
    put_u32(w, label.sort_order.to_bits());
  }
}

fn decode_enum_meta(r: &mut Reader<'_>) -> Result<EnumTypeMeta> {
  let pg_oid = r.u32()?;
  let array_oid = r.u32()?;
  let schema_id = SchemaId::new(r.u64()?);
  let name = r.hip()?;
  let label_cnt = r.len()?;
  let mut label_li = Vec::with_capacity(label_cnt);
  for _ in 0..label_cnt {
    label_li.push(EnumLabelMeta {
      name: r.hip()?,
      pg_oid: r.u32()?,
      sort_order: f32::from_bits(r.u32()?),
    });
  }
  Ok(EnumTypeMeta {
    pg_oid,
    array_oid,
    schema_id,
    name,
    label_li,
  })
}

fn encode_seq_entry(w: &mut Vec<u8>, entry: &SequenceEntry) {
  put_u32(w, entry.meta.pg_oid);
  put_u64(w, entry.meta.schema_id.get());
  put_str(w, entry.meta.name.as_str());
  put_i64(w, entry.current_val);
  put_i64(w, entry.increment_by);
  put_i64(w, entry.min_value);
  put_i64(w, entry.max_value);
  put_bool(w, entry.called);
}

fn decode_seq_entry(r: &mut Reader<'_>) -> Result<SequenceEntry> {
  let pg_oid = r.u32()?;
  let schema_id = SchemaId::new(r.u64()?);
  let name = r.hip()?;
  let current_val = r.i64()?;
  let increment_by = r.i64()?;
  let min_value = r.i64()?;
  let max_value = r.i64()?;
  let called = r.bool()?;
  Ok(SequenceEntry {
    meta: SequenceMeta {
      pg_oid,
      schema_id,
      name,
    },
    current_val,
    increment_by,
    min_value,
    max_value,
    called,
  })
}

fn encode_tier2(w: &mut Vec<u8>, tier2: &Tier2Snapshot) {
  put_len(w, tier2.func_src_li.len());
  for src in &tier2.func_src_li {
    put_str(w, src);
  }

  put_len(w, tier2.trigger_li.len());
  for (table_id, trig_li) in &tier2.trigger_li {
    put_u64(w, *table_id);
    put_len(w, trig_li.len());
    for trig in trig_li {
      encode_trigger_meta(w, trig);
    }
  }

  put_len(w, tier2.policy_li.len());
  for (table_id, policy_li) in &tier2.policy_li {
    put_u64(w, *table_id);
    put_len(w, policy_li.len());
    for policy in policy_li {
      encode_rls_policy(w, policy);
    }
  }

  put_len(w, tier2.part_li.len());
  for part in &tier2.part_li {
    encode_part_snapshot(w, part);
  }

  put_len(w, tier2.gin_li.len());
  for gin in &tier2.gin_li {
    put_u64(w, gin.table_id);
    put_u64(w, gin.index_id);
    put_i64(w, gin.phys_table_id);
    put_u32(w, gin.col_id.get());
    w.push(ts_config_tag(gin.tokenizer));
    put_str(w, &gin.index_name);
  }
}

fn decode_tier2(r: &mut Reader<'_>) -> Result<Tier2Snapshot> {
  let func_cnt = r.len()?;
  let mut func_src_li = Vec::with_capacity(func_cnt);
  for _ in 0..func_cnt {
    func_src_li.push(r.string()?);
  }

  let trig_tbl_cnt = r.len()?;
  let mut trigger_li = Vec::with_capacity(trig_tbl_cnt);
  for _ in 0..trig_tbl_cnt {
    let table_id = r.u64()?;
    let cnt = r.len()?;
    let mut item_li = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      item_li.push(decode_trigger_meta(r)?);
    }
    trigger_li.push((table_id, item_li));
  }

  let pol_tbl_cnt = r.len()?;
  let mut policy_li = Vec::with_capacity(pol_tbl_cnt);
  for _ in 0..pol_tbl_cnt {
    let table_id = r.u64()?;
    let cnt = r.len()?;
    let mut item_li = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      item_li.push(decode_rls_policy(r)?);
    }
    policy_li.push((table_id, item_li));
  }

  let part_cnt = r.len()?;
  let mut part_li = Vec::with_capacity(part_cnt);
  for _ in 0..part_cnt {
    part_li.push(decode_part_snapshot(r)?);
  }

  let gin_cnt = r.len()?;
  let mut gin_li = Vec::with_capacity(gin_cnt);
  for _ in 0..gin_cnt {
    let table_id = r.u64()?;
    let index_id = r.u64()?;
    let phys_table_id = r.i64()?;
    let col_id = ColId::new(r.u32()?);
    let tokenizer = ts_config_from_tag(r.u8()?)?;
    let index_name = r.string()?;
    gin_li.push(GinEntrySnapshot {
      table_id,
      index_id,
      phys_table_id,
      col_id,
      tokenizer,
      index_name,
    });
  }

  Ok(Tier2Snapshot {
    func_src_li,
    trigger_li,
    policy_li,
    part_li,
    gin_li,
  })
}

fn encode_trigger_meta(w: &mut Vec<u8>, trig: &TriggerMeta) {
  put_str(w, trig.name.as_str());
  w.push(match trig.timing {
    Timing::Before => 0,
    Timing::After => 1,
    Timing::InsteadOf => 2,
  });
  w.push(match trig.level {
    Level::Statement => 0,
    Level::Row => 1,
  });
  let mut ev_bits = 0_u8;
  for event in [Event::Insert, Event::Update, Event::Delete, Event::Truncate] {
    if trig.event_set.has(event) {
      ev_bits |= 1 << (event as u8);
    }
  }
  w.push(ev_bits);
  put_len(w, trig.update_col_li.len());
  for cid in &trig.update_col_li {
    put_u32(w, cid.get());
  }
  put_opt_str(w, trig.when_expr.as_ref().map(LocalHipStr::as_str));
  put_str(w, trig.function.as_str());
  put_len(w, trig.arg_li.len());
  for arg in &trig.arg_li {
    put_str(w, arg.as_str());
  }
  w.push(match trig.enable {
    Enable::Origin => 0,
    Enable::Replica => 1,
    Enable::Always => 2,
    Enable::Disabled => 3,
  });
  put_opt_str(w, trig.transition.old.as_ref().map(LocalHipStr::as_str));
  put_opt_str(w, trig.transition.new.as_ref().map(LocalHipStr::as_str));
}

fn decode_trigger_meta(r: &mut Reader<'_>) -> Result<TriggerMeta> {
  let name = r.hip()?;
  let timing = match r.u8()? {
    0 => Timing::Before,
    1 => Timing::After,
    2 => Timing::InsteadOf,
    _ => return Err(corrupt("invalid trigger timing")),
  };
  let level = match r.u8()? {
    0 => Level::Statement,
    1 => Level::Row,
    _ => return Err(corrupt("invalid trigger level")),
  };
  let ev_bits = r.u8()?;
  let mut event_set = EventSet::EMPTY;
  for event in [Event::Insert, Event::Update, Event::Delete, Event::Truncate] {
    if ev_bits & (1 << (event as u8)) != 0 {
      event_set = event_set.union(EventSet::single(event));
    }
  }
  let col_cnt = r.len()?;
  let mut update_col_li = Vec::with_capacity(col_cnt);
  for _ in 0..col_cnt {
    update_col_li.push(ColId::new(r.u32()?));
  }
  let when_expr = r.opt_hip()?;
  let function = r.hip()?;
  let arg_cnt = r.len()?;
  let mut arg_li = Vec::with_capacity(arg_cnt);
  for _ in 0..arg_cnt {
    arg_li.push(r.hip()?);
  }
  let enable = match r.u8()? {
    0 => Enable::Origin,
    1 => Enable::Replica,
    2 => Enable::Always,
    3 => Enable::Disabled,
    _ => return Err(corrupt("invalid trigger enable")),
  };
  let old = r.opt_hip()?;
  let new = r.opt_hip()?;
  Ok(TriggerMeta {
    name,
    timing,
    level,
    event_set,
    update_col_li,
    when_expr,
    function,
    arg_li,
    enable,
    transition: TransitionName { old, new },
  })
}

fn encode_rls_policy(w: &mut Vec<u8>, policy: &RlsPolicy) {
  put_u64(w, policy.id);
  put_u64(w, policy.table_id);
  w.push(match policy.cmd {
    PolicyCmd::All => 0,
    PolicyCmd::Select => 1,
    PolicyCmd::Insert => 2,
    PolicyCmd::Update => 3,
    PolicyCmd::Delete => 4,
  });
  put_bool(w, policy.is_permissive);
  put_len(w, policy.role_li.len());
  for role in &policy.role_li {
    put_u64(w, role.get());
  }
  encode_opt_rls_expr(w, policy.using_expr.as_ref());
  encode_opt_rls_expr(w, policy.with_check_expr.as_ref());
  put_bool(w, policy.is_leakproof);
}

fn decode_rls_policy(r: &mut Reader<'_>) -> Result<RlsPolicy> {
  let id = r.u64()?;
  let table_id = r.u64()?;
  let cmd = match r.u8()? {
    0 => PolicyCmd::All,
    1 => PolicyCmd::Select,
    2 => PolicyCmd::Insert,
    3 => PolicyCmd::Update,
    4 => PolicyCmd::Delete,
    _ => return Err(corrupt("invalid rls cmd")),
  };
  let is_permissive = r.bool()?;
  let role_cnt = r.len()?;
  let mut role_li = Vec::with_capacity(role_cnt);
  for _ in 0..role_cnt {
    role_li.push(RoleId::new(r.u64()?));
  }
  let using_expr = decode_opt_rls_expr(r)?;
  let with_check_expr = decode_opt_rls_expr(r)?;
  let is_leakproof = r.bool()?;
  Ok(RlsPolicy {
    id,
    table_id,
    cmd,
    is_permissive,
    role_li,
    using_expr,
    with_check_expr,
    is_leakproof,
  })
}

fn encode_opt_rls_expr(w: &mut Vec<u8>, expr: Option<&RlsExpr>) {
  match expr {
    None => w.push(0),
    Some(inner) => {
      w.push(1);
      encode_rls_expr(w, inner);
    }
  }
}

fn decode_opt_rls_expr(r: &mut Reader<'_>) -> Result<Option<RlsExpr>> {
  match r.u8()? {
    0 => Ok(None),
    1 => Ok(Some(decode_rls_expr(r)?)),
    _ => Err(corrupt("invalid optional rls expr")),
  }
}

fn encode_rls_expr(w: &mut Vec<u8>, expr: &RlsExpr) {
  match expr {
    RlsExpr::True => w.push(0),
    RlsExpr::False => w.push(1),
    RlsExpr::Pred(pred) => {
      w.push(2);
      put_str(w, &pred.name);
      put_bool(w, pred.leakproof);
    }
    RlsExpr::Scope(scope_id) => {
      w.push(3);
      put_u64(w, scope_id.get());
    }
    RlsExpr::And(item_li) => {
      w.push(4);
      put_len(w, item_li.len());
      for item in item_li {
        encode_rls_expr(w, item);
      }
    }
    RlsExpr::Or(item_li) => {
      w.push(5);
      put_len(w, item_li.len());
      for item in item_li {
        encode_rls_expr(w, item);
      }
    }
    RlsExpr::Not(inner) => {
      w.push(6);
      encode_rls_expr(w, inner);
    }
  }
}

fn decode_rls_expr(r: &mut Reader<'_>) -> Result<RlsExpr> {
  match r.u8()? {
    0 => Ok(RlsExpr::True),
    1 => Ok(RlsExpr::False),
    2 => {
      let name = r.string()?;
      let leakproof = r.bool()?;
      Ok(RlsExpr::Pred(RlsPred::new(name, leakproof)))
    }
    3 => Ok(RlsExpr::Scope(ScopeId::new(r.u64()?))),
    4 => {
      let cnt = r.len()?;
      let mut item_li = Vec::with_capacity(cnt);
      for _ in 0..cnt {
        item_li.push(decode_rls_expr(r)?);
      }
      Ok(RlsExpr::And(item_li))
    }
    5 => {
      let cnt = r.len()?;
      let mut item_li = Vec::with_capacity(cnt);
      for _ in 0..cnt {
        item_li.push(decode_rls_expr(r)?);
      }
      Ok(RlsExpr::Or(item_li))
    }
    6 => Ok(RlsExpr::Not(Box::new(decode_rls_expr(r)?))),
    _ => Err(corrupt("invalid rls expr")),
  }
}

fn encode_part_snapshot(w: &mut Vec<u8>, part: &PartEntrySnapshot) {
  put_str(w, &part.parent);
  put_u64(w, part.root_table_id);
  put_i64(w, part.root_phys_table_id);
  put_len(w, part.key_col_li.len());
  for cid in &part.key_col_li {
    put_u32(w, cid.get());
  }
  match part.strategy {
    PartitionStrategy::Range => w.push(0),
    PartitionStrategy::List => w.push(1),
    PartitionStrategy::Hash { modulus } => {
      w.push(2);
      put_u32(w, modulus);
    }
  }
  put_len(w, part.child_li.len());
  for (child_name, meta, bound) in &part.child_li {
    put_str(w, child_name);
    put_u64(w, meta.table_id);
    put_i64(w, meta.phys_table_id);
    put_opt_tier(w, meta.tier_policy);
    encode_part_bound(w, bound);
  }
}

fn decode_part_snapshot(r: &mut Reader<'_>) -> Result<PartEntrySnapshot> {
  let parent = r.string()?;
  let root_table_id = r.u64()?;
  let root_phys_table_id = r.i64()?;
  let key_cnt = r.len()?;
  let mut key_col_li = Vec::with_capacity(key_cnt);
  for _ in 0..key_cnt {
    key_col_li.push(ColId::new(r.u32()?));
  }
  let strategy = match r.u8()? {
    0 => PartitionStrategy::Range,
    1 => PartitionStrategy::List,
    2 => PartitionStrategy::Hash { modulus: r.u32()? },
    _ => return Err(corrupt("invalid partition strategy")),
  };
  let child_cnt = r.len()?;
  let mut child_li = Vec::with_capacity(child_cnt);
  for _ in 0..child_cnt {
    let child_name = r.string()?;
    let table_id = r.u64()?;
    let phys_table_id = r.i64()?;
    let tier_policy = decode_opt_tier(r)?;
    let mut meta = PartitionMeta::new(child_name.clone(), table_id, phys_table_id);
    if let Some(policy) = tier_policy {
      meta = meta.with_tier_policy(policy);
    }
    let bound = decode_part_bound(r)?;
    child_li.push((child_name, meta, bound));
  }
  Ok(PartEntrySnapshot {
    parent,
    root_table_id,
    root_phys_table_id,
    key_col_li,
    strategy,
    child_li,
  })
}

fn put_opt_tier(w: &mut Vec<u8>, policy: Option<TierPolicy>) {
  match policy {
    None => w.push(0),
    Some(p) => {
      w.push(1);
      w.push(p.tier.as_u8());
      w.push(p.write_policy.as_u8());
      put_u64(w, p.cold_after_sec);
      put_u64(w, p.cold_watermark_ts.0);
      put_u64(w, p.cold_epoch.get());
    }
  }
}

fn decode_opt_tier(r: &mut Reader<'_>) -> Result<Option<TierPolicy>> {
  match r.u8()? {
    0 => Ok(None),
    1 => {
      let tier = StorageTier::from_u8(r.u8()?).ok_or_else(|| corrupt("invalid storage tier"))?;
      let write_policy =
        TierWritePolicy::from_u8(r.u8()?).ok_or_else(|| corrupt("invalid tier write policy"))?;
      let cold_after_sec = r.u64()?;
      let cold_watermark_ts = Tso::new(r.u64()?);
      let cold_epoch = StorageEpoch::new(r.u64()?);
      Ok(Some(TierPolicy {
        tier,
        write_policy,
        cold_after_sec,
        cold_watermark_ts,
        cold_epoch,
      }))
    }
    _ => Err(corrupt("invalid opt tier policy")),
  }
}

fn encode_part_bound(w: &mut Vec<u8>, bound: &PartBound) {
  match bound {
    PartBound::Range { lower, upper } => {
      w.push(0);
      put_len(w, lower.len());
      for bv in lower {
        encode_bound_val(w, bv);
      }
      put_len(w, upper.len());
      for bv in upper {
        encode_bound_val(w, bv);
      }
    }
    PartBound::List { value_li } => {
      w.push(1);
      put_len(w, value_li.len());
      for tuple in value_li {
        put_len(w, tuple.len());
        for val in tuple {
          encode_part_val(w, val);
        }
      }
    }
    PartBound::Hash { modulus, remainder } => {
      w.push(2);
      put_u32(w, *modulus);
      put_u32(w, *remainder);
    }
    PartBound::Default => w.push(3),
  }
}

fn decode_part_bound(r: &mut Reader<'_>) -> Result<PartBound> {
  match r.u8()? {
    0 => {
      let low_cnt = r.len()?;
      let mut lower = Vec::with_capacity(low_cnt);
      for _ in 0..low_cnt {
        lower.push(decode_bound_val(r)?);
      }
      let up_cnt = r.len()?;
      let mut upper = Vec::with_capacity(up_cnt);
      for _ in 0..up_cnt {
        upper.push(decode_bound_val(r)?);
      }
      Ok(PartBound::Range { lower, upper })
    }
    1 => {
      let row_cnt = r.len()?;
      let mut value_li = Vec::with_capacity(row_cnt);
      for _ in 0..row_cnt {
        let col_cnt = r.len()?;
        let mut tuple = Vec::with_capacity(col_cnt);
        for _ in 0..col_cnt {
          tuple.push(decode_part_val(r)?);
        }
        value_li.push(tuple);
      }
      Ok(PartBound::List { value_li })
    }
    2 => Ok(PartBound::Hash {
      modulus: r.u32()?,
      remainder: r.u32()?,
    }),
    3 => Ok(PartBound::Default),
    _ => Err(corrupt("invalid partition bound")),
  }
}

fn encode_bound_val(w: &mut Vec<u8>, bv: &BoundValue) {
  match bv {
    BoundValue::Min => w.push(0),
    BoundValue::Value(pv) => {
      w.push(1);
      encode_part_val(w, pv);
    }
    BoundValue::Max => w.push(2),
  }
}

fn decode_bound_val(r: &mut Reader<'_>) -> Result<BoundValue> {
  match r.u8()? {
    0 => Ok(BoundValue::Min),
    1 => Ok(BoundValue::Value(decode_part_val(r)?)),
    2 => Ok(BoundValue::Max),
    _ => Err(corrupt("invalid bound value")),
  }
}

fn encode_part_val(w: &mut Vec<u8>, pv: &PartValue) {
  match pv {
    PartValue::Bool(b) => {
      w.push(0);
      put_bool(w, *b);
    }
    PartValue::Int(i) => {
      w.push(1);
      put_i64(w, *i);
    }
    PartValue::Float(f) => {
      w.push(2);
      put_u64(w, f.get().to_bits());
    }
    PartValue::Text(t) => {
      w.push(3);
      put_str(w, t.as_str());
    }
    PartValue::Bytes(b) => {
      w.push(4);
      put_bytes(w, b.as_ref());
    }
    PartValue::Null => w.push(5),
    PartValue::Uint(u) => {
      w.push(6);
      put_u64(w, *u);
    }
    PartValue::Decimal(d) => {
      w.push(7);
      w.extend_from_slice(&d.mantissa().to_le_bytes());
      put_u32(w, d.scale());
    }
  }
}

fn decode_part_val(r: &mut Reader<'_>) -> Result<PartValue> {
  match r.u8()? {
    0 => Ok(PartValue::Bool(r.bool()?)),
    1 => Ok(PartValue::Int(r.i64()?)),
    2 => Ok(PartValue::Float(FloatKey::new(f64::from_bits(r.u64()?)))),
    3 => Ok(PartValue::Text(r.hip()?)),
    4 => Ok(PartValue::Bytes(r.bytes()?.to_vec().into())),
    5 => Ok(PartValue::Null),
    6 => Ok(PartValue::Uint(r.u64()?)),
    7 => {
      let mantissa = i128::from_le_bytes(r.take_fixed::<16>()?);
      let scale = u32::from_le_bytes(r.take_fixed::<4>()?);
      Ok(PartValue::Decimal(DecimalKey::new(mantissa, scale)))
    }
    _ => Err(corrupt("invalid part value")),
  }
}

/// Strips the PostgreSQL `pg_catalog.` qualifier before the engine-neutral
/// configuration lookup.
pub(crate) fn pg_config_name(raw: &str) -> &str {
  let name = raw.trim();
  match name.as_bytes().get(..11) {
    Some(prefix) if prefix.eq_ignore_ascii_case(b"pg_catalog.") => &name[11..],
    _ => name,
  }
}

const fn ts_config_tag(cfg: TsConfig) -> u8 {
  match cfg {
    TsConfig::Auto => 0,
    TsConfig::Simple => 1,
    TsConfig::English => 2,
    TsConfig::German => 3,
    TsConfig::French => 4,
    TsConfig::Spanish => 5,
    TsConfig::Portuguese => 6,
    TsConfig::Italian => 7,
    TsConfig::Dutch => 8,
    TsConfig::Swedish => 9,
    TsConfig::Turkish => 10,
    TsConfig::Chinese => 11,
    TsConfig::Japanese => 12,
    TsConfig::Korean => 13,
    TsConfig::Russian => 14,
    TsConfig::Arabic => 15,
    TsConfig::Greek => 16,
  }
}

fn ts_config_from_tag(tag: u8) -> Result<TsConfig> {
  Ok(match tag {
    0 => TsConfig::Auto,
    1 => TsConfig::Simple,
    2 => TsConfig::English,
    3 => TsConfig::German,
    4 => TsConfig::French,
    5 => TsConfig::Spanish,
    6 => TsConfig::Portuguese,
    7 => TsConfig::Italian,
    8 => TsConfig::Dutch,
    9 => TsConfig::Swedish,
    10 => TsConfig::Turkish,
    11 => TsConfig::Chinese,
    12 => TsConfig::Japanese,
    13 => TsConfig::Korean,
    14 => TsConfig::Russian,
    15 => TsConfig::Arabic,
    16 => TsConfig::Greek,
    _ => return Err(corrupt("invalid TsConfig tag")),
  })
}

fn put_bool(w: &mut Vec<u8>, val: bool) {
  w.push(u8::from(val));
}

fn put_u32(w: &mut Vec<u8>, val: u32) {
  w.extend_from_slice(&val.to_be_bytes());
}

fn put_u64(w: &mut Vec<u8>, val: u64) {
  w.extend_from_slice(&val.to_be_bytes());
}

fn put_i64(w: &mut Vec<u8>, val: i64) {
  w.extend_from_slice(&val.to_be_bytes());
}

fn put_len(w: &mut Vec<u8>, len: usize) {
  let encoded = u32::try_from(len).unwrap_or(u32::MAX);
  put_u32(w, encoded);
}

fn put_str(w: &mut Vec<u8>, s: &str) {
  put_bytes(w, s.as_bytes());
}

fn put_opt_str(w: &mut Vec<u8>, s: Option<&str>) {
  match s {
    None => w.push(0),
    Some(inner) => {
      w.push(1);
      put_str(w, inner);
    }
  }
}

fn put_opt_u32(w: &mut Vec<u8>, v: Option<u32>) {
  match v {
    None => w.push(0),
    Some(inner) => {
      w.push(1);
      put_u32(w, inner);
    }
  }
}

fn put_opt_u64(w: &mut Vec<u8>, v: Option<u64>) {
  match v {
    None => w.push(0),
    Some(inner) => {
      w.push(1);
      put_u64(w, inner);
    }
  }
}

fn put_bytes(w: &mut Vec<u8>, raw: &[u8]) {
  put_len(w, raw.len());
  w.extend_from_slice(raw);
}

fn corrupt(reason: &'static str) -> Error {
  Error::Config(String::from(reason))
}

struct Reader<'a> {
  buf: &'a [u8],
}

impl<'a> Reader<'a> {
  fn new(buf: &'a [u8]) -> Self {
    Self { buf }
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let (head, tail) = self
      .buf
      .split_at_checked(len)
      .ok_or_else(|| corrupt("truncated embed meta payload"))?;
    self.buf = tail;
    Ok(head)
  }

  fn take_fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
    let raw = self.take(N)?;
    raw
      .try_into()
      .map_err(|_| corrupt("embed meta slice mismatch"))
  }

  fn u8(&mut self) -> Result<u8> {
    Ok(self.take_fixed::<1>()?[0])
  }

  fn bool(&mut self) -> Result<bool> {
    Ok(self.u8()? != 0)
  }

  fn u32(&mut self) -> Result<u32> {
    Ok(u32::from_be_bytes(self.take_fixed::<4>()?))
  }

  fn len(&mut self) -> Result<usize> {
    Ok(self.u32()? as usize)
  }

  fn u64(&mut self) -> Result<u64> {
    Ok(u64::from_be_bytes(self.take_fixed::<8>()?))
  }

  fn i64(&mut self) -> Result<i64> {
    Ok(i64::from_be_bytes(self.take_fixed::<8>()?))
  }

  fn bytes(&mut self) -> Result<&'a [u8]> {
    let len = self.len()?;
    self.take(len)
  }

  fn string(&mut self) -> Result<String> {
    let raw = self.bytes()?;
    from_utf8(raw)
      .map(str::to_owned)
      .map_err(|_| corrupt("invalid utf-8 in embed meta"))
  }

  fn hip(&mut self) -> Result<LocalHipStr<'static>> {
    let s = self.string()?;
    Ok(LocalHipStr::from(s))
  }

  fn opt_hip(&mut self) -> Result<Option<LocalHipStr<'static>>> {
    match self.u8()? {
      0 => Ok(None),
      1 => Ok(Some(self.hip()?)),
      _ => Err(corrupt("invalid opt string tag")),
    }
  }

  fn opt_u32(&mut self) -> Result<Option<u32>> {
    match self.u8()? {
      0 => Ok(None),
      1 => Ok(Some(self.u32()?)),
      _ => Err(corrupt("invalid opt u32 tag")),
    }
  }

  fn opt_u64(&mut self) -> Result<Option<u64>> {
    match self.u8()? {
      0 => Ok(None),
      1 => Ok(Some(self.u64()?)),
      _ => Err(corrupt("invalid opt u64 tag")),
    }
  }
}
