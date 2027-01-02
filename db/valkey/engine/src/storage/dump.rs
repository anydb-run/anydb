//! Single-key `DUMP` and `RESTORE` commands backed by the shared RDB value codec.
//!
//! Exports reuse `anydb_valkey_repl::encode_dump_value` so serialized payloads
//! match the standard Valkey RDB single-value wire format (type byte, body,
//! 2-byte little-endian RDB version, and 8-byte little-endian CRC-64). Imports
//! validate payload bounds, version compatibility, CRC-64 integrity, and option
//! constraints before installing the decoded value atomically through
//! `Batch::put_snapshot_value`.

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::{
  DEFAULT_RDB_BUFFER_BYTES, DEFAULT_RDB_ELEMENT_CNT, DEFAULT_RDB_STRING_BYTES, DUMP_CHECKSUM_LEN,
  DUMP_VERSION_LEN, DumpError, HashField, RDB_TYPE_HASH, RDB_TYPE_LIST, RDB_TYPE_SET,
  RDB_TYPE_ZSET_2, RdbVersion, RdbWriter, SnapshotValue, decode_dump_value, encode_dump_value,
};

use super::{
  Batch, Failure, HASH_SUBKEY_TAG, INTEGER, OK, Result, SYNTAX, TAG_HASH, TAG_LIST, TAG_SET,
  TAG_STRING, TAG_ZSET, decode_instance_head, decode_instance_head_ext,
  inline_pack::{
    ENC_INLINE, decode_inline_hash, decode_inline_list, decode_inline_set, decode_inline_zset,
  },
  instance_subkey_prefix, key,
  list::decode_list_head,
  number, prefix_end,
  set::SET_SUBKEY_TAG,
  split,
  zset::{ZSET_SCORE_TAG, parse_score_subkey},
};

/// Byte width of the RDB version and CRC-64 trailer appended to every `DUMP` payload.
const DUMP_TRAILER_LEN: usize = DUMP_VERSION_LEN + DUMP_CHECKSUM_LEN;
/// Maximum subkeys fetched per paginated KV scan page while exporting a collection.
const DUMP_SCAN_PAGE_SIZE: usize = 1024;
/// Upper bound on serialized `DUMP`/`RESTORE` payload size.
const MAX_DUMP_PAYLOAD_BYTES: usize = DEFAULT_RDB_BUFFER_BYTES;
/// Upper bound on one key, field, value, or element payload byte length.
const MAX_DUMP_STRING_BYTES: usize = DEFAULT_RDB_STRING_BYTES;
/// Upper bound on element count exported inside one collection value.
const MAX_DUMP_ELEMENTS: u64 = DEFAULT_RDB_ELEMENT_CNT;
/// Byte width of a binary IEEE-754 double score in `RDB_TYPE_ZSET_2`.
const ZSET_SCORE_WIRE_BYTES: usize = 8;

const BUSY_KEY: Failure = Failure::Command("BUSYKEY Target key name already exists.");
const INVALID_TTL: Failure = Failure::Command("ERR Invalid TTL value, must be >= 0");
const DUMP_PAYLOAD_ERR: Failure =
  Failure::Command("ERR DUMP payload version or checksum are wrong");
const DUMP_TOO_LARGE: Failure = Failure::Command("ERR DUMP payload exceeds size limit");
const INVALID_IDLETIME: Failure = Failure::Command("ERR Invalid IDLETIME value, must be >= 0");
const INVALID_FREQ: Failure = Failure::Command("ERR Invalid FREQ value, must be >= 0 and <= 255");
const UNSUPPORTED_IDLETIME: Failure = Failure::Command("ERR IDLETIME option is not supported");
const UNSUPPORTED_FREQ: Failure = Failure::Command("ERR FREQ option is not supported");
const UNSUPPORTED_TYPE: Failure =
  Failure::Command("ERR DUMP/RESTORE does not support this data type");
const UNSUPPORTED_FIELD_TTL: Failure =
  Failure::Command("ERR RESTORE does not support hash field expiration");

/// Single-key snapshot export/import commands dispatched through `Batch`.
#[derive(Clone, Copy)]
pub(super) enum DumpCmd {
  Dump,
  Restore,
}

#[derive(Clone, Copy, Default)]
struct RestoreOpts {
  replace: bool,
  absttl: bool,
  idletime: bool,
  freq: bool,
}

enum RestoreExpiry {
  Persist,
  AtMs(u64),
  AlreadyExpired,
}

const fn rdb_len_bytes(len: u64) -> usize {
  if len < (1 << 6) {
    1
  } else if len < (1 << 14) {
    2
  } else if len <= u32::MAX as u64 {
    5
  } else {
    9
  }
}

struct DumpBudget {
  elements: u64,
  bytes: usize,
}

impl DumpBudget {
  const fn new() -> Self {
    Self {
      elements: 0,
      bytes: 0,
    }
  }

  fn add_element(&mut self) -> Result<()> {
    self.elements = self.elements.checked_add(1).ok_or(DUMP_TOO_LARGE)?;
    if self.elements > MAX_DUMP_ELEMENTS {
      return Err(DUMP_TOO_LARGE);
    }
    Ok(())
  }

  fn add_fixed(&mut self, len: usize) -> Result<()> {
    self.bytes = self.bytes.checked_add(len).ok_or(DUMP_TOO_LARGE)?;
    if self.bytes > MAX_DUMP_PAYLOAD_BYTES {
      return Err(DUMP_TOO_LARGE);
    }
    Ok(())
  }

  fn add_len(&mut self, len: u64) -> Result<()> {
    self.add_fixed(rdb_len_bytes(len))
  }

  fn add_string(&mut self, raw: &[u8]) -> Result<()> {
    if raw.len() > MAX_DUMP_STRING_BYTES {
      return Err(DUMP_TOO_LARGE);
    }
    self.add_len(raw.len() as u64)?;
    self.add_fixed(raw.len())
  }
}

fn advance_scan_cursor(batch: &KvBatch, end: &[u8]) -> Result<Vec<u8>> {
  let last = batch
    .iter()
    .last()
    .map(|(raw_key, _)| raw_key)
    .ok_or(Failure::Storage)?;
  // Append 0x00 so prefix-overlapping fields or members (e.g. `a\0`) are never skipped.
  let mut next = last.to_vec();
  next.push(0);
  if !end.is_empty() && next.as_slice() >= end {
    return Err(Failure::Storage);
  }
  Ok(next)
}

fn parse_restore_opts(args: &[CmdArg<'_>]) -> Result<RestoreOpts> {
  let mut opts = RestoreOpts::default();
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    let token = arg.as_bytes();
    if token.eq_ignore_ascii_case(b"REPLACE") {
      opts.replace = true;
    } else if token.eq_ignore_ascii_case(b"ABSTTL") {
      opts.absttl = true;
    } else if token.eq_ignore_ascii_case(b"IDLETIME") {
      if opts.freq {
        return Err(SYNTAX);
      }
      let raw = iter.next().ok_or(SYNTAX)?.as_bytes();
      let idle = number::<i64>(raw)?;
      if idle < 0 {
        return Err(INVALID_IDLETIME);
      }
      opts.idletime = true;
    } else if token.eq_ignore_ascii_case(b"FREQ") {
      if opts.idletime {
        return Err(SYNTAX);
      }
      let raw = iter.next().ok_or(SYNTAX)?.as_bytes();
      let freq = number::<i64>(raw)?;
      if !(0..=255).contains(&freq) {
        return Err(INVALID_FREQ);
      }
      opts.freq = true;
    } else {
      return Err(SYNTAX);
    }
  }
  // Reject eviction metadata options explicitly because this engine has no LRU/LFU eviction.
  if opts.idletime {
    return Err(UNSUPPORTED_IDLETIME);
  }
  if opts.freq {
    return Err(UNSUPPORTED_FREQ);
  }
  Ok(opts)
}

fn resolve_restore_expiry(ttl: i64, absttl: bool, now: u64) -> Result<RestoreExpiry> {
  if ttl < 0 {
    return Err(INVALID_TTL);
  }
  if ttl == 0 {
    return Ok(RestoreExpiry::Persist);
  }
  if absttl {
    let at = u64::try_from(ttl).map_err(|_| INVALID_TTL)?;
    return Ok(if at <= now {
      RestoreExpiry::AlreadyExpired
    } else {
      RestoreExpiry::AtMs(at)
    });
  }
  let now_i = i64::try_from(now).map_err(|_| INTEGER)?;
  let at = now_i.checked_add(ttl).ok_or(INTEGER)?;
  Ok(RestoreExpiry::AtMs(u64::try_from(at).map_err(|_| INTEGER)?))
}

fn validate_snapshot_value(value: &SnapshotValue) -> Result<()> {
  match value {
    SnapshotValue::String(_) | SnapshotValue::List(_) | SnapshotValue::Set(_) => Ok(()),
    SnapshotValue::Hash(fields) => {
      if fields.iter().any(|field| field.expire_at_ms.is_some()) {
        return Err(UNSUPPORTED_FIELD_TTL);
      }
      Ok(())
    }
    SnapshotValue::ZSet(items) => {
      if items.iter().any(|item| item.score.is_nan()) {
        return Err(DUMP_PAYLOAD_ERR);
      }
      Ok(())
    }
    SnapshotValue::Stream(_) | SnapshotValue::PathHash(_) => Err(UNSUPPORTED_TYPE),
  }
}

fn decode_validated_dump(payload: &[u8]) -> Result<SnapshotValue> {
  if payload.len() > MAX_DUMP_PAYLOAD_BYTES {
    return Err(DUMP_TOO_LARGE);
  }
  let value = decode_dump_value(payload).map_err(|err| match err {
    DumpError::Check | DumpError::Format => DUMP_PAYLOAD_ERR,
  })?;
  validate_snapshot_value(&value)?;
  Ok(value)
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Dispatches `DUMP` or `RESTORE` inside the active transaction.
  pub(super) async fn dump_cmd(&mut self, cmd: DumpCmd, args: &[CmdArg<'_>]) -> Result<Reply> {
    match cmd {
      DumpCmd::Dump => self.exec_dump(args).await,
      DumpCmd::Restore => self.exec_restore(args).await,
    }
  }

  async fn exec_dump(&self, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 1 {
      return Err(SYNTAX);
    }
    let k = key(self.head, args[0].as_bytes());
    let Some(raw) = self.txn.get(&k, None).await? else {
      return Ok(Reply::NullBulk);
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(Reply::NullBulk);
    }
    let mut budget = DumpBudget::new();
    // Reserve the 1-byte RDB object type and 10-byte version+CRC64 trailer up front.
    budget.add_fixed(1 + DUMP_TRAILER_LEN)?;
    let payload = match tag {
      TAG_STRING => {
        budget.add_string(body)?;
        let value = SnapshotValue::String(body.to_vec());
        encode_dump_value(&value).map_err(|_| Failure::Storage)?
      }
      TAG_HASH => {
        let Some(payload) = self.stream_dump_hash(&k, body, &mut budget).await? else {
          return Ok(Reply::NullBulk);
        };
        payload
      }
      TAG_LIST => self.stream_dump_list(&k, body, &mut budget).await?,
      TAG_SET => self.stream_dump_set(&k, body, &mut budget).await?,
      TAG_ZSET => self.stream_dump_zset(&k, body, &mut budget).await?,
      _ => return Err(UNSUPPORTED_TYPE),
    };
    if payload.len() > MAX_DUMP_PAYLOAD_BYTES {
      return Err(DUMP_TOO_LARGE);
    }
    Ok(Reply::Bulk(payload))
  }

  async fn exec_restore(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 3 {
      return Err(SYNTAX);
    }
    let opts = parse_restore_opts(&args[3..])?;
    let k = key(self.head, args[0].as_bytes());
    let old = self.txn.get(&k, None).await?;
    let (old_expiry, has_live_old) = match old.as_deref() {
      None => (0, false),
      Some(raw) => {
        let (expiry, ..) = split(raw)?;
        (expiry, expiry == 0 || expiry > self.now)
      }
    };
    if has_live_old && !opts.replace {
      return Err(BUSY_KEY);
    }
    let ttl = number::<i64>(args[1].as_bytes())?;
    if ttl < 0 {
      return Err(INVALID_TTL);
    }
    let value = decode_validated_dump(args[2].as_bytes())?;
    let expiry = match resolve_restore_expiry(ttl, opts.absttl, self.now)? {
      RestoreExpiry::Persist => 0,
      RestoreExpiry::AtMs(at) => at,
      RestoreExpiry::AlreadyExpired => {
        if old.is_some() {
          self.delete_main_key(k, old_expiry)?;
        }
        return Ok(Reply::status(OK));
      }
    };
    // Collection overwrites allocate a fresh random 128-bit instance id inside
    // this transaction so old subkeys can never shadow the restored value.
    self.delete_expire_index(&k, old_expiry)?;
    let stored = self.put_snapshot_value(k.clone(), &value, expiry).await?;
    if !stored && old.is_some() {
      self.delete(k)?;
    }
    Ok(Reply::status(OK))
  }

  async fn stream_dump_hash(
    &self,
    k: &[u8],
    body: &[u8],
    budget: &mut DumpBudget,
  ) -> Result<Option<Vec<u8>>> {
    if body.first().copied() == Some(ENC_INLINE) {
      let entries = decode_inline_hash(body)?;
      budget.add_len(entries.len() as u64)?;
      let mut writer = RdbWriter::new_value(RdbVersion::V81);
      writer.begin_dump_collection(RDB_TYPE_HASH, entries.len() as u64);
      for (field, val) in &entries {
        budget.add_element()?;
        budget.add_string(field)?;
        budget.add_string(val)?;
        writer.write_dump_bytes(field);
        writer.write_dump_bytes(val);
      }
      return Ok(Some(writer.finish_dump()));
    }
    let (instance, len, has_field_ttl) = decode_instance_head_ext(body)?;
    if len == 0 {
      return Err(Failure::Storage);
    }
    let limit = usize::try_from(len).map_err(|_| Failure::Storage)?;
    let prefix = instance_subkey_prefix(k, HASH_SUBKEY_TAG, instance);
    let end = prefix_end(&prefix);
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    let mut scanned = 0_usize;
    if !has_field_ttl {
      budget.add_len(len)?;
      let mut writer = RdbWriter::new_value(RdbVersion::V81);
      writer.begin_dump_collection(RDB_TYPE_HASH, len);
      loop {
        let remaining = limit.checked_sub(scanned).ok_or(Failure::Storage)?;
        let status = self
          .txn
          .scan_into(
            &KeyRange::forward(cursor, end.clone(), remaining.min(DUMP_SCAN_PAGE_SIZE)),
            &mut batch,
            None,
          )
          .await?;
        for (raw_key, raw_val) in batch.iter() {
          let field = raw_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Failure::Storage)?;
          budget.add_element()?;
          budget.add_string(field)?;
          budget.add_string(raw_val)?;
          writer.write_dump_bytes(field);
          writer.write_dump_bytes(raw_val);
          scanned = scanned.checked_add(1).ok_or(Failure::Storage)?;
          if scanned > limit {
            return Err(Failure::Storage);
          }
        }
        match status {
          ScanStatus::Exhausted => break,
          ScanStatus::More(_) => {
            if scanned == limit {
              return Err(Failure::Storage);
            }
            cursor = advance_scan_cursor(&batch, &end)?;
          }
        }
      }
      if scanned as u64 != len {
        return Err(Failure::Storage);
      }
      return Ok(Some(writer.finish_dump()));
    }
    let mut fields = Vec::with_capacity(limit.min(64));
    loop {
      let remaining = limit.checked_sub(scanned).ok_or(Failure::Storage)?;
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor, end.clone(), remaining.min(DUMP_SCAN_PAGE_SIZE)),
          &mut batch,
          None,
        )
        .await?;
      let mut page_fields = Vec::with_capacity(batch.len());
      let mut page_vals = Vec::with_capacity(batch.len());
      for (raw_key, raw_val) in batch.iter() {
        let field = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?;
        page_fields.push(field);
        page_vals.push(raw_val);
      }
      scanned = scanned
        .checked_add(page_fields.len())
        .ok_or(Failure::Storage)?;
      if scanned > limit {
        return Err(Failure::Storage);
      }
      let expiries = if !page_fields.is_empty() {
        Some(
          self
            .batch_load_field_expiries(k, instance, &page_fields)
            .await?,
        )
      } else {
        None
      };
      for (idx, (&field, &raw_val)) in page_fields.iter().zip(page_vals.iter()).enumerate() {
        let expired = expiries
          .as_ref()
          .and_then(|list| list[idx])
          .is_some_and(|ts| ts <= self.now);
        if expired {
          continue;
        }
        budget.add_element()?;
        budget.add_string(field)?;
        budget.add_string(raw_val)?;
        fields.push(HashField {
          field: field.to_vec(),
          value: raw_val.to_vec(),
          expire_at_ms: None,
        });
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          if scanned == limit {
            return Err(Failure::Storage);
          }
          cursor = advance_scan_cursor(&batch, &end)?;
        }
      }
    }
    if scanned as u64 != len {
      return Err(Failure::Storage);
    }
    if fields.is_empty() {
      return Ok(None);
    }
    budget.add_len(fields.len() as u64)?;
    let mut writer = RdbWriter::new_value(RdbVersion::V81);
    writer.begin_dump_collection(RDB_TYPE_HASH, fields.len() as u64);
    for field in &fields {
      writer.write_dump_bytes(&field.field);
      writer.write_dump_bytes(&field.value);
    }
    Ok(Some(writer.finish_dump()))
  }

  async fn stream_dump_list(
    &self,
    k: &[u8],
    body: &[u8],
    budget: &mut DumpBudget,
  ) -> Result<Vec<u8>> {
    if body.first().copied() == Some(ENC_INLINE) {
      let items = decode_inline_list(body)?;
      budget.add_len(items.len() as u64)?;
      let mut writer = RdbWriter::new_value(RdbVersion::V81);
      writer.begin_dump_collection(RDB_TYPE_LIST, items.len() as u64);
      for item in &items {
        budget.add_element()?;
        budget.add_string(item)?;
        writer.write_dump_bytes(item);
      }
      return Ok(writer.finish_dump());
    }
    let head = decode_list_head(0, body)?;
    budget.add_len(head.len)?;
    let mut writer = RdbWriter::new_value(RdbVersion::V81);
    writer.begin_dump_collection(RDB_TYPE_LIST, head.len);
    let mut written = 0_u64;
    let mut idx = head.head_chunk;
    loop {
      let (chunk_items, _) = self.load_list_chunk(k, head.instance, idx).await?;
      for item in &chunk_items {
        budget.add_element()?;
        budget.add_string(item)?;
        writer.write_dump_bytes(item);
        written = written.checked_add(1).ok_or(Failure::Storage)?;
      }
      if written > head.len {
        return Err(Failure::Storage);
      }
      if idx == head.tail_chunk {
        break;
      }
      idx = idx.checked_add(1).ok_or(Failure::Storage)?;
    }
    if written != head.len {
      return Err(Failure::Storage);
    }
    Ok(writer.finish_dump())
  }

  async fn stream_dump_set(
    &self,
    k: &[u8],
    body: &[u8],
    budget: &mut DumpBudget,
  ) -> Result<Vec<u8>> {
    if body.first().copied() == Some(ENC_INLINE) {
      let members = decode_inline_set(body)?;
      budget.add_len(members.len() as u64)?;
      let mut writer = RdbWriter::new_value(RdbVersion::V81);
      writer.begin_dump_collection(RDB_TYPE_SET, members.len() as u64);
      for member in &members {
        budget.add_element()?;
        budget.add_string(member)?;
        writer.write_dump_bytes(member);
      }
      return Ok(writer.finish_dump());
    }
    let (instance, len) = decode_instance_head(body)?;
    if len == 0 {
      return Err(Failure::Storage);
    }
    budget.add_len(len)?;
    let limit = usize::try_from(len).map_err(|_| Failure::Storage)?;
    let prefix = instance_subkey_prefix(k, SET_SUBKEY_TAG, instance);
    let end = prefix_end(&prefix);
    let mut writer = RdbWriter::new_value(RdbVersion::V81);
    writer.begin_dump_collection(RDB_TYPE_SET, len);
    let mut written = 0_usize;
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    loop {
      let remaining = limit.checked_sub(written).ok_or(Failure::Storage)?;
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor, end.clone(), remaining.min(DUMP_SCAN_PAGE_SIZE)),
          &mut batch,
          None,
        )
        .await?;
      for (raw_key, _) in batch.iter() {
        let member = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?;
        budget.add_element()?;
        budget.add_string(member)?;
        writer.write_dump_bytes(member);
        written = written.checked_add(1).ok_or(Failure::Storage)?;
      }
      if written > limit {
        return Err(Failure::Storage);
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          if written == limit {
            return Err(Failure::Storage);
          }
          cursor = advance_scan_cursor(&batch, &end)?;
        }
      }
    }
    if written as u64 != len {
      return Err(Failure::Storage);
    }
    Ok(writer.finish_dump())
  }

  async fn stream_dump_zset(
    &self,
    k: &[u8],
    body: &[u8],
    budget: &mut DumpBudget,
  ) -> Result<Vec<u8>> {
    if body.first().copied() == Some(ENC_INLINE) {
      let items = decode_inline_zset(body)?;
      budget.add_len(items.len() as u64)?;
      let mut writer = RdbWriter::new_value(RdbVersion::V81);
      writer.begin_dump_collection(RDB_TYPE_ZSET_2, items.len() as u64);
      for (member, score) in &items {
        budget.add_element()?;
        budget.add_string(member)?;
        budget.add_fixed(ZSET_SCORE_WIRE_BYTES)?;
        writer
          .write_dump_zset_item(member, *score)
          .map_err(|_| Failure::Storage)?;
      }
      return Ok(writer.finish_dump());
    }
    let (instance, len) = decode_instance_head(body)?;
    if len == 0 {
      return Err(Failure::Storage);
    }
    budget.add_len(len)?;
    let limit = usize::try_from(len).map_err(|_| Failure::Storage)?;
    let prefix = instance_subkey_prefix(k, ZSET_SCORE_TAG, instance);
    let end = prefix_end(&prefix);
    let mut writer = RdbWriter::new_value(RdbVersion::V81);
    writer.begin_dump_collection(RDB_TYPE_ZSET_2, len);
    let mut written = 0_usize;
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    loop {
      let remaining = limit.checked_sub(written).ok_or(Failure::Storage)?;
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor, end.clone(), remaining.min(DUMP_SCAN_PAGE_SIZE)),
          &mut batch,
          None,
        )
        .await?;
      for (raw_key, _) in batch.iter() {
        let (score, member) = parse_score_subkey(&prefix, raw_key)?;
        budget.add_element()?;
        budget.add_string(member)?;
        budget.add_fixed(ZSET_SCORE_WIRE_BYTES)?;
        writer
          .write_dump_zset_item(member, score)
          .map_err(|_| Failure::Storage)?;
        written = written.checked_add(1).ok_or(Failure::Storage)?;
      }
      if written > limit {
        return Err(Failure::Storage);
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          if written == limit {
            return Err(Failure::Storage);
          }
          cursor = advance_scan_cursor(&batch, &end)?;
        }
      }
    }
    if written as u64 != len {
      return Err(Failure::Storage);
    }
    Ok(writer.finish_dump())
  }
}
