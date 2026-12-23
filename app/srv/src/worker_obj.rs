//! KV-backed object storage adapter for server-side worker bindings.

use core::{fmt::Display, str};

use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ListCursor, ListPage, ListPageReq, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, PutMatch, RangeSpec,
};
use anydb_spi_type::Epoch;

const PREFIX: &[u8] = b"sys/worker/obj/obj/";
const FENCE_PREFIX: &[u8] = b"sys/worker/obj/fence/";
const HEADER_BYTE: usize = 29;

/// Object store view backed by one worker core's KV store.
#[derive(Clone)]
pub struct KvObjStore<B: KvStore> {
  kv: B,
}

fn kv_err(err: impl Display) -> ObjErr {
  ObjErr::Backend(err.to_string().into_boxed_str())
}

fn key_encode(key: &str) -> Vec<u8> {
  let mut out = PREFIX.to_vec();
  out.extend_from_slice(key.as_bytes());
  out
}

fn key_decode(raw: &[u8]) -> Option<ObjKey> {
  let text = str::from_utf8(raw.strip_prefix(PREFIX)?).ok()?;
  ObjKey::parse(text).ok()
}

fn fence_key(scope: &str) -> Vec<u8> {
  let mut out = FENCE_PREFIX.to_vec();
  out.extend_from_slice(scope.as_bytes());
  out
}

fn encode(meta: &ObjMeta, data: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(HEADER_BYTE + data.len());
  out.extend_from_slice(&meta.version.to_le_bytes());
  out.extend_from_slice(&meta.etag.to_le_bytes());
  out.push(meta.checksum.alg.tag());
  out.extend_from_slice(&meta.checksum.value.to_le_bytes());
  out.extend_from_slice(&meta.epoch.get().to_le_bytes());
  out.extend_from_slice(data);
  out
}

fn decode(key: ObjKey, raw: &[u8]) -> ObjResult<(ObjMeta, Vec<u8>)> {
  if raw.len() < HEADER_BYTE {
    return Err(ObjErr::Corrupt {
      expected: HEADER_BYTE as u32,
      actual: raw.len() as u32,
    });
  }
  let (Ok(v), Ok(e), Ok(c), Ok(p)) = (
    raw[0..8].try_into(),
    raw[8..16].try_into(),
    raw[17..21].try_into(),
    raw[21..29].try_into(),
  ) else {
    return Err(ObjErr::Corrupt {
      expected: HEADER_BYTE as u32,
      actual: raw.len() as u32,
    });
  };
  let version = u64::from_le_bytes(v);
  let etag = u64::from_le_bytes(e);
  let alg = ChecksumAlg::from_tag(raw[16])?;
  let value = u32::from_le_bytes(c);
  let epoch = Epoch::new(u64::from_le_bytes(p));
  let data = raw[HEADER_BYTE..].to_vec();
  let meta = ObjMeta::new(
    key,
    data.len() as u64,
    etag,
    Checksum::new(alg, value),
    epoch,
    version,
  );
  Ok((meta, data))
}

fn end_of_prefix(prefix: &[u8]) -> Vec<u8> {
  let mut end = prefix.to_vec();
  while let Some(last) = end.pop() {
    if last != 0xff {
      end.push(last + 1);
      return end;
    }
  }
  Vec::new()
}

impl<B: KvStore> KvObjStore<B> {
  /// Wraps one KV store backend as an object store.
  pub const fn new(kv: B) -> Self {
    Self { kv }
  }

  async fn read_entry(&self, key: &ObjKey) -> ObjResult<Option<(ObjMeta, Vec<u8>)>> {
    let raw = self
      .kv
      .get(&key_encode(key.as_str()), None, None)
      .await
      .map_err(kv_err)?;
    match raw {
      Some(bytes) => Ok(Some(decode(key.clone(), &bytes)?)),
      None => Ok(None),
    }
  }

  async fn list_scan(&self, start: Vec<u8>, end: Vec<u8>, limit: usize) -> ObjResult<Vec<ObjMeta>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let pair_li = self
      .kv
      .scan(&KeyRange::forward(start, end, limit), None, None)
      .await
      .map_err(kv_err)?;
    let mut out = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      let Some(key) = key_decode(&pair.key) else {
        continue;
      };
      let (meta, _) = decode(key, &pair.val)?;
      out.push(meta);
    }
    Ok(out)
  }
}

impl<B: KvStore> ObjStore for KvObjStore<B> {
  async fn put(&self, key: &ObjKey, data: &[u8], put_cond: PutCond) -> ObjResult<ObjMeta> {
    let epoch = if let Some(fence) = &put_cond.fence {
      let raw = self
        .kv
        .get(&fence_key(&fence.scope), None, None)
        .await
        .map_err(kv_err)?;
      let current = raw
        .as_deref()
        .and_then(|bytes| bytes.try_into().ok())
        .map(u64::from_be_bytes)
        .unwrap_or(0);
      if fence.epoch.get() < current {
        return Err(ObjErr::StaleEpoch {
          expected: Epoch::new(current),
          actual: fence.epoch,
        });
      }
      fence.epoch
    } else {
      Epoch::new(0)
    };
    let (write_cond, version) = match put_cond.match_cond {
      PutMatch::Overwrite => (
        WriteCond::None,
        u64::from(Checksum::crc32c(data).value).max(1),
      ),
      PutMatch::IfAbsent => (
        WriteCond::IfAbsent,
        u64::from(Checksum::crc32c(data).value).max(1),
      ),
      PutMatch::IfVersion(expected) => {
        let actual = self
          .read_entry(key)
          .await?
          .map_or(0, |(meta, _)| meta.version);
        if actual != expected {
          return Err(ObjErr::VersionConflict { expected, actual });
        }
        let cond = if expected == 0 {
          WriteCond::IfAbsent
        } else {
          WriteCond::IfPresent
        };
        (cond, expected.saturating_add(1).max(1))
      }
    };
    let checksum = Checksum::crc32c(data);
    let meta = ObjMeta::new(
      key.clone(),
      data.len() as u64,
      ihash::hash64(data),
      checksum,
      epoch,
      version,
    );
    let item = WriteItem {
      key: key_encode(key.as_str()),
      op: WriteOp::Put(encode(&meta, data)),
      cond: write_cond,
    };
    self.kv.write_batch(&[item], None).await.map_err(|err| {
      if matches!(err, anydb_spi_kv::KvErr::AlreadyExists) {
        ObjErr::AlreadyExists
      } else {
        kv_err(err)
      }
    })?;
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    let (_, data) = self.read_entry(key).await?.ok_or(ObjErr::NotFound)?;
    Ok(data)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let data = self.get(key).await?;
    let (start, end) = range.resolve(data.len() as u64)?;
    Ok(data[start as usize..end as usize].to_vec())
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    let (meta, _) = self.read_entry(key).await?.ok_or(ObjErr::NotFound)?;
    Ok(meta)
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    if self.read_entry(key).await?.is_none() {
      return Ok(false);
    }
    let item = WriteItem {
      key: key_encode(key.as_str()),
      op: WriteOp::Delete,
      cond: WriteCond::None,
    };
    self.kv.write_batch(&[item], None).await.map_err(kv_err)?;
    Ok(true)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let raw = self
      .kv
      .get(&fence_key(scope), None, None)
      .await
      .map_err(kv_err)?;
    let current = raw
      .as_deref()
      .and_then(|bytes| bytes.try_into().ok())
      .map(u64::from_be_bytes)
      .unwrap_or(0);
    if epoch.get() < current {
      return Err(ObjErr::StaleEpoch {
        expected: Epoch::new(current),
        actual: epoch,
      });
    }
    let item = WriteItem {
      key: fence_key(scope),
      op: WriteOp::Put(epoch.get().to_be_bytes().to_vec()),
      cond: WriteCond::None,
    };
    self.kv.write_batch(&[item], None).await.map_err(kv_err)?;
    Ok(epoch)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let mut start = PREFIX.to_vec();
    start.extend_from_slice(req.prefix.as_bytes());
    if let Some(cursor) = &req.start_after {
      let mut cursor_key = PREFIX.to_vec();
      cursor_key.extend_from_slice(cursor.as_str().as_bytes());
      cursor_key.push(0);
      if cursor_key > start {
        start = cursor_key;
      }
    }
    let end = end_of_prefix(&{
      let mut prefix = PREFIX.to_vec();
      prefix.extend_from_slice(req.prefix.as_bytes());
      prefix
    });
    let mut item_li = self
      .list_scan(start, end, req.limit.saturating_add(1))
      .await?;
    let truncated = item_li.len() > req.limit;
    if truncated {
      item_li.truncate(req.limit);
    }
    let next_cursor = if truncated {
      item_li
        .last()
        .map(|meta| ListCursor::new(meta.key.as_str()))
    } else {
      None
    };
    Ok(ListPage {
      item_li,
      next_cursor,
      truncated,
    })
  }
}
