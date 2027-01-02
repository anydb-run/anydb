//! Current-object single-key loading, placement checks, and post-commit stat helpers.

use anydb_obj_s3::{BlobRef, ObjectCurrentRecord, Placement, key::object_current_key};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};

use super::{
  ObjStatDelta, ObjectExtraMeta, OrphanBlob, S3Store, ScopedBlobCoord, decode_meta, internal_err,
};
use crate::{
  error::{S3Error, S3Result, retry_s3_kv},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Verifies payload placement invariants between a blob reference and its coordinate.
fn validate_blob_placement(
  placement: Placement,
  blob_ref: Option<&BlobRef>,
  blob_coord: Option<&ScopedBlobCoord>,
) -> S3Result<()> {
  if placement == Placement::Inline {
    return if blob_coord.is_some() {
      Err(internal_err(
        "inline object carries out-of-line blob coordinate",
      ))
    } else {
      Ok(())
    };
  }
  let (Some(bref), Some(coord)) = (blob_ref, blob_coord) else {
    return Err(internal_err(
      "out-of-line object missing blob reference or coordinate",
    ));
  };
  if bref.blob_id != coord.ver {
    return Err(internal_err(
      "blob reference id does not match blob coordinate",
    ));
  }
  Ok(())
}

/// Verifies placement, size, blob locator, and optional `PartManifest` invariants.
pub(crate) fn validate_placement_extra_pair(
  placement: Placement,
  size_byte: u64,
  blob_ref: Option<&BlobRef>,
  ex: Option<&ObjectExtraMeta>,
) -> S3Result<()> {
  match ex {
    Some(extra) => {
      if let Some(manifest) = extra.part_manifest() {
        return manifest.validate(
          placement == Placement::Strip,
          size_byte,
          blob_ref.is_some(),
          extra.blob_coord.is_some(),
        );
      }
      validate_blob_placement(placement, blob_ref, extra.blob_coord.as_ref())
    }
    None if placement == Placement::Inline => Ok(()),
    None => Err(internal_err(
      "missing ObjectExtraMeta for out-of-line object",
    )),
  }
}

/// Verifies that a current object row and its extra metadata describe one payload placement.
pub fn validate_current_extra_pair(
  cur: &ObjectCurrentRecord,
  ex: Option<&ObjectExtraMeta>,
) -> S3Result<()> {
  validate_placement_extra_pair(cur.placement, cur.size_byte, cur.blob_ref.as_ref(), ex)
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Best-effort cleanup of unreferenced `ObjStore` keys after transaction commit/abort.
  pub(crate) async fn delete_orphan_blobs(&self, blobs: Vec<OrphanBlob>) {
    for blob in blobs {
      if let Err(err) = self.reclaim_orphan_blob(&blob).await {
        log::warn!(
          "s3 orphan blob delete failed ({}): {}",
          blob.obj_key().as_str(),
          err.message()
        );
      }
    }
  }

  /// Records signed pack and blob-reference storage stat deltas after a successful KV commit.
  pub(crate) async fn apply_obj_stat_delta(&self, delta: ObjStatDelta) {
    if delta.is_zero() {
      return;
    }
    if delta.pack_total_delta != 0 || delta.pack_live_delta != 0 {
      self
        .obj
        .record_pack_stat_delta(delta.pack_total_delta, delta.pack_live_delta);
    }
    if delta.dedup_logical_delta != 0 || delta.dedup_unique_delta != 0 {
      self
        .obj
        .record_blob_ref_delta(delta.dedup_logical_delta, delta.dedup_unique_delta);
    }
  }

  /// Loads `ObjectCurrentRecord` and required inline `ObjectExtraMeta` in one KV point read.
  pub(crate) async fn load_current_object(
    &self,
    bucket_id: u64,
    key: &str,
  ) -> S3Result<Option<(ObjectCurrentRecord, Option<ObjectExtraMeta>)>> {
    let kv = self.plane.store();
    let cur_key = object_current_key(bucket_id, key);
    let Some(cur_raw) = retry_s3_kv(8, || async {
      kv.get(&cur_key, None, None).await.map_err(S3Error::from)
    })
    .await?
    else {
      return Ok(None);
    };
    let cur: ObjectCurrentRecord = decode_meta(&cur_raw, "corrupt ObjectCurrentRecord")?;
    if (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) == 0 {
      return Err(internal_err(
        "ObjectCurrentRecord missing inline ObjectExtraMeta flag",
      ));
    }
    let ex: ObjectExtraMeta = decode_meta(&cur.http_meta_raw, "corrupt ObjectExtraMeta")?;
    validate_current_extra_pair(&cur, Some(&ex))?;
    Ok(Some((cur, Some(ex))))
  }
}
