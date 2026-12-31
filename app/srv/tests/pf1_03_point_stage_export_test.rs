//! PF1_03 admin export of point-lookup stage percentiles and sample counts.

use anydb_srv::admin::{
  POINT_STAGE_KIND_LI, POINT_STAGE_LI, PointStageSnapshot, append_point_stage_metrics,
};

#[test]
fn admin_render_exports_five_stages_percentiles_and_samples() {
  let mut snapshot = PointStageSnapshot::default();
  snapshot.bucket_li[0][0][1] = 7;
  snapshot.bucket_li[1][2][1] = 3;
  let mut body = String::new();
  append_point_stage_metrics(&mut body, &snapshot);
  for kind in POINT_STAGE_KIND_LI {
    for stage in POINT_STAGE_LI {
      for metric in [
        "anydb_point_stage_p50_microseconds",
        "anydb_point_stage_p95_microseconds",
        "anydb_point_stage_p99_microseconds",
        "anydb_point_stage_sample_total",
      ] {
        let needle = format!("{metric}{{kind=\"{kind}\",stage=\"{stage}\"}}");
        assert!(body.contains(&needle), "missing `{needle}` in:\n{body}");
      }
    }
  }
  assert!(body.contains("anydb_point_stage_sample_total{kind=\"eq\",stage=\"wire_read\"} 7"));
  assert!(
    body.contains("anydb_point_stage_p50_microseconds{kind=\"in\",stage=\"kv_route_rpc\"} 2")
  );
}
