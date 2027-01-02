//! GV7_11: `normalize_sql_key` preserves bit/hex/unicode string literals and
//! types overflowing integers as `Numeric`.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_plan::{
  PlanCache, PlanId, PlanIr, PlanKey, PlanScope, normalize_sql_key, normalize_sql_key_with_guc,
  plan_cache::guc_bits,
};
use anydb_spi_type::{EngineId, SqlType};

#[test]
fn gv7_11_preserves_prefixed_string_literals_without_syntax_corruption() {
  for sql in [
    "SELECT B'1010'",
    "SELECT b'01'",
    "SELECT X'DEAD'",
    "SELECT x'ff'",
    "SELECT U&'d\\0061t\\+000061'",
  ] {
    let norm = normalize_sql_key(sql);
    assert_eq!(norm.text, sql);
    assert!(norm.param_type_li.is_empty());
    assert!(norm.param_text_li.is_empty());
  }
}

#[test]
fn gv7_11_distinguishes_int8_numeric_and_float8_literals() {
  let int_q = normalize_sql_key("SELECT * FROM t WHERE id = 42");
  assert_eq!(int_q.text, "SELECT * FROM t WHERE id = $1");
  assert_eq!(int_q.param_type_li, vec![SqlType::Int8]);

  let big_q = normalize_sql_key("SELECT * FROM t WHERE id = 99999999999999999999999");
  assert_eq!(big_q.text, "SELECT * FROM t WHERE id = $1");
  assert_eq!(big_q.param_type_li, vec![SqlType::Numeric]);

  let float_q = normalize_sql_key("SELECT * FROM t WHERE score = 3.5");
  assert_eq!(float_q.text, "SELECT * FROM t WHERE score = $1");
  assert_eq!(float_q.param_type_li, vec![SqlType::Float8]);

  // Explicit `::float4` / `::real` / `::numeric` casts keep literals inline so
  // float4 precision and numeric typing are never widened to float8.
  for sql in [
    "SELECT * FROM t WHERE score = 3.5::float4",
    "SELECT * FROM t WHERE score = 3.5::real",
    "SELECT * FROM t WHERE score = 3.5::numeric",
  ] {
    let cast_q = normalize_sql_key(sql);
    assert_eq!(cast_q.text, sql);
    assert!(cast_q.param_type_li.is_empty());
  }

  // Oversized integers inside `IN (...)` must not mis-tag as `Int8Array`.
  let big_in = normalize_sql_key("SELECT * FROM t WHERE id IN (99999999999999999999999, 1)");
  assert_eq!(big_in.text, "SELECT * FROM t WHERE id IN ($1, $2)");
  assert_eq!(big_in.param_type_li, vec![SqlType::Numeric, SqlType::Int8]);

  let i64_min_in = normalize_sql_key("SELECT * FROM t WHERE id IN (-9223372036854775808, 1)");
  assert_eq!(i64_min_in.text, "SELECT * FROM t WHERE id = ANY($1)");
  assert_eq!(i64_min_in.param_type_li, vec![SqlType::Int8Array]);
}

#[test]
fn gv7_11_schema_path_parts_collation_and_guc_bits_prevent_collisions() {
  let base_scope = |path: &[&str], collation_id: u32, guc: u64| {
    PlanScope::new(
      EngineId::PG,
      1,
      OrgId::new(1),
      DatabaseId::new(2),
      RoleId::new(3),
      false,
    )
    .with_path_li(path.iter().copied())
    .with_collation_id(collation_id)
    .with_guc_bits(guc)
  };
  let guc_a = guc_bits::pack(1, 0, true, 0);
  let guc_b = guc_bits::pack(2, 1, false, 1);

  let s1 = base_scope(&["a,b", "c"], 100, guc_a);
  let s2 = base_scope(&["a", "b,c"], 100, guc_a);
  let s3 = base_scope(&["a,b", "c"], 200, guc_a);
  let s4 = base_scope(&["a,b", "c"], 100, guc_b);

  let k1 = PlanKey::new(
    s1.clone(),
    vec![SqlType::Int8],
    "SELECT * FROM t WHERE id = $1",
  );
  let k2 = PlanKey::new(
    s2.clone(),
    vec![SqlType::Int8],
    "SELECT * FROM t WHERE id = $1",
  );
  let k3 = PlanKey::new(s3, vec![SqlType::Int8], "SELECT * FROM t WHERE id = $1");
  let k4 = PlanKey::new(s4, vec![SqlType::Int8], "SELECT * FROM t WHERE id = $1");

  let p1 = Rc::new(PlanIr::new().with_root(PlanId(1)));
  let p2 = Rc::new(PlanIr::new().with_root(PlanId(2)));
  let mut cache = PlanCache::new(16).expect("PlanCache::new");
  cache.insert(k1.clone(), Rc::clone(&p1));

  assert!(
    cache.get(&k2).is_none(),
    "[\"a,b\",\"c\"] must not collide with [\"a\",\"b,c\"]"
  );
  assert!(
    cache
      .get_ref(s2.key_ref(&[SqlType::Int8], "SELECT * FROM t WHERE id = $1", &[]))
      .is_none()
  );
  assert!(cache.get(&k3).is_none(), "different collation_id must miss");
  assert!(cache.get(&k4).is_none(), "different guc_bits must miss");

  cache.insert(k2, Rc::clone(&p2));
  assert!(Rc::ptr_eq(
    &cache
      .get_ref(s1.key_ref(&[SqlType::Int8], "SELECT * FROM t WHERE id = $1", &[]))
      .expect("s1 borrowed hit"),
    &p1
  ));
  assert!(Rc::ptr_eq(
    &cache
      .get_ref(s2.key_ref(&[SqlType::Int8], "SELECT * FROM t WHERE id = $1", &[]))
      .expect("s2 borrowed hit"),
    &p2
  ));
}

#[test]
fn gv7_11_non_standard_conforming_strings_preserves_backslash_escapes() {
  let sql = "SELECT 'it\\'s', 1";
  let off = normalize_sql_key_with_guc(sql, 0);
  assert_eq!(off.text, sql);
  assert!(off.param_type_li.is_empty());

  let plain_off = normalize_sql_key_with_guc("SELECT 'abc', 1", 0);
  assert_eq!(plain_off.text, "SELECT $1, $2");
  assert_eq!(plain_off.param_type_li, vec![SqlType::Text, SqlType::Int8]);
}
