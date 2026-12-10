//! Roundtrip tests for the AST deparser and catalog definition renderers.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, IndexId, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, GeneratedKind, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_gen::SqlWriter;
use anydb_parser::{AstArena, CreateObject, Node, SetExpr, Stmt, parse};
use anydb_pg_gen::{
  PartitionBound, PartitionStrategy, TriggerEvent, TriggerMeta, TriggerTiming, deparse_expr_sql,
  deparse_sql, format_type, pg_get_constraintdef, pg_get_expr, pg_get_indexdef,
  pg_get_partbounddef, pg_get_partkeydef, pg_get_triggerdef, pg_get_viewdef, quote_ident,
  quote_literal,
};
use anydb_sql_dialect::PgDialect;

fn roundtrip_expr(sql: &str) {
  let first = deparse_expr_sql(sql).expect("first deparse");
  let second = deparse_expr_sql(&first).expect("second deparse");
  assert_eq!(first, second, "unstable deparse of {sql}");
}

fn assert_parses(sql: &str) {
  parse(sql).unwrap_or_else(|err| panic!("deparsed SQL does not parse: {sql}\n{err}"));
}

#[test]
fn identifier_and_literal_quote_minimally() {
  assert_eq!(quote_ident("orders"), "orders");
  assert_eq!(quote_ident("Orders"), "\"Orders\"");
  assert_eq!(quote_ident("select"), "\"select\"");
  assert_eq!(quote_ident("a$b"), "a$b");
  assert_eq!(quote_literal("it's"), "'it''s'");
  assert_eq!(quote_literal("a\\b"), "E'a\\\\b'");
  assert_eq!(format_type(SqlType::Varchar, 14), "character varying(10)");
  assert_eq!(
    format_type(SqlType::TimestampTz, -1),
    "timestamp with time zone"
  );
  assert_eq!(format_type(SqlType::Numeric, 65_542), "numeric(1,2)");
}

#[test]
fn expression_roundtrip_is_stable() {
  roundtrip_expr("a + b * 2");
  roundtrip_expr("NOT (a IS NULL OR b BETWEEN 1 AND 3)");
  roundtrip_expr("CASE WHEN a > 1 THEN 'x' ELSE 'y' END");
  roundtrip_expr("lower(name) LIKE 'a%' ESCAPE '!'");
  roundtrip_expr("CAST(a AS numeric(10,2))");
  roundtrip_expr("count(DISTINCT id) FILTER (WHERE id > 0)");
  roundtrip_expr("sum(amount) OVER (PARTITION BY tenant ORDER BY ts DESC)");
}

#[test]
fn view_definition_roundtrips_through_parser() {
  let sql = "CREATE VIEW public.v AS SELECT a, b + 1 AS c FROM public.t WHERE a IS NOT NULL AND b LIKE 'x%'";
  let first = deparse_sql(sql).expect("deparse view");
  assert_parses(&first);
  let parsed = parse(&first).expect("re-parse view");
  let Some(id) = parsed.stmt_li.first().copied() else {
    panic!("view vanished");
  };
  let Stmt::Create(create) = parsed.arena.stmt(id) else {
    panic!("not a create statement");
  };
  let CreateObject::View(view) = &create.object else {
    panic!("not a view");
  };
  let text = anydb_pg_gen::deparse_select(
    &parsed.arena,
    match view
      .query
      .and_then(|query| parsed.arena.stmt(query).as_select())
    {
      Some(select) => select,
      None => panic!("view query disappeared"),
    },
  )
  .expect("view deparse");
  assert!(
    text.contains("public"),
    "view must stay schema-qualified: {text}"
  );
  assert_parses(&format!("SELECT * FROM ({text}) AS q"));
}

#[test]
fn stored_expression_deparse_by_parsing() {
  let expr = pg_get_expr(b"a + 1", 16_400, true).expect("pg_get_expr");
  assert_parses(&format!("SELECT {expr}"));
  let viewdef = pg_get_viewdef(b"SELECT a FROM public.t WHERE a > 1", false).expect("viewdef");
  assert_parses(&viewdef);
}

#[test]
fn index_and_constraint_definition_parse() {
  let table = sample_table();
  let index = IndexMeta::new(IndexId::new(1), "orders_pkey", 16_401, vec![ColId::new(1)]);
  let def = pg_get_indexdef("public", &table, &index, 0, false).expect("indexdef");
  assert_parses(&def);
  assert!(def.contains("CREATE UNIQUE INDEX") || def.contains("CREATE INDEX"));
  let column = pg_get_indexdef("public", &table, &index, 1, false).expect("index column");
  assert_eq!(column, "id");

  let not_null =
    ConstraintMeta::not_null("orders_id_not_null", NonZeroU32::MIN, vec![ColId::new(1)]);
  let def = pg_get_constraintdef("public", &table, &not_null, false).expect("constraintdef");
  assert_eq!(def, "NOT NULL id");

  let check = ConstraintMeta {
    name: "orders_positive".into(),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::Check,
    conenforced: true,
    conperiod: false,
    col_li: vec![ColId::new(1)],
    expr_raw: Some(Vec::from(&b"id > 0"[..])),
  };
  let def = pg_get_constraintdef("public", &table, &check, false).expect("checkdef");
  assert_eq!(def, "CHECK ((id > 0))");
  assert_parses(&format!("CREATE TABLE t (id int {def})"));
}

#[test]
fn trigger_and_partition_definition_parse() {
  let trigger = TriggerMeta {
    name: String::from("orders_audit"),
    schema: String::from("public"),
    table: String::from("orders"),
    timing: TriggerTiming::After,
    event_li: vec![TriggerEvent::Insert, TriggerEvent::Update],
    for_each_row: true,
    when_expr: Some(String::from("NEW.id > 0")),
    function: String::from("public.audit"),
    arg_li: vec![String::from("'x'")],
  };
  let def = pg_get_triggerdef(&trigger, false);
  assert_parses(&def);
  assert!(def.contains("AFTER INSERT OR UPDATE"));
  assert!(def.contains("EXECUTE FUNCTION public.audit('x')"));

  let partkey = pg_get_partkeydef(PartitionStrategy::Range, &["created_at", "id"]);
  assert_eq!(partkey, "PARTITION BY RANGE (created_at, id)");
  let bound = pg_get_partbounddef(&PartitionBound::Range {
    low: String::from("MINVALUE"),
    high: String::from("'2025-01-01'"),
  });
  assert_eq!(bound, "FOR VALUES FROM (MINVALUE) TO ('2025-01-01')");
  assert_eq!(
    pg_get_partbounddef(&PartitionBound::Hash {
      modulus: 4,
      remainder: 2,
    }),
    "FOR VALUES WITH (MODULUS 4, REMAINDER 2)"
  );
}

#[test]
fn insert_on_conflict_select_roundtrips() {
  let sql =
    "INSERT INTO public.t (id) VALUES (1) ON CONFLICT (id) DO SELECT WHERE id > 0 RETURNING id";
  let first = deparse_sql(sql).expect("deparse insert");
  assert_parses(&first);
  assert!(first.contains("DO SELECT"));

  let sql = "INSERT INTO public.t (id) VALUES (1) \
             ON CONFLICT (id) DO SELECT FOR NO KEY UPDATE WHERE id > 0 \
             RETURNING WITH (OLD AS o, NEW AS n) o.id, n.id";
  let first = deparse_sql(sql).expect("deparse locked insert");
  assert_parses(&first);
  assert!(first.contains("DO SELECT FOR NO KEY UPDATE"), "{first}");
  assert!(
    first.contains("RETURNING WITH (OLD AS o, NEW AS n)"),
    "{first}"
  );
}

#[test]
fn generated_column_char_is_empty_or_s_v() {
  assert_eq!(GeneratedKind::None.as_char(), '\0');
  assert_eq!(GeneratedKind::Stored.as_char(), 's');
  assert_eq!(GeneratedKind::Virtual.as_char(), 'v');
}

fn sample_table() -> TableMeta {
  let mut id = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  id.not_null = true;
  let name = ColumnMeta::new(ColId::new(2), "name", SqlType::Text);
  let mut index = IndexMeta::new(IndexId::new(1), "orders_pkey", 16_401, vec![ColId::new(1)]);
  index.unique = true;
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "orders".into(),
    pg_oid: 16_400,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![id, name],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: vec![index],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn select_expression_extraction_handles_writer() {
  let (arena, expr) = anydb_parser::parse_expression("a + 1").expect("parse expression");
  let text = deparse_arena_expr(&arena, expr);
  assert_parses(&format!("SELECT {text}"));
}

fn deparse_arena_expr(arena: &AstArena, expr: anydb_parser::ExprAstId) -> String {
  let mut writer = SqlWriter::<PgDialect>::new();
  anydb_pg_gen::write_expr(arena, expr, &mut writer).expect("write expr");
  writer.finish()
}

#[test]
fn statement_body_shape_is_plain_select() {
  let parsed = parse("SELECT 1").expect("parse");
  let id = parsed.stmt_li.first().copied().expect("statement");
  let Stmt::Select(select) = parsed.arena.stmt(id) else {
    panic!("not a select");
  };
  assert!(matches!(
    parsed.arena.node(select.body),
    Node::SetExpr(SetExpr::Select(_))
  ));
}

#[test]
fn array_subquery_uses_parentheses() {
  let text = deparse_expr_sql("ARRAY(SELECT id FROM public.t)").expect("array subquery");
  assert!(text.starts_with("ARRAY("), "{text}");
  assert!(!text.contains("ARRAY["), "{text}");
  assert_parses(&format!("SELECT {text}"));
}

#[test]
fn from_values_is_parenthesized() {
  let text = deparse_sql("SELECT * FROM (VALUES (1), (2)) AS v (x)").expect("values");
  assert!(text.contains("FROM (VALUES"), "{text}");
  assert_parses(&text);
}

#[test]
fn on_conflict_target_predicate_is_deparsed() {
  let sql = "INSERT INTO public.t (id) VALUES (1) \
             ON CONFLICT (id) WHERE id > 0 DO UPDATE SET id = excluded.id";
  let text = deparse_sql(sql).expect("conflict predicate");
  assert!(text.contains("ON CONFLICT (id) WHERE (id > 0)"), "{text}");
  assert_parses(&text);
}

#[test]
fn data_modification_with_and_alias_roundtrip() {
  for sql in [
    "WITH x AS (SELECT 1 AS id) INSERT INTO public.t (id) SELECT id FROM x",
    "WITH x AS (SELECT 1 AS id) UPDATE public.t AS t SET id = 1 WHERE t.id > 0",
    "WITH x AS (SELECT 1 AS id) DELETE FROM public.t AS t WHERE t.id > 0",
  ] {
    let text = deparse_sql(sql).expect("dml with");
    assert!(text.contains("WITH x AS"), "{text}");
    assert_parses(&text);
  }
}

#[test]
fn row_locking_clause_is_deparsed() {
  for (sql, needle) in [
    (
      "SELECT * FROM public.t FOR UPDATE NOWAIT",
      "FOR UPDATE NOWAIT",
    ),
    (
      "SELECT * FROM public.t FOR KEY SHARE SKIP LOCKED",
      "FOR KEY SHARE SKIP LOCKED",
    ),
    (
      "SELECT * FROM public.t FOR NO KEY UPDATE",
      "FOR NO KEY UPDATE",
    ),
    ("SELECT * FROM public.t FOR SHARE", "FOR SHARE"),
  ] {
    let text = deparse_sql(sql).expect("locking");
    assert!(text.contains(needle), "{text}");
    assert_parses(&text);
  }
}

#[test]
fn composite_field_receiver_is_parenthesized() {
  let text = deparse_expr_sql("(ROW(1, 2)).f1").expect("row field");
  assert!(text.contains(").f1"), "{text}");
}

#[test]
fn window_without_frame_has_no_trailing_space() {
  let text = deparse_expr_sql("sum(amount) OVER (ORDER BY ts)").expect("window");
  assert!(!text.contains(" )"), "{text}");
  assert!(text.contains("ORDER BY ts)"), "{text}");
}

#[test]
fn indexdef_with_expression_and_multiple_key_has_one_comma() {
  let table = sample_table();
  let mut index = IndexMeta::new(
    IndexId::new(2),
    "orders_expr_idx",
    16_402,
    vec![ColId::new(1), ColId::new(2)],
  );
  index.expr_raw = Some(Vec::from(&b"lower(name)"[..]));
  let def = pg_get_indexdef("public", &table, &index, 0, false).expect("indexdef");
  assert!(!def.contains(", ,"), "{def}");
  assert!(def.contains("lower"), "{def}");
  assert_parses(&def);
}

#[test]
fn pretty_wrap_preserves_quoted_space() {
  let literal = "'a b c d e f g h i j k l m n o p q r s t u v w x y z'";
  let raw = format!("id > 0 AND name = {literal} AND id < 100 AND name <> {literal}");
  let text = pg_get_expr(raw.as_bytes(), 16_400, true).expect("pretty");
  assert!(text.contains(literal), "{text}");
}

#[test]
fn stored_bare_expression_parses_without_a_select_wrapper() {
  let (arena, _) = anydb_parser::parse_expression("1").expect("arena");
  let mut writer = SqlWriter::new();
  anydb_pg_gen::write_stored_expr(&arena, b"a + 1", &mut writer).expect("stored expr");
  assert_eq!(writer.finish(), "(a + 1)");
}

#[test]
fn merge_alter_drop_truncate_comment_roundtrip() {
  for sql in [
    "MERGE INTO public.t AS t USING public.s AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET val = s.val WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)",
    "ALTER TABLE public.t ADD COLUMN c text NOT NULL DEFAULT 'x'",
    "DROP TABLE IF EXISTS public.t CASCADE",
    "TRUNCATE public.a, public.b RESTART IDENTITY CASCADE",
    "COMMENT ON TABLE public.t IS 'orders'",
  ] {
    let text = deparse_sql(sql).expect(sql);
    assert_parses(&text);
  }
}

#[test]
fn star_argument_deparses_without_panicking() {
  let text = deparse_sql("SELECT count(*), max(a) FROM public.t").expect("star arg");
  assert!(text.contains("count(*)"), "{text}");
  assert_parses(&text);
}

#[test]
fn keyword_function_forms_keep_their_grammar() {
  for sql in [
    "EXTRACT(year FROM ts)",
    "POSITION('a' IN s)",
    "OVERLAY(s PLACING 'x' FROM 1)",
    "TRIM(' ' FROM s)",
    "trim(s)",
    "COALESCE(a, b)",
    "GREATEST(a, b)",
    "LEAST(a, b)",
    "NULLIF(a, b)",
  ] {
    let text = deparse_expr_sql(sql).expect(sql);
    assert_parses(&format!("SELECT {text}"));
    assert!(!text.contains("pg_catalog.\"coalesce\""), "{text}");
  }
}

#[test]
fn named_window_and_frame_deparse_losslessly() {
  let named = deparse_sql("SELECT sum(x) OVER w FROM public.t WINDOW w AS (ORDER BY y)")
    .expect("named window");
  assert!(named.contains("OVER w"), "{named}");
  assert_parses(&named);

  let frame = deparse_sql(
    "SELECT sum(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM public.t",
  )
  .expect("frame");
  assert!(
    frame.contains("ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"),
    "{frame}"
  );
  assert_parses(&frame);
}

#[test]
fn comma_separated_identifier_lists_do_not_use_dots() {
  for sql in [
    "SELECT * FROM public.t JOIN public.s USING (x, y)",
    "SELECT * FROM public.t AS v(a, b)",
    "CREATE VIEW public.v(x, y) AS SELECT a, b FROM public.t",
    "CREATE INDEX i ON public.t (a) INCLUDE (b, c)",
    "CREATE TABLE public.t (a int, b int, PRIMARY KEY (a, b))",
  ] {
    let text = deparse_sql(sql).expect(sql);
    assert!(!text.contains("x.y"), "{text}");
    assert!(!text.contains("a.b"), "{text}");
    assert_parses(&text);
  }
}

#[test]
fn misc_expression_grammar_roundtrips() {
  assert_eq!(deparse_expr_sql("B'1010'").expect("bit"), "B'1010'");
  assert_eq!(deparse_expr_sql("X'FF'").expect("hex"), "X'FF'");
  let text = deparse_expr_sql("ts AT LOCAL").expect("at local");
  assert!(text.contains("AT LOCAL"), "{text}");
  assert_parses(&format!("SELECT {text}"));

  let text = deparse_expr_sql("s IS NFC NORMALIZED").expect("normalized");
  assert!(text.contains("NORMALIZED"), "{text}");

  let text = deparse_expr_sql("$1.f").expect("param field");
  assert!(text.contains("($1).f"), "{text}");

  let sql = "SELECT a FROM public.t ORDER BY a USING > NULLS FIRST";
  let text = deparse_sql(sql).expect("using");
  assert!(text.contains("USING >"), "{text}");
  assert_parses(&text);

  let sql = "SELECT a, b FROM public.t GROUP BY ROLLUP ((a, b), c)";
  let text = deparse_sql(sql).expect("rollup");
  assert!(!text.contains("GROUPING SETS (a, b)"), "{text}");
  assert_parses(&text);

  let text = deparse_sql("TABLE public.t").expect("table");
  assert!(text.contains('*'), "{text}");
  assert_parses(&text);
}

#[test]
fn custom_type_modifiers_keep_every_argument() {
  let text = deparse_expr_sql("CAST(x AS geometry(Point, 4326))").expect("geometry cast");
  // Unquoted type names fold to lower case, but both arguments must survive.
  assert!(text.contains("geometry(point, 4326)"), "{text}");
  assert!(!text.contains("(,"), "{text}");
  assert_parses(&format!("SELECT {text}"));
}

#[test]
fn create_flags_and_ctas_roundtrip() {
  for sql in [
    "CREATE TABLE public.t AS SELECT 1",
    "CREATE TABLE IF NOT EXISTS public.t (a int)",
    "CREATE VIEW IF NOT EXISTS public.v AS SELECT 1",
    "CREATE INDEX CONCURRENTLY IF NOT EXISTS i ON public.t (a)",
    "CREATE SEQUENCE IF NOT EXISTS public.s",
  ] {
    let text = deparse_sql(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
    assert_parses(&text);
  }
}

#[test]
fn comment_and_drop_keywords_stay_unquoted() {
  let text = deparse_sql("COMMENT ON TABLE public.t IS 'orders'").expect("comment");
  assert!(!text.contains("\"table\""), "{text}");
  assert_parses(&text);

  let text = deparse_sql("DROP TRIGGER trig ON public.t").expect("drop trigger");
  assert!(text.contains(" ON "), "{text}");
  assert_parses(&text);

  let text = deparse_sql("DROP POLICY p ON public.t").expect("drop policy");
  assert!(text.contains(" ON "), "{text}");
  assert_parses(&text);
}
