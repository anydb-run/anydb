//! Native extension install diffing and complete overload uninstall.
//!
//! An extension may add an overload to a function name that already exists, or
//! register several same-named overloads in one script. The install record must
//! keep every exact signature so `DROP EXTENSION` removes all of them.

use core::slice::from_ref;
use std::{borrow::Cow, rc::Rc};

use anydb_pg_abi::{
  new_function_contribution, new_guc_contribution, new_index_am_contribution, new_op_contribution,
};
use anydb_plugin_core::{FuncSig, InstalledExtension, PluginFuncDef, PluginRegistry};
use anydb_spi_plugin::{
  PluginGucDef, PluginHost, PluginIndexAmDef, PluginOpDef, PluginResult as SpiResult,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

fn echo(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> SpiResult<OwnedDatum> {
  Ok(arg_li.first().map_or(OwnedDatum::Null, Datum::to_owned))
}

fn sig(name: &str, arg_ty_li: Vec<SqlType>) -> FuncSig {
  FuncSig {
    name: String::from(name),
    arg_ty_li,
    variadic: false,
  }
}

#[test]
fn a_new_overload_of_an_existing_name_is_recorded() {
  let text_ver = PluginFuncDef::scalar("poly", vec![SqlType::Text], SqlType::Text, Rc::new(echo));
  let pair_ver = PluginFuncDef::scalar(
    "poly",
    vec![SqlType::Int4, SqlType::Int4],
    SqlType::Int4,
    Rc::new(echo),
  );
  let after_li = [text_ver.clone(), pair_ver];
  let (name_li, sig_li) = new_function_contribution(from_ref(&text_ver), &after_li);
  assert_eq!(name_li, vec![String::from("poly")]);
  assert_eq!(
    sig_li,
    vec![sig("poly", vec![SqlType::Int4, SqlType::Int4])]
  );
}

#[test]
fn same_named_overloads_registered_together_are_all_recorded() {
  let text_ver = PluginFuncDef::scalar("poly", vec![SqlType::Text], SqlType::Text, Rc::new(echo));
  let pair_ver = PluginFuncDef::scalar(
    "poly",
    vec![SqlType::Int4, SqlType::Int4],
    SqlType::Int4,
    Rc::new(echo),
  );
  let (name_li, sig_li) = new_function_contribution(&[], &[text_ver, pair_ver]);
  assert_eq!(name_li, vec![String::from("poly")]);
  assert_eq!(
    sig_li,
    vec![
      sig("poly", vec![SqlType::Text]),
      sig("poly", vec![SqlType::Int4, SqlType::Int4]),
    ]
  );
}

#[test]
fn operator_guc_and_opclass_diffs_keep_only_new_objects() {
  let l2 = PluginOpDef::static_binary(
    "<->",
    Some(SqlType::Vector),
    SqlType::Vector,
    SqlType::Float8,
    "l2_distance",
  );
  let inner = PluginOpDef::static_binary(
    "<#>",
    Some(SqlType::Vector),
    SqlType::Vector,
    SqlType::Float8,
    "inner_product",
  );
  assert_eq!(
    new_op_contribution(from_ref(&l2), &[l2.clone(), inner.clone()]),
    vec![inner]
  );

  let threshold = PluginGucDef::static_def("pg_trgm.similarity_threshold", "0.3", "a");
  let word = PluginGucDef::static_def("pg_trgm.word_similarity_threshold", "0.6", "b");
  assert_eq!(
    new_guc_contribution(from_ref(&threshold), &[threshold.clone(), word.clone()]),
    vec![String::from("pg_trgm.word_similarity_threshold")]
  );

  const L2_OPCLASS: &[Cow<'static, str>] = &[Cow::Borrowed("vector_l2_ops")];
  const L2_L1_OPCLASS: &[Cow<'static, str>] = &[
    Cow::Borrowed("vector_l2_ops"),
    Cow::Borrowed("vector_l1_ops"),
  ];
  let base = PluginIndexAmDef::static_def("hnsw", L2_OPCLASS);
  let extended = PluginIndexAmDef::static_def("hnsw", L2_L1_OPCLASS);
  let added = new_index_am_contribution(from_ref(&base), &[extended]);
  assert_eq!(added.len(), 1);
  assert_eq!(&*added[0].name, "hnsw");
  assert_eq!(added[0].opclass_li.len(), 1);
  assert_eq!(&*added[0].opclass_li[0], "vector_l1_ops");
}

#[test]
fn dropping_a_native_extension_removes_every_recorded_overload() {
  let mut registry = PluginRegistry::new();
  registry.register_func(PluginFuncDef::scalar(
    "poly",
    vec![SqlType::Text],
    SqlType::Text,
    Rc::new(echo),
  ));
  registry.register_func(PluginFuncDef::scalar(
    "poly",
    vec![SqlType::Int4, SqlType::Int4],
    SqlType::Int4,
    Rc::new(echo),
  ));
  registry
    .record_installed(InstalledExtension {
      oid: 0,
      name: String::from("poly_ext"),
      schema: String::from("public"),
      version: String::from("1.0"),
      relocatable: true,
      comment: String::from("overload fixture"),
      from_native_abi: true,
      func_name_li: Rc::from(vec![String::from("poly")]),
      func_sig_li: Rc::from(vec![
        sig("poly", vec![SqlType::Text]),
        sig("poly", vec![SqlType::Int4, SqlType::Int4]),
      ]),
      type_name_li: Rc::from(Vec::<String>::new()),
      op_def_li: Rc::from(Vec::<Rc<PluginOpDef>>::new()),
      guc_name_li: Rc::from(Vec::<String>::new()),
      index_am_li: Rc::from(Vec::<PluginIndexAmDef>::new()),
      require_li: Rc::from(Vec::<String>::new()),
    })
    .expect("record installed extension");
  assert_eq!(
    registry
      .resolve_func("poly", 1)
      .map(|f| f.arg_ty_li.as_ref()),
    Some(&[SqlType::Text][..])
  );
  assert_eq!(
    registry
      .resolve_func("poly", 2)
      .map(|f| f.arg_ty_li.as_ref()),
    Some(&[SqlType::Int4, SqlType::Int4][..])
  );

  registry
    .drop_extension("poly_ext", false)
    .expect("drop native extension");
  assert!(registry.resolve_func("poly", 1).is_none());
  assert!(registry.resolve_func("poly", 2).is_none());
}
