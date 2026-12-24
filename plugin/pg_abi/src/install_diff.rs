//! Object sets contributed by one extension install script.
//!
//! A native install runs an unknown SQL script against the shared registry.
//! Comparing the registry before and after the script yields exactly the
//! functions, operators, GUCs and index access methods that the extension
//! added, so `DROP EXTENSION` can remove them all. Functions compare by the
//! normalized `(name, arg_ty_li, variadic)` triple so a new overload of an
//! existing name is never dropped from the record.

use std::borrow::Cow;

use anydb_plugin_core::{FuncSig, PluginFuncDef};
use anydb_spi_plugin::{PluginGucDef, PluginIndexAmDef, PluginOpDef};

/// Returns whether two definitions name the same function overload.
fn same_signature(left: &PluginFuncDef, right: &PluginFuncDef) -> bool {
  left.name == right.name && left.arg_ty_li == right.arg_ty_li && left.variadic == right.variadic
}

/// Function names and exact signatures contributed since `before_li`.
#[must_use]
pub fn new_function_contribution(
  before_li: &[PluginFuncDef],
  after_li: &[PluginFuncDef],
) -> (Vec<String>, Vec<FuncSig>) {
  let mut name_li = Vec::new();
  let mut sig_li = Vec::new();
  for func in after_li {
    if before_li.iter().any(|prev| same_signature(prev, func)) {
      continue;
    }
    if !name_li.iter().any(|name| name == func.name.as_ref()) {
      name_li.push(func.name.to_string());
    }
    sig_li.push(FuncSig {
      name: func.name.to_string(),
      arg_ty_li: func.arg_ty_li.to_vec(),
      variadic: func.variadic,
    });
  }
  (name_li, sig_li)
}

/// Operator overloads contributed since `before_li`.
#[must_use]
pub fn new_op_contribution(
  before_li: &[PluginOpDef],
  after_li: &[PluginOpDef],
) -> Vec<PluginOpDef> {
  after_li
    .iter()
    .filter(|op| {
      !before_li.iter().any(|prev| {
        prev.symbol == op.symbol && prev.left_ty == op.left_ty && prev.right_ty == op.right_ty
      })
    })
    .cloned()
    .collect()
}

/// GUC names contributed since `before_li`.
#[must_use]
pub fn new_guc_contribution(before_li: &[PluginGucDef], after_li: &[PluginGucDef]) -> Vec<String> {
  after_li
    .iter()
    .filter(|guc| !before_li.iter().any(|prev| prev.name == guc.name))
    .map(|guc| guc.name.to_string())
    .collect()
}

/// Index access methods and the exact opclasses contributed since `before_li`.
///
/// An access method that already existed only records its newly added
/// opclasses, so dropping the extension cannot remove another extension's
/// opclasses from the same method.
#[must_use]
pub fn new_index_am_contribution(
  before_li: &[PluginIndexAmDef],
  after_li: &[PluginIndexAmDef],
) -> Vec<PluginIndexAmDef> {
  let mut out = Vec::new();
  for am in after_li {
    let before_am = before_li.iter().find(|prev| prev.name == am.name);
    let opclass_li: Vec<Cow<'static, str>> = match before_am {
      Some(prev) => am
        .opclass_li
        .iter()
        .filter(|opclass| !prev.opclass_li.contains(*opclass))
        .cloned()
        .collect(),
      None => am.opclass_li.to_vec(),
    };
    if before_am.is_none() || !opclass_li.is_empty() {
      out.push(PluginIndexAmDef {
        name: am.name.clone(),
        opclass_li: Cow::Owned(opclass_li),
      });
    }
  }
  out
}
