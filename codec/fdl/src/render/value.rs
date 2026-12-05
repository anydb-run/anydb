//! Value encode and decode expressions for generated models.

use crate::{
  ast::TypeExpr,
  render::{ctx::RenderCtx, is_collection, line, wline},
};

pub(crate) struct ValuePlan<'a, 'b> {
  pub(crate) value: &'b str,
  pub(crate) ref_: &'b str,
  pub(crate) ty: &'a TypeExpr<'a>,
  pub(crate) reference: bool,
  pub(crate) optional: bool,
}

pub(crate) fn encode_value<'a>(
  out: &mut String,
  level: usize,
  plan: ValuePlan<'a, '_>,
  scope: &[&'a str],
  ctx: &RenderCtx<'a>,
) {
  let ty = plan.ty;
  let is_struct = ctx.is_message(ty, scope);
  let direct_ref = plan.reference && !is_collection(ty);
  let optional = plan.optional;
  if is_struct {
    if direct_ref {
      if optional {
        wline!(out, level, "match {} {{", plan.ref_);
        line(out, level + 1, "Option::Some(value) => {");
        line(
          out,
          level + 2,
          "ctx.out().push(type_id::REF_NOT_NULL as u8);",
        );
        line(out, level + 2, "ctx.write_struct(value.as_ref())?;");
        line(out, level + 1, "}");
        line(out, level + 1, "Option::None => {");
        line(out, level + 2, "ctx.out().push(type_id::REF_NULL as u8);");
        line(out, level + 1, "}");
        line(out, level, "}");
      } else {
        wline!(out, level, "ctx.write_struct({}.as_ref())?;", plan.value);
      }
    } else if optional {
      wline!(out, level, "ctx.write_opt_struct_field({})?;", plan.ref_);
    } else {
      wline!(out, level, "ctx.write_struct_field({})?;", plan.ref_);
    }
    return;
  }
  if direct_ref {
    if optional {
      wline!(out, level, "match {} {{", plan.ref_);
      line(out, level + 1, "Option::Some(value) => {");
      line(
        out,
        level + 2,
        "ctx.out().push(type_id::REF_NOT_NULL as u8);",
      );
      line(out, level + 2, "ForyEncode::encode(value.as_ref(), ctx)?;");
      line(out, level + 1, "}");
      line(out, level + 1, "Option::None => {");
      line(out, level + 2, "ctx.out().push(type_id::REF_NULL as u8);");
      line(out, level + 1, "}");
      line(out, level, "}");
    } else {
      wline!(
        out,
        level,
        "ForyEncode::encode({}.as_ref(), ctx)?;",
        plan.value
      );
    }
    return;
  }
  wline!(out, level, "ForyEncode::encode({}, ctx)?;", plan.ref_);
}

pub(crate) fn decode_expr<'a>(
  ty: &TypeExpr<'a>,
  reference: bool,
  optional: bool,
  scope: &[&'a str],
  module: &[String],
  ctx: &RenderCtx<'a>,
) -> String {
  let is_struct = ctx.is_message(ty, scope);
  let base = ctx.type_rust(ty, scope, module);
  let direct_ref = reference && !is_collection(ty);
  if is_struct {
    if direct_ref {
      if optional {
        format!("ctx.read_opt_struct_field::<{base}>()?.map(Box::new)")
      } else {
        format!("Box::new(ctx.read_struct_field::<{base}>()?)")
      }
    } else if optional {
      format!("ctx.read_opt_struct_field::<{base}>()?")
    } else {
      format!("ctx.read_struct_field::<{base}>()?")
    }
  } else if direct_ref {
    if optional {
      format!("<Option<{base}> as ForyDecode>::decode(ctx)?.map(Box::new)")
    } else {
      format!("Box::new(<{base} as ForyDecode>::decode(ctx)?)")
    }
  } else if optional {
    format!("<Option<{base}> as ForyDecode>::decode(ctx)?")
  } else {
    format!("<{base} as ForyDecode>::decode(ctx)?")
  }
}
