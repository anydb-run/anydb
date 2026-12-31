//! Bridge from expression evaluation to the linked system-view provider.

use anydb_base::OwnedDatum;

use crate::{
  error::Result,
  eval::{SysEvalHost, SysViewHostSpi},
};

/// Evaluates one dialect builtin through the linked provider.
pub fn eval_builtin<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  name: &str,
  arg_li: &[OwnedDatum],
) -> Result<OwnedDatum> {
  host.eval_builtin(name, arg_li)
}
