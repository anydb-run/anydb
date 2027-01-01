//! Thread-local scratch guards for zero-allocation `Bind` and `Parse` decoding.

use anydb_pg_proto::BindValueList;

use super::super::*;

const SCRATCH_VEC_HIGH_WATER: usize = 512;
const SCRATCH_VEC_LOW_WATER: usize = 64;

thread_local! {
  static BIND_SCRATCH: Cell<BindMessage<'static>> = Cell::new(BindMessage::default());
  static PARSE_SCRATCH: Cell<ParseMessage<'static>> = Cell::new(ParseMessage::default());
}

#[inline]
fn recycle_param_li<'src, 'dst>(sv: &mut BindValueList<'src>) -> BindValueList<'dst> {
  sv.clear();
  if !sv.spilled() {
    return BindValueList::default();
  }
  let mut vec = take(sv).into_vec();
  if vec.capacity() > SCRATCH_VEC_HIGH_WATER {
    vec.shrink_to(SCRATCH_VEC_LOW_WATER);
  }
  BindValueList::from_vec(vec.into_iter().map(|_| None).collect())
}

macro_rules! recycle_sv {
  ($field:expr) => {{
    $field.clear();
    if $field.spilled() {
      let mut vec = take(&mut $field).into_vec();
      if vec.capacity() > SCRATCH_VEC_HIGH_WATER {
        vec.shrink_to(SCRATCH_VEC_LOW_WATER);
      }
      vec.into()
    } else {
      take(&mut $field)
    }
  }};
}

/// Reuses `BindMessage` heap vector capacities across `Bind` frames with bounded trim.
pub(super) struct BindScratchGuard<'a>(pub(super) BindMessage<'a>);

impl BindScratchGuard<'_> {
  #[inline]
  pub(super) fn take() -> Self {
    let mut b = BIND_SCRATCH.with(Cell::take);
    Self(BindMessage {
      portal: "",
      statement: "",
      param_format_li: take(&mut b.param_format_li),
      param_li: recycle_param_li(&mut b.param_li),
      result_format_li: take(&mut b.result_format_li),
    })
  }
}

impl Drop for BindScratchGuard<'_> {
  fn drop(&mut self) {
    let msg = BindMessage {
      portal: "",
      statement: "",
      param_format_li: recycle_sv!(self.0.param_format_li),
      param_li: recycle_param_li(&mut self.0.param_li),
      result_format_li: recycle_sv!(self.0.result_format_li),
    };
    BIND_SCRATCH.with(|c| c.set(msg));
  }
}

/// Reuses `ParseMessage` OID vector capacity across `Parse` frames with bounded trim.
pub(super) struct ParseScratchGuard<'a>(pub(super) ParseMessage<'a>);

impl ParseScratchGuard<'_> {
  #[inline]
  pub(super) fn take() -> Self {
    let mut p = PARSE_SCRATCH.with(Cell::take);
    Self(ParseMessage {
      statement: "",
      query: "",
      param_oid_li: take(&mut p.param_oid_li),
    })
  }
}

impl Drop for ParseScratchGuard<'_> {
  fn drop(&mut self) {
    let msg = ParseMessage {
      statement: "",
      query: "",
      param_oid_li: recycle_sv!(self.0.param_oid_li),
    };
    PARSE_SCRATCH.with(|c| c.set(msg));
  }
}
