#[cfg(feature = "arc")]
use std::sync::Arc;
use std::{fmt::Debug, rc::Rc};

use icode::{Buffer, DEFAULT_LIMIT, Decode, Encode, Error, Result, decode_with_budget, encode};

fn exact<T: Encode + for<'a> Decode<'a> + Eq + Debug>(value: &T, bytes: usize) -> Result<()> {
  let raw = encode(value);
  let mut buf = Buffer::new();
  assert_eq!(
    decode_with_budget::<T>(&raw, DEFAULT_LIMIT, bytes - 1),
    Err(Error::Len)
  );
  assert_eq!(
    buf.decode_with_budget::<T>(&raw, DEFAULT_LIMIT, bytes - 1),
    Err(Error::Len)
  );
  assert_eq!(&decode_with_budget::<T>(&raw, DEFAULT_LIMIT, bytes)?, value);
  assert_eq!(
    &buf.decode_with_budget::<T>(&raw, DEFAULT_LIMIT, bytes)?,
    value
  );
  assert_eq!(
    buf.decode_with_budget::<T>(&raw, DEFAULT_LIMIT, bytes - 1),
    Err(Error::Len)
  );
  Ok(())
}

fn root_and_vec<P: Encode + for<'a> Decode<'a> + Eq + Debug + Clone>(
  ptr: P,
  allocation: usize,
) -> Result<()> {
  let bytes = size_of::<P>() + allocation;
  exact(&ptr, bytes)?;
  // Four pointers fill the minimum vector block while keeping byte columns raw.
  // Shared input values are decoded into four separate allocations.
  exact(&vec![ptr; 4], size_of::<Vec<P>>() + 4 * bytes)
}

#[test]
fn pointer_budget_counts_headers_and_tail_padding() -> Result<()> {
  let word = size_of::<usize>();
  root_and_vec(Box::new(()), 0)?;
  root_and_vec(Box::new(true), 1)?;
  root_and_vec(Rc::new(()), 2 * word)?;
  root_and_vec(Rc::new(true), 3 * word)?;
  #[cfg(feature = "arc")]
  {
    root_and_vec(Arc::new(()), 2 * word)?;
    root_and_vec(Arc::new(true), 3 * word)?;
  }
  Ok(())
}

#[cfg(feature = "derive")]
#[test]
fn pointer_budget_respects_pointee_alignment() -> Result<()> {
  #[derive(Clone, Encode, Decode, Debug, Eq, PartialEq)]
  #[repr(align(64))]
  struct Aligned(bool);

  root_and_vec(Box::new(Aligned(true)), 64)?;
  root_and_vec(Rc::new(Aligned(true)), 128)?;
  #[cfg(feature = "arc")]
  root_and_vec(Arc::new(Aligned(true)), 128)?;
  Ok(())
}

#[test]
fn empty_values_still_allocate_one_pair_of_counts_per_pointer() -> Result<()> {
  const N: usize = 65_536;
  let raw = encode(&vec![(); N]);
  assert_eq!(raw.len(), 10);
  let low = N * 2 * size_of::<usize>();
  let mut buf = Buffer::new();
  fn check<P: for<'a> Decode<'a> + Debug + Eq>(
    raw: &[u8],
    low: usize,
    buf: &mut Buffer,
  ) -> Result<()> {
    assert_eq!(
      decode_with_budget::<Vec<P>>(raw, DEFAULT_LIMIT, low),
      Err(Error::Len)
    );
    assert_eq!(
      buf.decode_with_budget::<Vec<P>>(raw, DEFAULT_LIMIT, low),
      Err(Error::Len)
    );
    let restored = buf.decode_with_budget::<Vec<P>>(raw, DEFAULT_LIMIT, 2 * low)?;
    assert_eq!(restored.len(), N);
    Ok(())
  }

  check::<Rc<()>>(&raw, low, &mut buf)?;
  #[cfg(feature = "arc")]
  check::<Arc<()>>(&raw, low, &mut buf)?;
  assert_eq!(
    decode_with_budget::<Vec<Box<()>>>(&raw, DEFAULT_LIMIT, low)?.len(),
    N
  );
  Ok(())
}
