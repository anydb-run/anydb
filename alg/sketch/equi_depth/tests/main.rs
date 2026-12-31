use core::num::NonZeroUsize;

use equi_depth::{Error, Histogram};

const LIMIT: NonZeroUsize = NonZeroUsize::new(32).unwrap();

#[test]
fn overlap() -> Result<(), Error> {
  let a = Histogram::restore(0., vec![(40., 40)])?;
  let b = Histogram::restore(0., vec![(10., 10), (40., 30)])?;
  assert_eq!(a.merge(&b, LIMIT)?.bucket_li(), &[(10., 20), (40., 60)]);
  assert_eq!(a.merge(&b, LIMIT)?, b.merge(&a, LIMIT)?);
  assert_eq!(a.selectivity_range(Some(10.), Some(20.)), 0.25);
  Ok(())
}

#[test]
fn point_mass_and_extreme() -> Result<(), Error> {
  let a = Histogram::build(vec![f64::NAN, -0., 0., 0.], LIMIT);
  assert_eq!(a.selectivity_eq(0.), 1.);
  assert_eq!(a.selectivity_range(Some(-2.), Some(-1.)), 0.);
  let b = Histogram::restore(-f64::MAX, vec![(f64::MAX, 10)])?;
  assert_eq!(b.selectivity_range(None, Some(0.)), 0.5);
  assert_eq!(a.merge(&b, LIMIT)?.bucket_li(), &[(0., 8), (f64::MAX, 5)]);
  Ok(())
}

#[test]
fn bounded_and_conserved() -> Result<(), Error> {
  for len in 0..99 {
    let sample: Vec<_> = (0..len).map(|x| f64::from(x / 3)).collect();
    let a = Histogram::from_sorted(&sample, LIMIT);
    let b = Histogram::build((0..len).map(|x| f64::from(2 * x)).collect(), LIMIT);
    for n in 1..16 {
      let merged = a.merge(&b, NonZeroUsize::new(n).unwrap())?;
      assert!(merged.bucket_li().len() <= n);
      assert_eq!(
        merged.bucket_li().iter().map(|b| b.1).sum::<u64>(),
        2 * len as u64
      );
      assert!(merged.bucket_li().windows(2).all(|w| w[0].0 < w[1].0));
    }
  }
  Ok(())
}

#[test]
fn malformed() -> Result<(), Error> {
  assert_eq!(
    Histogram::restore(4., vec![(3., 1)]),
    Err(Error::InvalidBucket)
  );
  assert_eq!(
    Histogram::restore(0., vec![(3., 1), (3., 1)]),
    Err(Error::InvalidBucket)
  );
  let h = Histogram::restore(0., vec![(1., u64::MAX)])?;
  assert_eq!(h.merge(&h, LIMIT), Err(Error::Overflow));
  Ok(())
}

#[test]
fn filtered_sample_and_boundary() {
  let sorted = Histogram::build(vec![f64::NEG_INFINITY, 1., 2., f64::INFINITY], LIMIT);
  assert_eq!(sorted.lower(), Some(1.));
  assert_eq!(sorted.total(), 2);
  assert_eq!(Histogram::build(vec![2., f64::NAN, 1.], LIMIT), sorted);
  assert_eq!(
    Histogram::build(vec![f64::NAN], LIMIT),
    Histogram::default()
  );
  assert_eq!(sorted.selectivity_range(Some(f64::NAN), None), 0.);
  assert_eq!(sorted.selectivity_range(None, Some(f64::NAN)), 0.);
  assert_eq!(sorted.selectivity_eq(f64::INFINITY), 0.);
  assert_eq!(
    sorted.selectivity_range(Some(f64::NEG_INFINITY), Some(f64::INFINITY)),
    1.
  );
}

#[test]
fn cut_cannot_round_away_maximum() -> Result<(), Error> {
  let left = Histogram::restore(0., vec![(100., 2)])?;
  let right = Histogram::restore(99., vec![(99., 3)])?;
  assert_eq!(
    left.merge(&right, LIMIT)?.bucket_li(),
    &[(99., 4), (100., 1)]
  );
  assert_eq!(
    left.merge(&right, NonZeroUsize::MIN)?.bucket_li(),
    &[(100., 5)]
  );
  let skew = Histogram::restore(0., vec![(0., 1), (1., 100)])?;
  assert_eq!(skew.merge(&Histogram::default(), LIMIT)?, skew);
  assert_eq!(
    Histogram::default()
      .merge(&skew, NonZeroUsize::MIN)?
      .bucket_li(),
    &[(1., 101)]
  );
  let full = Histogram::restore(-f64::MAX, vec![(f64::MAX, u64::MAX - 3)])?;
  assert_eq!(full.merge(&right, NonZeroUsize::MAX)?.total(), u64::MAX);
  assert!(full.selectivity_eq(0.) > 0.);
  Ok(())
}

#[test]
fn floor_partition_equivalence() {
  let raw: Vec<_> = (0..257).map(f64::from).collect();
  for n in 1..=raw.len() {
    let hist = Histogram::from_sorted(&raw, NonZeroUsize::new(n).unwrap());
    for (i, &(high, mass)) in hist.bucket_li().iter().enumerate() {
      let end = (i + 1) * raw.len() / n;
      assert_eq!(
        (high, mass),
        (raw[end - 1], (end - i * raw.len() / n) as u64)
      );
    }
  }
}

#[test]
fn sub_unit_range_preserves_monotonicity_and_zero_point_mass() -> Result<(), Error> {
  // Single continuous bucket [0.0, 0.5] of width 0.5 < 1.0.
  let narrow = Histogram::restore(0.0, vec![(0.5, 10)])?;
  let point = narrow.selectivity_range(Some(0.2), Some(0.2));
  let span = narrow.selectivity_range(Some(0.2), Some(0.201));
  assert_eq!(point, 0.0);
  assert!((span - 0.002).abs() < 1e-12);
  assert!(point <= span);

  // Mixed degenerate point mass [1.0, 1.0] plus sub-unit continuous buckets.
  let mixed = Histogram::restore(1.0, vec![(1.0, 2), (1.4, 4), (2.0, 4)])?;
  assert_eq!(mixed.point_mass(1.0), 0.2);
  assert_eq!(mixed.selectivity_range(Some(1.0), Some(1.0)), 0.2);
  assert_eq!(mixed.selectivity_range(Some(1.2), Some(1.2)), 0.0);
  assert_eq!(mixed.selectivity_range(Some(0.5), Some(0.5)), 0.0);
  assert_eq!(mixed.selectivity_range(Some(2.5), Some(2.5)), 0.0);

  let pts = [0.5, 1.0, 1.1, 1.2, 1.4, 1.7, 2.0, 2.5];
  for (ia, &a) in pts.iter().enumerate() {
    for &d in &pts[ia..] {
      let outer = mixed.selectivity_range(Some(a), Some(d));
      assert!((0.0..=1.0).contains(&outer));
      for (ib, &b) in pts.iter().enumerate() {
        if b < a || b > d {
          continue;
        }
        for &c in &pts[ib..] {
          if c > d {
            continue;
          }
          let inner = mixed.selectivity_range(Some(b), Some(c));
          assert!(
            inner <= outer + 1e-12,
            "[{b}, {c}]={inner} exceeded [{a}, {d}]={outer}"
          );
        }
      }
    }
  }
  Ok(())
}

#[test]
fn density_unclamped_and_zero_outside_support() -> Result<(), Error> {
  let narrow = Histogram::restore(0.0, vec![(0.5, 10)])?;
  assert!((narrow.density(0.2) - 2.0).abs() < 1e-12);
  assert_eq!(narrow.density(-0.1), 0.0);
  assert_eq!(narrow.density(0.6), 0.0);
  assert_eq!(narrow.density(1e9), 0.0);
  assert_eq!(narrow.density(f64::NAN), 0.0);
  Ok(())
}
