use wsieve::{Error, WSieve};

fn main() -> Result<(), Error> {
  let mut cache = WSieve::try_new(4, 1024)?;

  cache.insert("page:1", "alpha", 300)?;
  cache.insert("page:2", "beta", 300)?;
  cache.insert("page:3", "gamma", 300)?;

  // Mark page:1 as visited so the eviction hand grants it a second chance.
  assert_eq!(cache.get("page:1"), Some(&"alpha"));

  // Inserting page:4 exceeds max_weight (1200 > 1024) and evicts unvisited page:2.
  let out = cache.insert("page:4", "delta", 300)?;
  assert_eq!(out.evicted_li, vec![("page:2", "beta", 300)]);
  assert_eq!(cache.len(), 3);
  assert_eq!(cache.weight(), 900);

  // Oversized weight is rejected without modifying existing entries.
  assert_eq!(
    cache.insert("page:5", "huge", 2048),
    Err(Error::WeightExceedsMax)
  );
  assert_eq!(cache.len(), 3);

  println!("len={} weight={}", cache.len(), cache.weight());
  for (key, val, weight) in cache.iter() {
    println!("{key} => {val} (weight={weight})");
  }
  Ok(())
}
