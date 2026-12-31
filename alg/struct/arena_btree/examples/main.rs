use arena_btree::ArenaBTree;

fn main() {
  let mut tree = ArenaBTree::with_capacity(256);
  if let Err(err) = tree.try_insert(b"user/001", Some(b"alice")) {
    eprintln!("insert failed: {err}");
    return;
  }
  if let Err(err) = tree.try_insert(b"user/002", Some(b"bob")) {
    eprintln!("insert failed: {err}");
    return;
  }
  if let Err(err) = tree.try_insert(b"user/001", None) {
    eprintln!("tombstone failed: {err}");
    return;
  }

  for (key, val) in tree.range_iter(b"user/", b"user/999", false) {
    println!("key={} val={:?}", String::from_utf8_lossy(key), val);
  }
}
