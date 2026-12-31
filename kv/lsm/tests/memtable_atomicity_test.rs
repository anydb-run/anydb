//! Engine-level parity checks for the arena B+tree MemTable across both filter key domains.

use core::cmp::Ordering;

use anydb_kv_format::FilterKeyDomain;
use anydb_kv_lsm::{LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type Engine = LsmEngine<MemObjStore, PlatDriver, MockHybridCache>;

/// Leaf capacity of the arena B+tree MemTable; one more entry forces a leaf split.
const LEAF_CAP: usize = 128;

fn short_key(idx: usize) -> Vec<u8> {
  format!("k{idx:04}").into_bytes()
}

fn mvcc_key(user: &[u8], tag: u8) -> Vec<u8> {
  let mut key = Vec::with_capacity(user.len() + 13);
  key.extend_from_slice(user);
  key.extend_from_slice(&[u8::MAX; 12]);
  key.push(tag);
  key
}

/// Opens an engine whose active MemTable never rotates, so every write stays in memory.
async fn open_unflushed(domain: FilterKeyDomain) -> Engine {
  let mut cfg = match domain {
    FilterKeyDomain::FullKey => LsmCfg::new(61, Epoch(1)),
    FilterKeyDomain::UserKeyPrefix => LsmCfg::mvcc(61, Epoch(1)),
  };
  assert_eq!(cfg.filter_key_domain, domain);
  cfg.memtable_max_byte = 64 * 1024 * 1024;
  cfg.wal_pending_max_bytes = 64 * 1024 * 1024;
  LsmEngine::open_with_cache(cfg, MemObjStore::new(), MockHybridCache::default())
    .await
    .expect("engine opens")
}

fn keys_of(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<&[u8]> {
  rows.iter().map(|(key, _)| key.as_slice()).collect()
}

#[hio::test]
async fn memtable_domain_parity_roundtrip_and_bounds() {
  for domain in [FilterKeyDomain::FullKey, FilterKeyDomain::UserKeyPrefix] {
    let lsm = open_unflushed(domain).await;
    assert_eq!(lsm.active_memtable_bytes(), 0);
    assert_eq!(lsm.get(b"missing").await.unwrap(), None);
    let empty_fwd = lsm.scan(&[], &[], false, usize::MAX).await.unwrap();
    assert!(empty_fwd.is_empty());
    let empty_rev = lsm.scan(&[], &[], true, usize::MAX).await.unwrap();
    assert!(empty_rev.is_empty());

    lsm
      .put(b"k0001".to_vec(), b"first-value".to_vec())
      .await
      .unwrap();
    assert_eq!(
      lsm.get(b"k0001").await.unwrap(),
      Some(b"first-value".to_vec())
    );
    assert_eq!(lsm.get(b"missing").await.unwrap(), None);
    assert!(lsm.active_memtable_bytes() > 0);
    let single = lsm.scan(&[], &[], false, usize::MAX).await.unwrap();
    assert_eq!(keys_of(&single), vec![b"k0001".as_slice()]);

    // A shorter overwrite rewrites the value slot in place without growing the arena.
    let before_shrink = lsm.active_memtable_bytes();
    lsm.put(b"k0001".to_vec(), b"sv".to_vec()).await.unwrap();
    assert_eq!(lsm.get(b"k0001").await.unwrap(), Some(b"sv".to_vec()));
    assert_eq!(lsm.active_memtable_bytes(), before_shrink);

    // A longer overwrite appends a fresh value slice and grows the arena.
    let longer = b"longer-value-bytes".to_vec();
    lsm.put(b"k0001".to_vec(), longer.clone()).await.unwrap();
    assert_eq!(lsm.get(b"k0001").await.unwrap(), Some(longer));
    assert!(lsm.active_memtable_bytes() > before_shrink);

    // A tombstone hides the value from point reads and scans without growing the arena.
    let before_delete = lsm.active_memtable_bytes();
    lsm.delete(b"k0001".to_vec()).await.unwrap();
    assert_eq!(lsm.get(b"k0001").await.unwrap(), None);
    assert_eq!(lsm.active_memtable_bytes(), before_delete);
    assert!(
      lsm
        .scan(&[], &[], false, usize::MAX)
        .await
        .unwrap()
        .is_empty()
    );

    // Reviving a tombstoned key appends instead of writing into the sentinel slot.
    lsm
      .put(b"k0001".to_vec(), b"revived".to_vec())
      .await
      .unwrap();
    assert_eq!(lsm.get(b"k0001").await.unwrap(), Some(b"revived".to_vec()));
    assert!(lsm.active_memtable_bytes() > before_delete);

    // More than LEAF_CAP entries force a leaf split inside the active MemTable.
    let total = LEAF_CAP + 9;
    for idx in 0..total {
      lsm.put(short_key(idx), b"v".to_vec()).await.unwrap();
    }
    for idx in 0..total {
      assert_eq!(
        lsm.get(&short_key(idx)).await.unwrap(),
        Some(b"v".to_vec()),
        "missing key {idx} in domain {domain:?}"
      );
    }

    let forward = lsm.scan(&[], &[], false, usize::MAX).await.unwrap();
    assert_eq!(forward.len(), total);
    let expected: Vec<Vec<u8>> = (0..total).map(short_key).collect();
    let forward_keys: Vec<Vec<u8>> = keys_of(&forward).into_iter().map(<[u8]>::to_vec).collect();
    assert_eq!(forward_keys, expected);
    for pair in forward.windows(2) {
      assert_eq!(domain.cmp_keys(&pair[0].0, &pair[1].0), Ordering::Less);
    }

    let start = short_key(10);
    let end = short_key(20);
    let bounded = lsm.scan(&start, &end, false, usize::MAX).await.unwrap();
    assert_eq!(bounded.len(), 10);
    assert_eq!(bounded[0].0, start);
    assert_eq!(bounded[bounded.len() - 1].0, short_key(19));

    let reversed = lsm.scan(&start, &end, true, usize::MAX).await.unwrap();
    assert_eq!(reversed.len(), 10);
    assert_eq!(reversed[0].0, short_key(19));
    assert_eq!(reversed[reversed.len() - 1].0, start);

    let all_reverse = lsm.scan(&[], &[], true, usize::MAX).await.unwrap();
    assert_eq!(all_reverse.len(), total);
    assert_eq!(all_reverse[0].0, short_key(total - 1));
    assert_eq!(all_reverse[total - 1].0, short_key(0));
    for pair in all_reverse.windows(2) {
      assert_eq!(domain.cmp_keys(&pair[0].0, &pair[1].0), Ordering::Greater);
    }

    // Inverted bounds are rejected and an empty lower bound at the tail yields no rows.
    assert!(matches!(
      lsm.scan(&end, &start, false, usize::MAX).await,
      Err(LsmErr::InvalidRange)
    ));
    assert!(matches!(
      lsm.scan(&end, &start, true, usize::MAX).await,
      Err(LsmErr::InvalidRange)
    ));
    let equal = lsm.scan(&start, &start, false, usize::MAX).await.unwrap();
    assert!(equal.is_empty());
    let past_tail = short_key(LEAF_CAP * 2);
    let tail_fwd = lsm.scan(&past_tail, &[], false, usize::MAX).await.unwrap();
    assert!(tail_fwd.is_empty());
    let tail_rev = lsm.scan(&past_tail, &[], true, usize::MAX).await.unwrap();
    assert!(tail_rev.is_empty());
  }
}

#[hio::test]
async fn user_key_prefix_domain_orders_stripped_user_keys() {
  let lsm = open_unflushed(FilterKeyDomain::UserKeyPrefix).await;
  let a0 = mvcc_key(b"a", 0);
  let a1 = mvcc_key(b"a", 1);
  let aa0 = mvcc_key(b"aa", 0);

  lsm.put(aa0.clone(), b"long-user".to_vec()).await.unwrap();
  lsm.put(a1.clone(), b"tag-one".to_vec()).await.unwrap();
  lsm.put(a0.clone(), b"tag-zero".to_vec()).await.unwrap();

  assert_eq!(
    lsm.get(&a0).await.unwrap(),
    Some(b"tag-zero".to_vec()),
    "a0"
  );
  assert_eq!(lsm.get(&a1).await.unwrap(), Some(b"tag-one".to_vec()));
  assert_eq!(lsm.get(&aa0).await.unwrap(), Some(b"long-user".to_vec()));

  let rows = lsm.scan(&[], &[], false, usize::MAX).await.unwrap();
  assert_eq!(
    keys_of(&rows),
    vec![a0.as_slice(), a1.as_slice(), aa0.as_slice()]
  );

  let bounded = lsm.scan(&a1, &aa0, false, usize::MAX).await.unwrap();
  assert_eq!(bounded.len(), 1);
  assert_eq!(bounded[0].0, a1);
}

#[hio::test]
async fn memtable_leaf_split_preserves_tombstones_and_reverse_scan() {
  let domain = FilterKeyDomain::FullKey;
  let lsm = open_unflushed(domain).await;
  let total = LEAF_CAP * 2;
  let mut tombstoned = Vec::new();
  for idx in 0..total {
    let key = short_key(idx);
    if idx % 7 == 0 {
      lsm.put(key.clone(), b"val".to_vec()).await.unwrap();
      lsm.delete(key).await.unwrap();
      tombstoned.push(idx);
    } else {
      lsm.put(key, b"val".to_vec()).await.unwrap();
    }
  }
  for idx in &tombstoned {
    assert_eq!(lsm.get(&short_key(*idx)).await.unwrap(), None);
  }

  let reverse = lsm.scan(&[], &[], true, usize::MAX).await.unwrap();
  assert_eq!(reverse.len(), total - tombstoned.len());
  assert_eq!(reverse[0].0, short_key(total - 1));
  for pair in reverse.windows(2) {
    assert_eq!(domain.cmp_keys(&pair[0].0, &pair[1].0), Ordering::Greater);
  }
  for idx in &tombstoned {
    let key = short_key(*idx);
    assert!(
      !reverse.iter().any(|(row_key, _)| row_key == &key),
      "tombstoned key {idx} must stay hidden"
    );
  }
  for idx in 0..total {
    if idx % 7 == 0 {
      continue;
    }
    let key = short_key(idx);
    assert!(
      reverse.iter().any(|(row_key, _)| row_key == &key),
      "live key {idx} must be iterated"
    );
  }
}
