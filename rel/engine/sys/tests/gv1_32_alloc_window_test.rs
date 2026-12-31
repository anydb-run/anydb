//! Control-plane identifier window reservation tests through `anydb_autoid`.

use std::error::Error;

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind, KvAutoIdStore, SysIdAllocator};
use anydb_base::TimeoutBudget;
use anydb_mock_kv::MemKvStore;
use hio::MockRuntime;

type TestError = Box<dyn Error>;
type TestResult = Result<(), TestError>;
type TestAllocator = SysIdAllocator<KvAutoIdStore<MemKvStore>>;

fn allocator(kv: MemKvStore) -> Result<TestAllocator, TestError> {
  Ok(SysIdAllocator::new(
    KvAutoIdStore::new(kv),
    AutoIdCfg::default(),
  )?)
}

#[test]
fn gv1_32_global_seq_windows_stay_unique_and_honor_explicit_floors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let core_a = allocator(kv.clone())?;
    let core_b = allocator(kv)?;
    let budget = TimeoutBudget::empty();

    let mut seen = Vec::new();
    for step in 0..32u64 {
      let id = core_a.next_global_seq(4, step, budget).await?;
      assert!(id != 0 && !seen.contains(&id), "bad id {id}");
      seen.push(id);
    }
    for step in 0..32u64 {
      let id = core_b.next_global_seq(4, step, budget).await?;
      assert!(!seen.contains(&id), "cross-core duplicate id {id}");
      seen.push(id);
    }
    assert_eq!(seen.len(), 64);
    let (chunks, rem) = seen.as_chunks::<32>();
    assert!(rem.is_empty());
    assert!(
      chunks
        .iter()
        .all(|win| win.windows(2).all(|pair| pair[1] == pair[0] + 1)),
      "each core must receive a contiguous window"
    );

    // Distinct categories own independent durable watermarks.
    assert_eq!(core_a.next_global_seq(5, 0, budget).await?, 1);

    // An explicit identifier raises the durable floor and evicts the cached window.
    let key = AutoIdKey::global_seq(6);
    assert_eq!(core_a.next_global_seq(6, 0, budget).await?, 1);
    core_a
      .force_rebase(key, AutoIdKind::GlobalSeq, 50, budget)
      .await?;
    assert_eq!(core_a.next_global_seq(6, 0, budget).await?, 51);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
