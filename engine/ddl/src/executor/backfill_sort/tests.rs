use std::{io::Write, rc::Rc};

use hio::{MockRuntime, yield_now};

use super::*;

#[test]
fn external_merge_sorts_multi_round_runs_and_cleans_up_dir() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut sorter = BackfillSorter::new(32);
    // Spilling 36 entries across > 8 runs triggers multi-round k-way merges.
    let mut expected = Vec::new();
    for i in (0_u32..36).rev() {
      let key = format!("k-{i:04}").into_bytes();
      let val = format!("v-{i:04}").into_bytes();
      expected.push((key.clone(), val.clone()));
      sorter.push(key, val).await.expect("push sorted run entry");
    }
    // Identical duplicate across a later batch must deduplicate silently.
    sorter
      .push(b"k-0005".to_vec(), b"v-0005".to_vec())
      .await
      .expect("push identical duplicate");
    expected.sort_by(|a, b| a.0.cmp(&b.0));

    let spill_path = sorter
      .spill_dir
      .as_ref()
      .expect("spill dir allocated")
      .path()
      .to_path_buf();
    assert!(spill_path.exists());

    // Run a concurrent task to confirm async spill merging does not starve peers.
    let ticks = Rc::new(Cell::new(0_u32));
    let ticks_bg = Rc::clone(&ticks);
    let peer = rt.spawn(async move {
      for _ in 0..4 {
        ticks_bg.set(ticks_bg.get() + 1);
        yield_now().await;
      }
    });

    let mut stream = sorter.finish().await.expect("finish merge stream");
    let mut got = Vec::new();
    while let Some(entry) = stream.next_entry().await.expect("next entry") {
      got.push(entry);
    }
    stream.cleanup().await.expect("async cleanup");
    peer.await.expect("peer task join");

    assert_eq!(got, expected);
    assert_eq!(ticks.get(), 4);
    assert!(
      !spill_path.exists(),
      "spill directory must be removed after async cleanup"
    );
  });
}

#[test]
fn run_reader_rejects_bit_flip_and_truncation_with_invalid_data() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut dir = SpillDir::create().await.expect("create spill dir");
    let run_path = dir.path().join("corrupt.bin");
    dir.register_run(run_path.clone());

    let mut raw = Vec::new();
    encode_record(b"alpha-key-01", b"payload-value-01", &mut raw);
    encode_record(b"beta-key-02", b"payload-value-02", &mut raw);

    {
      let mut file = File::create(&run_path).expect("create run");
      let mut flipped = raw.clone();
      let mid = flipped.len() / 2;
      flipped[mid] ^= 0x01;
      file.write_all(&flipped).expect("write flipped run");
    }

    let mut reader = RunReader::open(&run_path).await.expect("open flipped run");
    let err = reader
      .next_entry()
      .await
      .expect_err("bit flip must fail CRC32C check");
    assert!(matches!(err, SortError::Io(ref io) if io.kind() == ErrorKind::InvalidData));
    reader.close();

    {
      let mut file = File::create(&run_path).expect("truncate run");
      file
        .write_all(&raw[..raw.len() - 3])
        .expect("write truncated run");
    }

    let mut trunc_reader = RunReader::open(&run_path)
      .await
      .expect("open truncated run");
    assert_eq!(
      trunc_reader.next_entry().await.expect("first valid record"),
      Some((b"alpha-key-01".to_vec(), b"payload-value-01".to_vec()))
    );
    let err = trunc_reader
      .next_entry()
      .await
      .expect_err("truncated tail must fail with InvalidData");
    assert!(matches!(err, SortError::Io(ref io) if io.kind() == ErrorKind::InvalidData));
    trunc_reader.close();

    dir.cleanup().await.expect("cleanup dir");
    assert!(!dir.path().exists());
  });
}

#[test]
fn sorter_detects_conflict_across_runs_and_cleans_up_on_abort() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut sorter = BackfillSorter::new(16);
    sorter.push(b"k1".to_vec(), b"val-a-longer".to_vec()).await.expect("push 1");
    sorter.push(b"k1".to_vec(), b"val-b-longer".to_vec()).await.expect("push 2");
    let spill_path = sorter
      .spill_dir
      .as_ref()
      .expect("spill dir present")
      .path()
      .to_path_buf();

    let mut stream = sorter.finish().await.expect("open stream across runs");
    let err = stream
      .next_entry()
      .await
      .expect_err("conflicting values for identical key must error");
    assert!(matches!(err, SortError::Conflict));
    stream.cleanup().await.expect("cleanup after conflict");
    assert!(!spill_path.exists());

    // Verify sorter.cleanup() removes spilled runs when aborted before finish().
    let mut aborted = BackfillSorter::new(16);
    aborted.push(b"k2".to_vec(), b"0123456789abcdef".to_vec()).await.expect("push abort");
    let abort_path = aborted
      .spill_dir
      .as_ref()
      .expect("abort spill dir")
      .path()
      .to_path_buf();
    assert!(abort_path.exists());
    aborted.cleanup().await.expect("explicit sorter cleanup");
    assert!(!abort_path.exists());
  });
}
