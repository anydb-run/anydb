use memento_hash::NodeId;
use quepaxa_io::PriorityRng;

#[test]
fn priority_rng_preserves_frozen_splitmix64_stream() {
  let mut rng = PriorityRng::new(NodeId(1));
  let got: Vec<u64> = (0..4).map(|_| rng.next_priority()).collect();
  assert_eq!(
    got,
    vec![
      3_852_735_613_347_767_282,
      13_977_018_513_994_072_134,
      10_334_016_188_680_100_889,
      13_647_284_511_564_753_646,
    ]
  );
}
