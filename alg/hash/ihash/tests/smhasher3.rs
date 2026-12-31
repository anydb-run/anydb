use ihash::seed::{hash32, hash64, hash128, hash256};
use smhasher3::{Config, Digest, FnHash, HashMeta, TestId, run, verify};

fn run_width<O: Digest>(name: &'static str, f: fn(&[u8], u64) -> O, cfg: &Config) {
  let hasher = FnHash::new(name, f).with_meta(HashMeta::default());
  let code = verify(&hasher);
  assert_ne!(code, 0, "{name} verify must be non-zero");

  let rep = run(&hasher, cfg);
  eprintln!("{name}: verify=0x{code:08x}\n{rep}");
  assert!(
    rep.pass && rep.fail_cnt == 0,
    "{name} failed SMHasher3 suites: {:?}",
    rep.fail_li
  );
}

#[test]
fn ihash_smhasher3_sanity() {
  let cfg = Config {
    ncpu: 1,
    vcode: false,
    test_li: vec![TestId::Sanity, TestId::BadSeed],
    ..Config::default()
  };
  run_width("ihash32", hash32, &cfg);
  run_width("ihash64", hash64, &cfg);
  run_width("ihash128", hash128, &cfg);
  run_width("ihash256", hash256, &cfg);
}

fn quality_cfg() -> Config {
  Config {
    vcode: false,
    test_li: TestId::QUALITY_LI.to_vec(),
    ..Config::default()
  }
}

#[test]
#[ignore = "full 20-suite SMHasher3 quality verification for ihash32 (release mode)"]
fn ihash32_pass_smhasher3() {
  run_width("ihash32", hash32, &quality_cfg());
}

#[test]
#[ignore = "full 20-suite SMHasher3 quality verification for ihash64 (release mode)"]
fn ihash64_pass_smhasher3() {
  run_width("ihash64", hash64, &quality_cfg());
}

#[test]
#[ignore = "full 20-suite SMHasher3 quality verification for ihash128 (release mode)"]
fn ihash128_pass_smhasher3() {
  run_width("ihash128", hash128, &quality_cfg());
}

#[test]
#[ignore = "full 20-suite SMHasher3 quality verification for ihash256 (release mode)"]
fn ihash256_pass_smhasher3() {
  run_width("ihash256", hash256, &quality_cfg());
}
