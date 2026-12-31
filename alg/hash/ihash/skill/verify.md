# ihash 正确性与哈希质量验证流程

本流程覆盖静态检查、Rust 多特性 / `#![no_std]` / 跨指令集矩阵验证、跨架构四机逐位一致校验、C99 硬件/标量双后端与 Rust `staticlib` 双向 FFI 对拍，以及纯 Rust `smhasher3` 四位宽 20 套完整统计质检。

## 第一层：本地 Clippy、测试套件、`#![no_std]` 与指令集矩阵

为避免与工作区共享 `target` 目录发生文件锁冲突，统一使用独立 `CARGO_TARGET_DIR` 执行检查：

### 1.1 标准测试与规范检查

```bash
export CARGO_TARGET_DIR=/tmp/ihash_test_target
(cd /Users/z/i18n/rs/ihash && ../sh/clippy.sh && ./test.sh)
(cd /Users/z/i18n/rs/smhasher3 && ../sh/clippy.sh && ./test.sh)
cargo run -p ihash --example basic --all-features
cargo run -p smhasher3 --example basic
```

`ihash/tests/` 包含五组核心测试：

- `main.rs`：硬件路径与 `cpu` 纯软后备（含显式 `Level::baseline`）、所有边界分段长度（`0..=4096 B`）、随机字节/非对齐偏移、`IHasher`/`HashMap`、以及针对 `compress_33_64` 的 512-bit `<= 3 bits` 多位置/多种子稀疏差分碰撞回归测试。
- `stream.rs`：`hash32` / `hash64` / `hash128` / `hash256` / `hash_xof` 与 `Stream` 严格前缀一致、`seek` 随机定位、逐字节分片吸收等价性、`std::io::Read` 等。
- `c.rs`：`ihash::c` ABI 对空指针/负长度/多种子/XOF/`xor_stream` 与 Rust 根 API 一致性校验。
- `adversarial.rs`：132 B 等长差分见证与百万种子 1+4 B 差分对、多重碰撞与陪集洪泛防御、跨长度差分见证、种子非对称性以及连续/跨线程哈希表独立随机种子检验。
- `smhasher3.rs`：`ihash32/64/128/256` 的 `Sanity` + `BadSeed` 快速校验与发布模式 20 套全量质检（`#[ignore]`）。

### 1.2 `#![no_std]` 与全目标硬件指令集静态分派检查

使用独立脚本 [check_isa.sh](file:///Users/z/i18n/rs/ihash/check_isa.sh) 一次性覆盖本机（`std` / `cpu` / `c` / `#![no_std]`）、`aarch64`（`-aes` 与 `+aes,+neon`）、`x86_64` 六档 SIMD（`-aes`、`+aes,+sse2,-avx`、`+aes,+avx,+sse2,-avx2,-vaes`、`+aes,+avx2,-vaes,-avx512f`、`+aes,+avx2,+vaes,-avx512f`、`+aes,+avx2,+vaes,+avx512f`）、`i686` 四档以及 `wasm32-unknown-unknown` `#![no_std]`（macOS 下共 51 组组合，Linux 因缺少 `i686` `std` 库跳过 6 组共 45 组，全部开启 `-D warnings -W clippy::absolute_paths`）：

```bash
cd /Users/z/i18n/rs
CARGO_TARGET_DIR=/tmp/ihash_isa_target ./ihash/check_isa.sh --clean
```

## 第二层：跨架构四机逐位一致校验（`PARITY_CHECKSUM`）

按 [性能评测流程](./bench.md) 第 3 节打包 `/tmp/smhasher3_verify.tar.gz`（或直接运行 `./smhasher3/bench/bench.js --all`），在四台异构主机运行一致性自检：

1. **快速测试编译提示**：集成测试中包含大量跨 crate `#[inline(always)]` 短键调用；若直接按 `profile.release` 单 CGU + fat LTO 编译测试文件，部分宿主机上 LLVM 耗时极长。四机功能验证可临时传入快速编译覆盖（不可用于性能测速）：
   ```bash
   cargo test --offline --release --all-features --target-dir /tmp/smhasher3_verify/target \
     --config 'profile.release.lto=false' \
     --config 'profile.release.codegen-units=16' \
     --config 'profile.release.opt-level=1'
   ```
2. **四机运行 `smhasher3 --example bench` 启动 `verify_parity()`**：
   每次运行均在正式计时前扫描 `0..=66_000 B` 覆盖所有分段边界、3 组种子、全部 4 个位宽、`hash_xof`、`Stream` 与 `ihash::cpu`，最后输出 `parity`（`lo128` / `hi256` / `xof_tail`）。
   四机（Apple M2 Max、Xeon 8269CY、AMD EPYC `c2`、ARM Neoverse-N1 `n1`）的三组 64 位指纹 **必须逐字相等**。

## 第三层：C ABI 与 Rust `staticlib` 构建验证

```bash
cd /Users/z/i18n/rs
CARGO_TARGET_DIR=/tmp/ihash_c_target cargo rustc -p ihash --release --features c --crate-type staticlib
```

静态库位于 `/tmp/ihash_c_target/release/libihash.a`，头文件位于 [include/ihash.h](file:///Users/z/i18n/rs/ihash/include/ihash.h)。

## 第四层：`smhasher3` 全 4 位宽 20 套质量验收

### 4.1 快速质量验收

```bash
cargo test -p ihash --all-features --test smhasher3 -- --nocapture
```

### 4.2 全量 4 位宽 20 套 `SMHasher3` 质量验收

确定核心算法定稿后，对全部 4 个位宽在发布模式下跑完整 20 套检验（`Sanity`、`Avalanche`、`BIC`、`Zeroes`、`Cyclic`、`Sparse`、`Permutation`、`Text`、`TwoBytes`、`PerlinNoise`、`Bitflip` 与 8 套 `Seed*` 及 `BadSeeds`）：

```bash
CARGO_TARGET_DIR=/tmp/ihash_smh3_target cargo test -p ihash \
  --test smhasher3 --release --config 'profile.release.panic="unwind"' \
  -- --ignored --nocapture --test-threads=1 \
  ihash32_pass_smhasher3 ihash64_pass_smhasher3 ihash128_pass_smhasher3 ihash256_pass_smhasher3
```

同时可通过 `smhasher3 --example bench -- --quality` 对 4 个位宽与 15 个主流对照库执行全量质检并校验所有 `ihash*` 位宽均为 `pass = true, fail_cnt = 0`。
