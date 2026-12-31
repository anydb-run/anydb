# ihash 与 smhasher3 性能评测流程

本流程规范 `ihash` 与 [smhasher3](file:///Users/z/i18n/rs/smhasher3) 在本机及跨平台四主机（`/tmp` 隔离环境）中的性能基准与 20 套质量检验采集方法，以及双份中文文档的自动更新与校验规则。

## 1. 评测原则与文档规范

- **同机同频对比**：不同算法之间只能在**同一台机器、同一主频与编译配置**下横向对比，严禁将不同主频或不同指令集机器的历史日志直接拼在一起比较速度。
- **吞吐量优先，禁止时间延迟单位**：评测与文档仅汇报吞吐量（`GiB/s`、`Mop/s`、`MiB/s`），数值越大越快；**禁止**在面向用户的 README 与翻译文档中出现 `ns`、`ns/op`、`ns/hash`、`纳秒`、`cycles/hash` 等时间或周期延迟表述。
- **表格纯数字与分平台独立制表**：
  - 表格数据单元格只保留**纯数字**（如 `36.00`、`191.5`），禁止在单元格内附带 `GiB/s`、`Mop/s`、`MiB/s` 等单位后缀；单位统一写在表格正上方说明中。
  - **不同硬件平台必须拆分为独立小节与独立表格**（例如分别列出 `Apple M2 Max`、`Intel Xeon Platinum 8269CY`、`AMD EPYC`、`ARM Neoverse-N1`），严禁把多个平台混入同一张表。
- **信息分层与图表现形态**：
  - `ihash` 主文档在 `## 性能评测` 展示含 `ihash` 在内的 7 个核心切片算法（6 个对照库）及 `HashMap`（`u64` / 短串 / `32..=59 B` URL）跨机几何平均，文末 `## 性能评测明细` 展开各平台分档与多位宽 / XOF / 纯 CPU 后备均值及跨平台一致性说明；
  - `smhasher3` 主文档在 `## 综合排行` 展示全 16 个 64 位哈希库排行榜与 `HashMap` 8 库对比，提供 `## 使用` / `## 接口`，并在 `## 各算法未通过测试清单` 展示全 19 组（含 `ihash32/64/128/256`）的 20 套质量套件完整未通过子项，文末 `## 性能评测明细` 展开 4 台主机 13 档明细。
- **对照库约束**：基准对比不包含 `blake3`（仅保留在 `smhasher3/tests/oracle.rs` 作为统计对照单测）。

## 2. 本机基准评测（`smhasher3 --example bench`）

基准二进制使用 `--profile bench`（`lto = "fat"` 等发布优化）。运行前先执行跨 API 一致性校验，随后连续采集 5 组吞吐指标（切片取中位数、`HashMap` 取 7 轮最优值）：

1. `[1]` 16 个 64 位算法在 13 档固定长度下的吞吐（`4 B` 至 `262144 B`，含短键、长键与全长几何平均，`GiB/s`）
2. `[2]` 随机混合短切片吞吐（`0..=16 B`、`17..=64 B`、`1..=128 B`，各 2,048 条随机长度/偏移，`GiB/s`）
3. `[3]` 标准库 `HashMap` 10,000 键读写吞吐（8 个哈希器，随机 `u64`、4..=16 B 短串、32..=59 B URL 的写入与查找，`Mop/s`）
4. `[4]` 多位宽（`hash32/64/128/256`）、`hash_xof` 与 `Stream` 吞吐（`64 B`、`1024 B`、`65536 B`，`GiB/s`）
5. `[5]` 硬件路径、`ihash::cpu::hash64` 纯软件后备与 `lanehash64` 全尺寸对比（`GiB/s`）

本地运行命令（使用独立 `--target-dir` 避免共享锁；追加 `-- --nt` 输出 NestedText，追加 `-- --quality` 输出全 19 组 20 套质量报告 NestedText）：

```bash
CARGO_TARGET_DIR=/tmp/smhasher3_bench_target cargo run --profile bench -p smhasher3 --example bench
CARGO_TARGET_DIR=/tmp/smhasher3_bench_target cargo run --profile bench -p smhasher3 --example bench -- --nt --host-id macos_aarch64 --out /tmp/macos_aarch64.nt
CARGO_TARGET_DIR=/tmp/smhasher3_bench_target cargo run --profile bench -p smhasher3 --example bench -- --quality --out /tmp/quality.nt
rm -rf /tmp/smhasher3_bench_target
```

### 2.1 一键采集、生成 SVG、上传 S3 与输出文档碎片（`./smhasher3/bench/bench.js`）

脚本 [smhasher3/bench/bench.js](file:///Users/z/i18n/rs/smhasher3/bench/bench.js) 通过 `serde_nt` 与 `@i18n.site/nt` 管理 NestedText 数据，调用 [`@i18n.site/rs.action`](file:///Users/z/i18n/rs/rs.action) 的 `benchRun` 调度各主机在 `/tmp` 原生编译评测（严禁交叉编译回退），完成一致性校验、`data/quality.nt` 与 `data/hosts/*.nt` 缓存、白底英文字标 SVG 渲染、经 [s3up](file:///Users/z/i18n/rs/s3up/src/svg.js)（SVGO 压缩 + SHA3-256 去重上传）获取外链，并将对应评测章节与图片链接输出到 `smhasher3/i18n/zh/bench/{rank,quality,detail}.md` 与 `ihash/i18n/zh/bench/{overview,quality,detail}.md`（分别由 `i18n/zh/README.md` 通过 `${ ./bench/*.md }` 引用）：

```bash
# 默认：本机编译并采集 macos_aarch64，合并现有 data/hosts/*.nt 后出图并输出 i18n/zh/bench/*.md
./smhasher3/bench/bench.js

# 仅调度 ~/.config/action/run.js BENCH 中的全部远端主机并行原生编译评测
./smhasher3/bench/bench.js --ssh

# 顺序采集本机 + 全部远端主机（复用现有 data/quality.nt）并输出文档碎片
./smhasher3/bench/bench.js --all

# 全量重测质量清单 + 全主机吞吐采集 + 出图上传 + 重新生成 i18n/zh/bench/*.md
./smhasher3/bench/bench.js --full

# 仅重采全量质量清单并渲染更新文档碎片
./smhasher3/bench/bench.js --quality

# 仅重测单台主机（id 可选：macos_aarch64 / sea / c2 / n1 / winyx）
./smhasher3/bench/bench.js --host sea

# 仅基于现有 smhasher3/bench/data/quality.nt 与 data/hosts/*.nt 重新出图上传并生成文档碎片（加 --offline 保留已有 SVG 链接）
./smhasher3/bench/bench.js --render --offline
```

## 3. 跨平台 `/tmp` 原生隔离评测流程

标准跨平台评测读取 `~/.config/action/run.js` 的 `BENCH` 主机列表（硬件型号、核数、编译/运行指令集均由 `bench.rs` 启动时自动探测并写入 NestedText `host` 字段），禁止使用 `-C target-cpu=native`，所有平台统一按 `.cargo/config.toml` 启用显式基础向量特性：

| 主机                   | 发行版与架构   | 执行与指令集说明                                                                                |
| ---------------------- | -------------- | ----------------------------------------------------------------------------------------------- |
| 本机 (`macos_aarch64`) | macOS arm64    | `.cargo/config.toml` 启用 `+aes,+neon`；本机直接运行                                            |
| `sea`                  | Ubuntu x86_64  | 通过 `rs.action` 将裁剪后工作区打包传至远端 `/tmp`，远端保留 `target/` 增量原生编译并回传 `.nt` |
| `c2`                   | NixOS x86_64   | 远端通过 `ssh ... sh -s` 标准输入执行以兼容 `fish` 等非 POSIX 默认 shell                        |
| `n1`                   | Ubuntu arm64   | 远端原生编译执行（`+aes,+neon`）                                                                |
| `winyx`                | Windows x86_64 | 通过 `bash -c` / `tar` 流式传输工作区与产物，原生编译评测                                       |

`hostCollect.js` 通过 `rs.action` 的 `wsPrune` 自动裁剪无用工作区 crate，仅传输当前 crate 及其传递路径依赖，在远端 `/tmp/<project>/` 增量保留 `target/` 并清理旧源码与产物后原生执行，评测完毕清理 `cargo-sweep` / `cargo-cache` 并拉回 `.nt` 结果；与已缓存或本批首机 `parity` 不一致时立即中止。

## 4. 文档更新、多语言生成与自动审核

每次修改 `/Users/z/i18n/rs/smhasher3/i18n/zh/README.md` 与 `/Users/z/i18n/rs/ihash/i18n/zh/README.md` 并经用户确认后，按需使用限定配置文件执行 `i18n-site` 与 `bun x mdt`：

```bash
set -e
cat > /tmp/ihash_i18n.nt <<'EOF'
-
  dir: ./ihash/i18n
  from: zh
-
  dir: ./smhasher3/i18n
  from: zh
EOF

i18n-site -w /Users/z/i18n/rs -c /tmp/ihash_i18n.nt --plain
(cd /Users/z/i18n/rs && bun x mdt ihash && bun x mdt smhasher3)
rm -f /tmp/ihash_i18n.nt

# 1) 检查禁词（必须无输出）
rg -n -i 'blake3|\bns\b|ns/op|ns/hash|纳秒|cycles/hash' \
  /Users/z/i18n/rs/ihash/i18n/zh/README.md \
  /Users/z/i18n/rs/smhasher3/i18n/zh/README.md

# 2) 检查表格单元格是否误带单位后缀（必须无输出）
rg -n '^\|.*(GiB/s|Mop/s|MiB/s)' \
  /Users/z/i18n/rs/ihash/i18n/zh/README.md \
  /Users/z/i18n/rs/smhasher3/i18n/zh/README.md
```
