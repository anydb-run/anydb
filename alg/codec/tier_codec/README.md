[![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# tier_codec

面向单核无锁存储引擎的分层压缩编解码库，内置媒体魔数旁路、FearlessSIMD 熵快筛、解压炸弹防护与时间片协作式让出。

## 核心特性

- 核内复用状态：LocalTierCodec 显式标记为不可跨线程发送，常驻复用 lz4_flex 压缩哈希表与纯 Rust mzstd 编解码器。
- 魔数与高熵快筛：自动识别 JPEG、PNG、WebP、MP4、HEIC、GZIP、ZSTD 等已压缩魔数并直接旁路，对大块输入抽样使用 FearlessSIMD 统计分布，支持透传 inherited_high_entropy 避免重复探测。
- 收益与安全护栏：压缩率不足约 3.125% 或输入过小时自动回退 Raw；严格校验解压上限与解码窗口防止解压炸弹。
- 协作式批量调度：提供 Sans-I/O 异步批量接口，按时间预算自动触发协程让出。
- 旧机制退役清单：原有 lz4_frame 仍由 worker/deploy、kv/format、sql/exec、sql/trigger 独立使用，待后续各自排期迁入 tier_codec 后统一退役。

## 使用演示

```rust
use tier_codec::{LocalTierCodec, TierProfile};

fn main() {
  let mut codec = LocalTierCodec::new().unwrap();
  let input = b"example-structured-object-payload-for-tier-codec-".repeat(16);
  let enc = codec.encode(&input, TierProfile::Hot, false).unwrap();
  let dec = codec.decode(enc.codec, &enc.payload, enc.raw_len).unwrap();
  assert_eq!(dec, input);
}
```
