[![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# crc32c_simd

硬件加速的 Castagnoli 校验库，支持流式零分配增量计算与无标准库环境下的安全表驱动回退。

## 核心特性

- 硬件指令快路径：在 aarch64 下使用三路并行 CRC 指令与编译期位移表折叠，在 x86_64 下使用三路 SSE4.2 指令并结合运行期特性检测自动分派。
- 编译期安全回退：在不支持硬件加速或禁用 std 特性的目标上自动回退到编译期生成的八路切片查表实现。
- 零分配流式接口：提供单次校验 crc32c、增量续算 crc32c_append 与可复用状态机 Crc32cHasher。

## 使用演示

```rust
use crc32c_simd::{Crc32cHasher, crc32c, crc32c_append};

fn main() {
  // 单次计算标准测试向量
  let digest = crc32c(b"123456789");
  assert_eq!(digest, 0xe306_9283);

  // 分段续算与流式哈希器结果一致
  let appended = crc32c_append(crc32c(b"1234"), b"56789");
  let mut hasher = Crc32cHasher::new();
  hasher.update(b"1234");
  hasher.update(b"56789");
  assert_eq!(appended, digest);
  assert_eq!(hasher.finalize(), digest);
}
```
