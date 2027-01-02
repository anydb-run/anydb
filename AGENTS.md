开发之前，先阅读 ./sh/skill/rust.md 的代码规范（该目录为外部通用模板，凡与下文 AnyDB 仓内覆盖条款冲突者，一律以本文件为准）。

开发之后：

1. 运行零 cargo 秒级门禁 bun ./tool/fastGate.js --diff main 与 bun ./tool/topoCheck.js，Rust 编译与 ./test.sh 交由远端验证机执行
2. 开子代理读取规范并执行代码审查与收敛优化
3. 阅读 ./sh/skill/doc.md，修订文档

## AnyDB 仓内覆盖条款

1. 零无门禁 unsafe：严禁为追求性能使用 get_unchecked 或 unwrap_unchecked 绕过边界检查，每处 unsafe 须附英文 // SAFETY: 不变量说明并遵循 clippy.toml 门禁
2. 生产零 panic 原语：src/ 生产源码严禁出现 unwrap、expect、panic!、todo!、println!、dbg! 与未标注 // reason: 的 let _ = 吞错
3. 整数转换禁裸 as：跨位宽或有符号整数转换统一使用 try_from 或 try_into，禁止使用裸 as 截断或符号重解释
4. 禁锁禁并发原语：禁止使用 parking_lot、std::sync::{Mutex, RwLock, Arc}、std::sync::atomic、papaya 与 std::collections::{HashMap, HashSet}，散列集合统一使用 ihash
5. 单核非 Send 模型与异步测试：运行时与异步测试统一基于仓内 hio（禁止使用 compio）
6. 校验和与单调时钟：校验和统一使用 crc32c_simd（禁止 crc32fast）；业务层禁止直接调用 coarsetime、std::time::Instant 或 SystemTime::now() 绕过运行时单调时钟域
7. 注释与测试目录：代码注释统一使用英文，禁止在 src/ 内联编写 #[cfg(test)]，测试统一置于独立 tests/ 目录
8. 工作树流程：并行开发统一通过根仓 ./tool/dev/wt.js 在 /tmp/wt/anydb/<lane> 目录推进（禁止使用已禁用的 jcode run 或 /tmp/worktree/），合入前须通过 fastGate 门禁
9. 测试流程覆盖声明：明确否定并覆盖外部软链接 ./sh/ai_test.md 中关于在 src/ 编写内联 #[cfg(test)]、运行 ./sh/clippy.sh 与运行 ./sh/cov 的条款；AnyDB 全部测试统一置于独立 tests/ 目录，本地仅运行零 cargo 静态门禁（fastGate.js 与 topoCheck.js），编译、clippy 与测试统一交由远端验证机执行
10. 转写规范覆盖声明：明确否定并覆盖外部软链接 ./sh/skill/transpile.md 中关于 aok::Void、./sh/new.sh、../sh/clippy.sh、compio、中文注释与 #[ctor::ctor(unsafe)] 的条款；AnyDB 统一使用 crate Result 与 thiserror（禁止 aok::Void）、统一使用 ./new.js 创建 crate（禁止 ./sh/new.sh）、统一使用 hio（禁止 compio）、注释统一使用英文、测试日志初始化统一使用 #[ctor::ctor]（禁止 #[ctor::ctor(unsafe)]）

## 通用协作规范

代码注释用英文，回复用中文。
Markdown 禁止使用加粗。
中文文档不要写英文副标题，避免过度使用英文术语（如用「代码审查」代替 Review）。
理解或定位代码，优先使用 ./search.sh "<符号名或问题>"，而不是直接全文扫描。

## 提交与推送

完成本仓库的相关测试和代码审查，确认通过后，默认自动提交本次相关改动并推送到 GitHub 上游 anydb-run/anydb，无需再次确认。用户后续的明确指示优先。

推送前核对目标仓库、分支和提交范围。保留用户的暂存区、并行工作和本地数据，不夹带无关改动、未发布的其他提交或凭据。若当前分支含无关提交，从最新上游单独准备本次改动，不强推。验证失败或缺少权限时，说明阻碍及未发布范围。
