# mcut 多语种分词器需求与重构方案

> 状态：方案已确认，实施中。

## 1. 目标

实现独立 crate `mcut` 与配套训练打包工具 `mcut_train`，提供：

- 多语种分词：中文（`zh`）、日文（`ja`）、韩文（`ko`）、英文（`en`）、泰文（`th`）、俄文（`ru`）、阿拉伯文（`ar`）。
- 每种语言一个独立文件，放在 `src/i18n/` 下，统一静态分派与 `Segmenter` trait。
- 支持三种分词模式：`Precise`（精确）、`Full`（全模式）、`Search`（搜索索引）。
- 不依赖 `jieba-rs`、`lindera`、`charabia` 等外部分词库，运行时仅依赖 `thiserror` 与 `ihash`。
- **零拷贝与小内存**：基于 Vaporetto 风格 Pointwise 线性边界分类（PLC）+ 偏移打包 PtrHash MPHF + 最小无环无权 FST，单语种模型约 0.4–0.8 MB（上限 1.5 MB），直接以 `&'static [u8]` 零拷贝映射，无 `LazyLock` 解析与堆分配。
- **外部字典零启动内存**：内置模型按需缺页加载；使用外部 `Model::from_slice` 时不触碰内置模型页，且提供 `embed-zh`/`embed-ja`/`embed-th`/`embed` Cargo features 可在编译期彻底剥离。
- **O(1) 流式推理与零 `unsafe`**：`#![forbid(unsafe_code)]`，使用 64 槽栈环形缓冲区（`idx & 63` 位掩码）单遍 $O(N)$ 输出 `Token<'a>`，保留原始 UTF-8 字节偏移。

## 2. 核心算法与数据结构

### 2.1 Vaporetto 风格 Pointwise 线性边界分类（PLC）

将分词转为每个字符间隙 $b$（位于 `c[b-1]` 与 `c[b]` 之间）的线性打分 $s_b = \text{bias} + \sum w_f$（彻底取消 Viterbi DP）：

- **字符类型 4-gram 上下文**：`(t[b-2], t[b-1], t[b], t[b+1])`（8 种类型）直接打包为 12 位索引，查 `[i16; 4096]` 扁平表（8 KB）。
- **单字特征**：`c[p]` 命中排序表返回 `[i8; 4]`，分别累加至边界 `p+2, p+1, p, p-1`。
- **2/3-gram 偏移打包特征**：`(c[p], c[p+1])` 返回 `[i8; 3]`、` (c[p], c[p+1], c[p+2])` 返回 `[i8; 2]`，存储在 PtrHash 风格 MPHF（24-bit 非零指纹 + 3 字节权重，总槽宽 6 字节，不存原始字符串）。
- **极简无权词集边界指示特征**：Daciuk (2000) 最小无环无权 FST（仅 1-bit 终结标记），按词长分 5 桶（`2, 3, 4, 5, 6+`），提供左边界、右边界与词内惩罚权重。
- **泰文 TCC 约束**：对 `Lang::Th` 启用确定性有限状态机 **Thai Character Cluster (TCC)**，锁定不可拆分的辅音-元音-声调簇内部边界。

### 2.2 `.mcut` 四段式零拷贝二进制格式

1. **Header（64 字节）**：Magic `MCUT`、版本、`lang_id`、`flag`（`USE_TCC` / `HAS_FST`）、`max_word_char <= 32`、`bias`、`search_threshold`、`scale_x100`、5 桶词典权重 `[i8; 15]`、四段长度与 `ihash::hash32` 校验和。
2. **TypeLut**：8,192 字节扁平 `[i16; 4096]` 表。
3. **UniChar**：有序 `u32` 码点数组 + 并行 `[i8; 4]` 权重数组。
4. **NgramMphf**：`seed` + `bucket_count` + `slot_count` + `pilot_li`（每桶 1 字节）+ `slot_li`（每槽 6 字节）。
5. **WordFst**：Daciuk 增量最小化无环 FST，边按字节升序并编码 `delta = state_off - child_off`（ULEB128）。

## 3. 核心 API 设计

- `Lang`：具体语种枚举 `Zh | Ja | Ko | En | Th | Ru | Ar`（不含 `Auto`）。
- `CutMode`：`Precise | Full | Search`。
- `CutOption`：`mode: CutMode`、`keep_separator: bool`。
- `Segmenter` / `SegmenterExt`：静态分派（无 `dyn`），核心 `cut_each<'a, F: FnMut(Token<'a>)>` 流式回调，附带 `cut_into` / `cut_vec`。
- `LangSegmenter<'a>`：静态枚举包装 `Plc(PlcSegmenter<'a>) | Word(WordSegmenter)`。
- `Model<'a>` / `OwnedModel` / `ModelStat`：`Model::from_slice` 零拷贝解析与校验。
- `UserDict`：`UserDict::from_text` / `from_iter` 构建运行时硬边界覆盖层（复用同一套 FST，词首尾强制切分、词内禁止切分）。
- `Cutter<'a>` / `CutterBuilder<'a>`：`Cutter::new(lang)`、`Cutter::auto()`、`Cutter::builder().with_model(...).with_user_dict(...).build()`。

## 4. 模式语义

- **`Precise`**：PLC 边界分 $s_b > 0$ 切分，叠加 TCC 禁切位与 `UserDict` 硬边界覆盖。
- **`Search`**：对字符长度 $>2$ 的 `Precise` 词，先在 FST 与 `UserDict` 中输出去重 2/3 字子词；若无词典子词命中（OOV 复合词），则依据环形缓冲内保留的分数按 $s_k > \text{search\_threshold}$ 进行弱边界兜底拆词，最后输出原词。
- **`Full`**：输出 FST 与 `UserDict` 在各起点的全部重叠匹配；无匹配时中文按单字、日文按细脚本连续段、泰文按 TCC 簇回退。

## 5. `mcut_train` 训练与打包工作区 crate

- 纯 Rust 坐标下降 L1 正则 L2-loss 线性 SVM 求解器（与 `mcut` 通过 `build` feature 共享特征提取、MPHF 构建与 `.mcut` 编码）。
- 支持 `train` / `eval` / `inspect` 子命令，完成训练、权重 `i8` 量化、$\tau_{\text{search}}$ 自动标定、`.mcut` 打包及 F1/吞吐/分节内存评测。

## 6. 质量与文档要求

- `../sh/clippy.sh` 零警告通过（禁止 `#[allow(...)]`），`./test.sh` 全量通过。
- 严格遵守 `../skill/rust.md` 命名规范（标识符禁用英文复数，多值用 `_li` 后缀）。
- 按 `../skill/doc.md` 撰写 `i18n/zh/README.md` 与 `examples/cut.rs`。
