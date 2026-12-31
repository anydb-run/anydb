import { mkdir } from 'node:fs/promises'
import { join } from 'node:path'
import {
  parityAssert,
  svgImgLi,
  tableMd
} from '@i18n.site/rs.action/util/benchMd.js'
import {
  CASE_ORDER_LI,
  DETAIL_ALT,
  LANG_ZH,
  MCUT_ZH_DIR,
  OVERVIEW_ALT,
  caseAlloc,
  caseRate,
  engineFind,
  fmt1,
  fmt2,
  hostSpec,
  hostTitle
} from './hostConf.js'

const EXIT_PARITY = 4,
  parityKey = (parity_li) =>
    parity_li
      .map(
        (item) => item.case + ':' + item.token_count + ':' + item.stream_hash
      )
      .join('|'),
  memRowLi = (data) =>
    data.engine_li.map((eng) => [
      '`' + eng.name + '`',
      fmt2(eng.init_ms),
      fmt1(eng.live_kb),
      fmt1(eng.peak_kb),
      String(eng.init_alloc_count),
      String(eng.rss_kb)
    ]),
  thruRowLi = (data) =>
    data.engine_li.map((eng) => [
      '`' + eng.name + '`',
      ...CASE_ORDER_LI.map((case_id) => {
        const rate = caseRate(eng, case_id)
        return rate === null ? '-' : fmt2(rate)
      })
    ]),
  allocRowLi = (data) =>
    data.engine_li.map((eng) => {
      const alloc_info = caseAlloc(eng, 'zh_doc')
      return [
        '`' + eng.name + '`',
        String(alloc_info?.call_alloc_count ?? 0),
        String(alloc_info?.call_alloc_byte ?? 0)
      ]
    }),
  overviewRender = (host, data, overview_url) => {
    const stream = engineFind(data, 'mcut-stream'),
      sm = engineFind(data, 'mcut-sm'),
      jieba = engineFind(data, 'jieba-rs'),
      charabia = engineFind(data, 'charabia'),
      head_li = [
        '引擎',
        '冷启动 (ms)',
        '常驻 Live 堆 (KB)',
        'Max RSS (KB)',
        'zh_doc (MB/s)',
        'zht_doc (MB/s)',
        'mixed_doc (MB/s)',
        '稳态每次分配'
      ],
      pickRow = (eng) => {
        const alloc_info = caseAlloc(eng, 'zh_doc')
        return [
          '`' + eng.name + '`',
          fmt2(eng.init_ms),
          fmt1(eng.live_kb),
          String(eng.rss_kb),
          fmt2(caseRate(eng, 'zh_doc') ?? 0),
          caseRate(eng, 'zht_doc') === null
            ? '-'
            : fmt2(caseRate(eng, 'zht_doc')),
          caseRate(eng, 'mixed_doc') === null
            ? '-'
            : fmt2(caseRate(eng, 'mixed_doc')),
          alloc_info && alloc_info.call_alloc_count > 0
            ? alloc_info.call_alloc_count +
              ' 次 / ' +
              alloc_info.call_alloc_byte +
              ' B'
            : '0 次 / 0 B'
        ]
      },
      line_li = [
        ...svgImgLi(OVERVIEW_ALT, overview_url),
        '实测平台：**' +
          hostTitle(host) +
          '**（`' +
          hostSpec(host, LANG_ZH) +
          '`），各引擎在独立子进程中隔离采集（[mcut_bench](https://atomgit.com/anydb/alg-text/tree/main/mcut_bench)）：',
        '',
        tableMd(
          head_li,
          [stream, sm, jieba, charabia].filter(Boolean).map(pickRow),
          [1, 2, 3, 4, 5, 6]
        ),
        '',
        "- **零堆常驻与极低 RSS**：`mcut-stream` / `mcut-sm` 仅通过 `&'static [u8]` 只读缺页映射，`Init Heap = 0.0 KB`，较 `jieba-rs`（" +
          fmt1((jieba?.live_kb ?? 0) / 1024) +
          ' MB 堆）与 `charabia`（' +
          fmt1((charabia?.live_kb ?? 0) / 1024) +
          ' MB 堆）节省约一个数量级物理内存。',
        '- **热路径零堆分配**：`cut_each` 流式接口在每次文档切分中执行 `0` 次堆分配；`jieba-rs` 与 `charabia` 每次分别产生 `1` 次与上千次堆分配。',
        '- **简繁与多语全覆盖**：`mcut-stream` 与 `mcut-sm` 原生支持简体中文、繁体中文、日文、泰文与七语混杂文本；`charabia` 在离线默认特性下不含日语，详见[完整评测明细](https://atomgit.com/anydb/alg-text/blob/main/mcut/i18n/zh/bench/detail.md)。'
      ]
    return line_li.join('\n') + '\n'
  },
  detailRender = (host, data, detail_url, parity_li) => {
    const case_note = data.case_li
        .map((item) => '`' + item.id + '` (' + item.byte + ' B)')
        .join('、'),
      line_li = [
        ...svgImgLi(DETAIL_ALT, detail_url),
        '测试环境：**' +
          hostTitle(host) +
          '**（`' +
          hostSpec(host, LANG_ZH) +
          '`），编译配置 `profile.bench`（`opt-level = 3, lto = "fat", codegen-units = 1`），每次测试预热 8 轮并自适应校准至 ≥ `' +
          data.meta.target_bench_ms +
          ' ms`。',
        '',
        '测试语料：' + case_note + '。',
        '',
        '### 内存与冷启动开销',
        '',
        tableMd(
          [
            'Engine',
            'Init (ms)',
            'Heap Live (KB)',
            'Heap Peak (KB)',
            'Init Allocs',
            'Max RSS (KB)'
          ],
          memRowLi(data),
          [1, 2, 3, 4, 5]
        ),
        '',
        '### 各场景吞吐对比（MB/s，越高越好）',
        '',
        tableMd(
          ['Engine', ...CASE_ORDER_LI],
          thruRowLi(data),
          [1, 2, 3, 4, 5, 6, 7]
        ),
        '',
        '### 稳态单次分词堆分配（zh_doc）',
        '',
        tableMd(
          ['Engine', 'Allocs / call', 'Bytes / call'],
          allocRowLi(data),
          [1, 2]
        ),
        '',
        '### 流式与切片输出一致性校验',
        '',
        tableMd(
          ['场景', '词元数', 'cut_each 64-bit 指纹', 'cut 64-bit 指纹', '一致'],
          parity_li.map((item) => [
            '`' + item.case + '`',
            String(item.token_count),
            '`' + item.stream_hash + '`',
            '`' + item.vec_hash + '`',
            item.matched ? 'PASS' : 'FAIL'
          ]),
          [1]
        ),
        '',
        '说明：`mcut-zh` 仅初始化简体/繁体中文模型；`mcut-stream` 与 `mcut-sm` 预热中、日、泰全三语模型（分别为 `lg` 与 `sm` 词表）；`charabia` 在离线环境下启用 `chinese,thai,hebrew,greek,vietnamese,khmer,german-segmentation,turkish,swedish-recomposition` 特性。'
      ]
    return line_li.join('\n') + '\n'
  }

export default async (bench_md_dir, pair_li, overview_url, detail_url) => {
  const [host, data] = pair_li[0],
    mapped = pair_li.map(([host_item, host_data]) => [
      host_item,
      { ...host_data, parity: host_data.parity_li }
    ]),
    parity_li = parityAssert(
      mapped,
      parityKey,
      (host_item) => host_item[0],
      EXIT_PARITY
    ),
    overview_md = overviewRender(host, data, overview_url),
    detail_md = detailRender(host, data, detail_url, parity_li)

  await Promise.all([
    mkdir(bench_md_dir, { recursive: true }),
    mkdir(join(MCUT_ZH_DIR, 'bench'), { recursive: true })
  ])
  await Promise.all([
    Bun.write(join(bench_md_dir, 'overview.md'), overview_md),
    Bun.write(join(bench_md_dir, 'detail.md'), detail_md),
    Bun.write(join(MCUT_ZH_DIR, 'bench.md'), overview_md),
    Bun.write(join(MCUT_ZH_DIR, 'bench', 'detail.md'), detail_md)
  ])
}
