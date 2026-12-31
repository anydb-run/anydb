import { fmt1, fmt2, fmtPct, fmtTime, fmtX, geomean } from './svgBase.js'

const OVERVIEW_LINK_RE = /!\[[^\]]*\]\(([^)]+)\)/g,
  fmtDiffPct = (bit_v, ico_v) => fmtPct(ico_v / bit_v),
  speedGmLine = (host) => {
    const ser = geomean(host.row_li.map((r) => r.ser[0] / r.ser[1])),
      de = geomean(host.row_li.map((r) => r.de[0] / r.de[1])),
      bor_li = host.row_li.filter((r) => r.bor).map((r) => r.bor[0] / r.bor[1]),
      bor = bor_li.length ? fmtX(geomean(bor_li)) : '-',
      zt = geomean(host.row_li.map((r) => r.zt[0] / r.zt[1]))
    return (
      '| ' +
      host.label +
      ' | ' +
      fmtX(ser) +
      ' | ' +
      fmtX(de) +
      ' | ' +
      bor +
      ' | ' +
      fmtX(zt) +
      ' |'
    )
  },
  overviewMd = (host_li, size_li, speed_url, size_url) => {
    const all_de = geomean(
        host_li.flatMap((h) => h.row_li.map((r) => r.de[0] / r.de[1]))
      ),
      all_zt = geomean(
        host_li.flatMap((h) => h.row_li.map((r) => r.zt[0] / r.zt[1]))
      ),
      raw_sav = (1 - geomean(size_li.map((r) => r.raw[1] / r.raw[0]))) * 100,
      zlib_sav = (1 - geomean(size_li.map((r) => r.zlib[1] / r.zlib[0]))) * 100,
      zstd_sav = (1 - geomean(size_li.map((r) => r.zstd[1] / r.zstd[0]))) * 100,
      gm_row_li = host_li.map(speedGmLine)

    const img_li =
      speed_url && size_url
        ? [
            '',
            '![跨平台序列化、反序列化与 zstd 压缩速度对比](' + speed_url + ')',
            '',
            '![编码体积与二次压缩体积对比](' + size_url + ')'
          ]
        : []

    return [
      '基于 [rust_serialization_benchmark](https://github.com/djkoloski/rust_serialization_benchmark) 的四组数据集（`log`、`mesh`、`minecraft_savedata`、`mk48`，评测代码见 [icode_bench](https://atomgit.com/anydb/alg-codec/tree/main/icode_bench)），在 Apple M2 Max 与 AMD EPYC 双平台上，与 `bitcode 0.6.9` 对比的几何平均结果：原始编码体积减小 ' +
        fmt1(raw_sav) +
        '%（`zlib` 减小 ' +
        fmt1(zlib_sav) +
        '%、`zstd` 减小 ' +
        fmt1(zstd_sav) +
        '%），反序列化加速 ' +
        fmt2(all_de) +
        'x，`zstd` 二次压缩加速 ' +
        fmt2(all_zt) +
        'x，完整分场景明细见文末「性能评测明细」。',
      ...img_li,
      '',
      '双平台几何平均加速比（`bitcode / icode`，大于 `1.00x` 表示 `icode` 更快）：',
      '',
      '| 平台 | 序列化 | 反序列化 | 借用解码 | zstd 压缩 |',
      '| --- | ---: | ---: | ---: | ---: |',
      ...gm_row_li,
      ''
    ].join('\n')
  },
  hostTableMd = (host) => {
    const line_li = [
      '### ' + host.label,
      '',
      '下表记录单线程运行耗时（括号内为相对 `bitcode 0.6.9` 的耗时增减，负值为更快）：',
      '',
      '| 数据集 | 库 | 序列化 | 反序列化 | 借用解码 | zstd 压缩 |',
      '| --- | --- | ---: | ---: | ---: | ---: |'
    ]
    for (const r of host.row_li) {
      line_li.push(
        '| `' +
          r.id +
          '` | `bitcode 0.6.9` | ' +
          fmtTime(r.ser[0]) +
          ' | ' +
          fmtTime(r.de[0]) +
          ' | ' +
          (r.bor ? fmtTime(r.bor[0]) : '-') +
          ' | ' +
          fmtTime(r.zt[0]) +
          ' |',
        '| `' +
          r.id +
          '` | `icode` | ' +
          fmtTime(r.ser[1]) +
          ' (' +
          fmtDiffPct(r.ser[0], r.ser[1]) +
          ') | ' +
          fmtTime(r.de[1]) +
          ' (' +
          fmtDiffPct(r.de[0], r.de[1]) +
          ') | ' +
          (r.bor
            ? fmtTime(r.bor[1]) + ' (' + fmtDiffPct(r.bor[0], r.bor[1]) + ')'
            : '-') +
          ' | ' +
          fmtTime(r.zt[1]) +
          ' (' +
          fmtDiffPct(r.zt[0], r.zt[1]) +
          ') |'
      )
    }
    return line_li.join('\n')
  },
  detailMd = (host_li, size_li, parity_li) => {
    const size_row_li = []
    for (const r of size_li) {
      size_row_li.push(
        '| `' +
          r.id +
          '` | `bitcode 0.6.9` | ' +
          r.raw[0] +
          ' | ' +
          r.zlib[0] +
          ' | ' +
          r.zstd[0] +
          ' |',
        '| `' +
          r.id +
          '` | `icode` | ' +
          r.raw[1] +
          ' (' +
          fmtDiffPct(r.raw[0], r.raw[1]) +
          ') | ' +
          r.zlib[1] +
          ' (' +
          fmtDiffPct(r.zlib[0], r.zlib[1]) +
          ') | ' +
          r.zstd[1] +
          ' (' +
          fmtDiffPct(r.zstd[0], r.zstd[1]) +
          ') |'
      )
    }
    const parity_row_li = parity_li.map(
      (p) => '| `' + p.id + '` | ' + p.len + ' | `' + p.fnv64 + '` |'
    )

    return [
      '评测脚本见 [icode_bench](https://atomgit.com/anydb/alg-codec/tree/main/icode_bench)，采用 `profile.bench` 编译参数（`opt-level = 3, lto = "fat", codegen-units = 1`），对比版本为 `bitcode 0.6.9`：',
      '',
      '- Apple M2 Max：`darwin · aarch64 · NEON`',
      '- AMD EPYC：`linux · x86_64 · AVX2`（EPYC with IBPB）',
      '',
      ...host_li.map((h) => hostTableMd(h) + '\n'),
      '### 编码与压缩体积',
      '',
      '输出流采用确定性小端序格式，双平台字节数完全一致（单位字节）：',
      '',
      '| 数据集 | 库 | 原始体积 | zlib | zstd |',
      '| --- | --- | ---: | ---: | ---: |',
      ...size_row_li,
      '',
      '### 跨架构一致性校验',
      '',
      '在 `aarch64` 与 `x86_64` 双端运行 `cargo bench -p icode_bench --bench bench -- --parity`，编码输出字节长度与 FNV-64 摘要完全相同：',
      '',
      '| 数据集 | 字节数 | FNV-64 摘要 |',
      '| --- | ---: | --- |',
      ...parity_row_li,
      ''
    ].join('\n')
  },
  existingUrlLi = (txt) => {
    const out = []
    for (const m of txt.matchAll(OVERVIEW_LINK_RE)) {
      out.push(m[1])
    }
    return out
  }

export { detailMd, existingUrlLi, overviewMd }
