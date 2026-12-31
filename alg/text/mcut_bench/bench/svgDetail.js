import {
  CASE_ORDER_LI,
  LANG_EN,
  MONO_FONT,
  SANS_FONT,
  SVG_BG,
  SVG_CARD,
  SVG_GRID,
  SVG_INK,
  SVG_MUTED,
  SVG_OK_BG,
  SVG_OK_BORDER,
  SVG_OK_INK,
  SVG_SUBTLE,
  SVG_TRACK,
  SVG_WIN_BG,
  SVG_WIN_BORDER,
  SVG_WIN_INK,
  barStrokeAttr,
  caseAlloc,
  caseRate,
  engineFind,
  fmt1,
  fmt2,
  hostSpec,
  hostTitle,
  svgHead,
  xmlEsc
} from './hostConf.js'

const H = 496,
  ENGINE_SPEC_LI = [
    ['mcut-stream', '#1d4ed8', true],
    ['mcut-sm', '#0ea5e9', true],
    ['mcut-vec', '#6366f1', true],
    ['mcut-zh', '#60a5fa', true],
    ['jieba-rs', '#64748b', false],
    ['charabia', '#cbd5e1', false]
  ]

export default (pair_li) => {
  const [host, data] = pair_li[0],
    sub = xmlEsc(hostTitle(host) + ' · ' + hostSpec(host, LANG_EN)),
    eng_li = ENGINE_SPEC_LI.map(([id, color, is_hero]) => [
      id,
      color,
      is_hero,
      engineFind(data, id)
    ]),
    out_li = svgHead(
      H,
      'mcut detailed cold-start, allocations, and 7-case matrix',
      'Detailed Breakdown — Cold Start, Allocs &amp; 7-Scenario Matrix',
      sub
    )

  const tx = 24,
    ty = 72,
    tw = 912,
    th = 188
  out_li.push(
    '<rect x="' +
      tx +
      '" y="' +
      ty +
      '" width="' +
      tw +
      '" height="' +
      th +
      '" fill="' +
      SVG_CARD +
      '" stroke="' +
      SVG_GRID +
      '" rx="10"/>',
    '<text x="' +
      (tx + 18) +
      '" y="' +
      (ty + 24) +
      '" font-family="' +
      SANS_FONT +
      '" font-size="13.5" font-weight="700" fill="' +
      SVG_INK +
      '">Cold-Start Latency (ms, log10 scale) &amp; Steady-State Heap Allocs per zh_doc Call</text>'
  )

  const max_init = Math.max(
      100,
      ...eng_li.map(([, , , eng]) => eng?.init_ms ?? 0)
    ),
    log_max = Math.log10(max_init + 1),
    col_x = tx + 136,
    col_w = 430

  for (let i = 0; i < eng_li.length; ++i) {
    const [id, color, is_hero, eng] = eng_li[i],
      init_ms = eng?.init_ms ?? 0,
      alloc_info = caseAlloc(eng, 'zh_doc'),
      alloc_cnt = alloc_info?.call_alloc_count ?? 0,
      alloc_byte = alloc_info?.call_alloc_byte ?? 0,
      extra_y = i >= 4 ? 8 : 0,
      ry = ty + 42 + i * 22 + extra_y,
      ratio = Math.log10(Math.max(0, init_ms) + 1) / log_max,
      bw = Math.max(4, ratio * col_w),
      alloc_txt = !alloc_info
        ? '-'
        : alloc_cnt === 0
          ? '0 allocs / 0 B'
          : String(alloc_cnt) +
            (alloc_cnt === 1 ? ' alloc / ' : ' allocs / ') +
            String(alloc_byte) +
            ' B'

    if (i === 4) {
      out_li.push(
        '<line x1="' +
          (tx + 18) +
          '" y1="' +
          (ry - 5) +
          '" x2="' +
          (tx + tw - 18) +
          '" y2="' +
          (ry - 5) +
          '" stroke="' +
          SVG_GRID +
          '" stroke-dasharray="4 4"/>'
      )
    }

    out_li.push(
      '<text x="' +
        (tx + 18) +
        '" y="' +
        (ry + 12) +
        '" font-family="' +
        MONO_FONT +
        '" font-size="11.5" font-weight="' +
        (is_hero ? '700' : '600') +
        '" fill="' +
        (is_hero ? SVG_INK : SVG_MUTED) +
        '">' +
        id +
        '</text>',
      '<rect x="' +
        col_x +
        '" y="' +
        ry +
        '" width="' +
        col_w +
        '" height="14" fill="' +
        SVG_TRACK +
        '" rx="3.5"/>',
      '<rect x="' +
        col_x +
        '" y="' +
        ry +
        '" width="' +
        fmt1(bw) +
        '" height="14" fill="' +
        color +
        '"' +
        barStrokeAttr(id) +
        ' rx="3.5"/>',
      '<text x="' +
        fmt1(col_x + bw + 8) +
        '" y="' +
        (ry + 11) +
        '" font-family="' +
        MONO_FONT +
        '" font-size="11" font-weight="' +
        (is_hero ? '600' : '400') +
        '" fill="' +
        (is_hero ? SVG_INK : SVG_MUTED) +
        '">' +
        (eng ? fmt2(init_ms) + ' ms' : '-') +
        '</text>'
    )

    if (alloc_info && alloc_cnt === 0) {
      out_li.push(
        '<rect x="' +
          (col_x + col_w + 92) +
          '" y="' +
          (ry - 1) +
          '" width="114" height="17" rx="8.5" fill="' +
          SVG_OK_BG +
          '" stroke="' +
          SVG_OK_BORDER +
          '"/>',
        '<text x="' +
          (col_x + col_w + 149) +
          '" y="' +
          (ry + 11) +
          '" text-anchor="middle" font-family="' +
          MONO_FONT +
          '" font-size="10.5" font-weight="600" fill="' +
          SVG_OK_INK +
          '">0 allocs / 0 B</text>'
      )
    } else {
      out_li.push(
        '<text x="' +
          (col_x + col_w + 96) +
          '" y="' +
          (ry + 11) +
          '" font-family="' +
          MONO_FONT +
          '" font-size="11" fill="' +
          SVG_SUBTLE +
          '">' +
          alloc_txt +
          '</text>'
      )
    }
  }

  const bx = 24,
    by = 274,
    bw = 912,
    bh = 202
  out_li.push(
    '<rect x="' +
      bx +
      '" y="' +
      by +
      '" width="' +
      bw +
      '" height="' +
      bh +
      '" fill="' +
      SVG_CARD +
      '" stroke="' +
      SVG_GRID +
      '" rx="10"/>',
    '<text x="' +
      (bx + 18) +
      '" y="' +
      (by + 24) +
      '" font-family="' +
      SANS_FONT +
      '" font-size="13.5" font-weight="700" fill="' +
      SVG_INK +
      '">Full 7-Scenario Throughput Matrix (MB/s · blue highlight = fastest · "-" = unsupported)</text>'
  )

  const cell_x0 = bx + 136,
    cell_w = 107,
    hy = by + 48,
    col_max_li = CASE_ORDER_LI.map((case_id) =>
      Math.max(0, ...eng_li.map(([, , , eng]) => caseRate(eng, case_id) ?? 0))
    )
  for (let ci = 0; ci < CASE_ORDER_LI.length; ++ci) {
    out_li.push(
      '<text x="' +
        (cell_x0 + ci * cell_w + cell_w / 2) +
        '" y="' +
        hy +
        '" text-anchor="middle" font-family="' +
        MONO_FONT +
        '" font-size="11" font-weight="700" fill="' +
        SVG_MUTED +
        '">' +
        CASE_ORDER_LI[ci] +
        '</text>'
    )
  }

  for (let ei = 0; ei < eng_li.length; ++ei) {
    const [id, color, is_hero, eng] = eng_li[ei],
      extra_y = ei >= 4 ? 6 : 0,
      ry = by + 58 + ei * 22 + extra_y

    if (ei === 4) {
      out_li.push(
        '<line x1="' +
          (bx + 18) +
          '" y1="' +
          (ry - 4) +
          '" x2="' +
          (bx + bw - 18) +
          '" y2="' +
          (ry - 4) +
          '" stroke="' +
          SVG_GRID +
          '" stroke-dasharray="4 4"/>'
      )
    }

    out_li.push(
      '<rect x="' +
        (bx + 18) +
        '" y="' +
        (ry + 3) +
        '" width="8" height="12" fill="' +
        color +
        '"' +
        barStrokeAttr(id) +
        ' rx="2"/>',
      '<text x="' +
        (bx + 32) +
        '" y="' +
        (ry + 13) +
        '" font-family="' +
        MONO_FONT +
        '" font-size="11.5" font-weight="' +
        (is_hero ? '700' : '600') +
        '" fill="' +
        (is_hero ? SVG_INK : SVG_MUTED) +
        '">' +
        id +
        '</text>'
    )
    for (let ci = 0; ci < CASE_ORDER_LI.length; ++ci) {
      const rate = caseRate(eng, CASE_ORDER_LI[ci]),
        cx = cell_x0 + ci * cell_w,
        is_best =
          rate !== null && col_max_li[ci] > 0 && rate >= col_max_li[ci] - 0.005,
        fill = rate === null ? SVG_TRACK : is_best ? SVG_WIN_BG : SVG_BG,
        stroke = is_best ? SVG_WIN_BORDER : SVG_GRID,
        txt_fill =
          rate === null
            ? SVG_SUBTLE
            : is_best
              ? SVG_WIN_INK
              : is_hero
                ? SVG_INK
                : SVG_MUTED
      out_li.push(
        '<rect x="' +
          (cx + 3) +
          '" y="' +
          ry +
          '" width="' +
          (cell_w - 6) +
          '" height="18" fill="' +
          fill +
          '" stroke="' +
          stroke +
          '" rx="4"/>',
        '<text x="' +
          (cx + cell_w / 2) +
          '" y="' +
          (ry + 13) +
          '" text-anchor="middle" font-family="' +
          MONO_FONT +
          '" font-size="11" font-weight="' +
          (is_best ? '700' : is_hero ? '600' : '400') +
          '" fill="' +
          txt_fill +
          '">' +
          (rate === null ? '-' : fmt2(rate)) +
          '</text>'
      )
    }
  }

  out_li.push('</svg>')
  return out_li.join('\n')
}
