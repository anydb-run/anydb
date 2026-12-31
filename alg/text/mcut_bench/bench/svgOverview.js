import {
  LANG_EN,
  MAIN_CASE_LI,
  MONO_FONT,
  SANS_FONT,
  SVG_CARD,
  SVG_GRID,
  SVG_INK,
  SVG_MUTED,
  SVG_OK_BG,
  SVG_OK_BORDER,
  SVG_OK_INK,
  SVG_SUBTLE,
  SVG_TRACK,
  barStrokeAttr,
  caseRate,
  engineFind,
  fmt1,
  fmt2,
  hostSpec,
  hostTitle,
  svgHead,
  xmlEsc
} from './hostConf.js'

const H = 528,
  // Hero blue ramp for mcut variants; neutral slate for baselines.
  MEM_SPEC_LI = [
    ['mcut-sm', '#0ea5e9', 'mcut-sm (sm)', true],
    ['mcut-zh', '#60a5fa', 'mcut-zh (zh)', true],
    ['mcut-stream', '#1d4ed8', 'mcut-stream (lg)', true],
    ['jieba-rs', '#64748b', 'jieba-rs', false],
    ['charabia', '#cbd5e1', 'charabia', false]
  ],
  THRU_SPEC_LI = [
    ['mcut-stream', '#1d4ed8', 'mcut-stream (lg)', true],
    ['mcut-sm', '#0ea5e9', 'mcut-sm (sm)', true],
    ['jieba-rs', '#64748b', 'jieba-rs', false],
    ['charabia', '#cbd5e1', 'charabia', false]
  ],
  heapLabel = (live_kb) => {
    if (live_kb < 0.05) return '0 KB heap'
    if (live_kb < 1024) return fmt1(live_kb) + ' KB heap'
    return fmt1(live_kb / 1024) + ' MB heap'
  },
  memCardSvg = (data, lx, ly, lw, lh) => {
    const out_li = [
        '<rect x="' +
          lx +
          '" y="' +
          ly +
          '" width="' +
          lw +
          '" height="' +
          lh +
          '" fill="' +
          SVG_CARD +
          '" stroke="' +
          SVG_GRID +
          '" rx="10"/>',
        '<text x="' +
          (lx + 18) +
          '" y="' +
          (ly + 26) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="14" font-weight="700" fill="' +
          SVG_INK +
          '">Resident Memory (Max RSS)</text>',
        '<text x="' +
          (lx + 18) +
          '" y="' +
          (ly + 44) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="11.5" fill="' +
          SVG_SUBTLE +
          '">Lower is better · badge shows Init Live Heap</text>'
      ],
      rss_li = MEM_SPEC_LI.map(([id]) => {
        const eng = engineFind(data, id)
        return eng ? eng.rss_kb / 1024 : 0
      }),
      max_rss = Math.max(48, ...rss_li) * 1.25,
      bar_x0 = lx + 138,
      bar_w_max = 172

    for (let i = 0; i < MEM_SPEC_LI.length; ++i) {
      const [id, color, label, is_hero] = MEM_SPEC_LI[i],
        eng = engineFind(data, id),
        rss_mb = eng ? eng.rss_kb / 1024 : 0,
        live_kb = eng ? eng.live_kb : 0,
        extra_y = i >= 3 ? 20 : 0,
        row_y = ly + 72 + i * 64 + extra_y,
        bw = Math.max(4, (rss_mb / max_rss) * bar_w_max),
        heap_txt = eng ? heapLabel(live_kb) : '-'

      if (i === 3) {
        out_li.push(
          '<line x1="' +
            (lx + 18) +
            '" y1="' +
            (row_y - 14) +
            '" x2="' +
            (lx + lw - 18) +
            '" y2="' +
            (row_y - 14) +
            '" stroke="' +
            SVG_GRID +
            '" stroke-dasharray="4 4"/>'
        )
      }

      out_li.push(
        '<text x="' +
          (lx + 18) +
          '" y="' +
          (row_y + 13) +
          '" font-family="' +
          MONO_FONT +
          '" font-size="11.5" font-weight="' +
          (is_hero ? '700' : '600') +
          '" fill="' +
          (is_hero ? SVG_INK : SVG_MUTED) +
          '">' +
          xmlEsc(label) +
          '</text>',
        '<rect x="' +
          bar_x0 +
          '" y="' +
          row_y +
          '" width="' +
          bar_w_max +
          '" height="18" fill="' +
          SVG_TRACK +
          '" rx="4"/>',
        '<rect x="' +
          bar_x0 +
          '" y="' +
          row_y +
          '" width="' +
          fmt1(bw) +
          '" height="18" fill="' +
          color +
          '"' +
          barStrokeAttr(id) +
          ' rx="4"/>',
        '<text x="' +
          fmt1(bar_x0 + bw + 8) +
          '" y="' +
          (row_y + 13) +
          '" font-family="' +
          MONO_FONT +
          '" font-size="11" font-weight="' +
          (is_hero ? '700' : '600') +
          '" fill="' +
          (is_hero ? SVG_INK : SVG_MUTED) +
          '">' +
          (eng ? fmt1(rss_mb) + ' MB' : '-') +
          '</text>'
      )

      if (eng && live_kb < 0.05) {
        out_li.push(
          '<rect x="' +
            bar_x0 +
            '" y="' +
            (row_y + 23) +
            '" width="76" height="17" rx="8.5" fill="' +
            SVG_OK_BG +
            '" stroke="' +
            SVG_OK_BORDER +
            '"/>',
          '<text x="' +
            (bar_x0 + 38) +
            '" y="' +
            (row_y + 35) +
            '" text-anchor="middle" font-family="' +
            MONO_FONT +
            '" font-size="10" font-weight="600" fill="' +
            SVG_OK_INK +
            '">0 KB heap</text>'
        )
      } else {
        out_li.push(
          '<text x="' +
            bar_x0 +
            '" y="' +
            (row_y + 35) +
            '" font-family="' +
            MONO_FONT +
            '" font-size="10.5" fill="' +
            SVG_SUBTLE +
            '">' +
            heap_txt +
            '</text>'
        )
      }
    }
    return out_li
  },
  thruCardSvg = (data, rx, ry, rw, rh) => {
    const thru_eng_li = THRU_SPEC_LI.map(([eng_id, color, label, is_hero]) => [
        eng_id,
        color,
        label,
        is_hero,
        engineFind(data, eng_id)
      ]),
      out_li = [
        '<rect x="' +
          rx +
          '" y="' +
          ry +
          '" width="' +
          rw +
          '" height="' +
          rh +
          '" fill="' +
          SVG_CARD +
          '" stroke="' +
          SVG_GRID +
          '" rx="10"/>',
        '<text x="' +
          (rx + 18) +
          '" y="' +
          (ry + 26) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="14" font-weight="700" fill="' +
          SVG_INK +
          '">Multilingual &amp; Search Throughput (MB/s)</text>'
      ]

    let leg_x = rx + 18
    for (const [id, color, label, is_hero] of thru_eng_li) {
      out_li.push(
        '<rect x="' +
          leg_x +
          '" y="' +
          (ry + 38) +
          '" width="10" height="10" fill="' +
          color +
          '"' +
          barStrokeAttr(id) +
          ' rx="2.5"/>',
        '<text x="' +
          (leg_x + 15) +
          '" y="' +
          (ry + 47) +
          '" font-family="' +
          MONO_FONT +
          '" font-size="10.5" font-weight="' +
          (is_hero ? '600' : '400') +
          '" fill="' +
          (is_hero ? SVG_INK : SVG_MUTED) +
          '">' +
          xmlEsc(label) +
          '</text>'
      )
      leg_x += label.length * 6.4 + 26
    }

    const plot_x = rx + 88,
      plot_w = rw - 148,
      rate_li = []
    for (const case_id of MAIN_CASE_LI) {
      for (const [, , , , eng] of thru_eng_li) {
        const rate = caseRate(eng, case_id)
        if (rate !== null) rate_li.push(rate)
      }
    }
    const raw_max = Math.max(100, ...rate_li),
      tick_step = Math.ceil(raw_max / 4 / 25) * 25,
      cap_mb_s = tick_step * 4,
      row_step = 53,
      plot_y0 = ry + 68,
      axis_y = plot_y0 + MAIN_CASE_LI.length * row_step

    for (let ti = 0; ti <= 4; ++ti) {
      const tick = ti * tick_step,
        gx = plot_x + (tick / cap_mb_s) * plot_w
      out_li.push(
        '<line x1="' +
          fmt1(gx) +
          '" y1="' +
          (plot_y0 - 4) +
          '" x2="' +
          fmt1(gx) +
          '" y2="' +
          (axis_y - 6) +
          '" stroke="' +
          SVG_GRID +
          '" stroke-width="1"' +
          (ti > 0 ? ' stroke-dasharray="3 3"' : '') +
          '/>',
        '<text x="' +
          fmt1(gx) +
          '" y="' +
          (axis_y + 10) +
          '" text-anchor="middle" font-family="' +
          MONO_FONT +
          '" font-size="10" fill="' +
          SVG_SUBTLE +
          '">' +
          (ti === 4 ? String(tick) + ' MB/s' : String(tick)) +
          '</text>'
      )
    }

    for (let ci = 0; ci < MAIN_CASE_LI.length; ++ci) {
      const case_id = MAIN_CASE_LI[ci],
        cy = plot_y0 + ci * row_step
      out_li.push(
        '<text x="' +
          (rx + 18) +
          '" y="' +
          (cy + 25) +
          '" font-family="' +
          MONO_FONT +
          '" font-size="11.5" font-weight="700" fill="' +
          SVG_INK +
          '">' +
          case_id +
          '</text>'
      )
      for (let ei = 0; ei < thru_eng_li.length; ++ei) {
        const [eng_id, color, , is_hero, eng] = thru_eng_li[ei],
          rate = caseRate(eng, case_id),
          by = cy + ei * 11
        if (rate === null) continue
        const bw = Math.max(3, (rate / cap_mb_s) * plot_w),
          val_lbl = fmt2(rate)
        out_li.push(
          '<rect x="' +
            plot_x +
            '" y="' +
            fmt1(by) +
            '" width="' +
            fmt1(bw) +
            '" height="9" fill="' +
            color +
            '"' +
            barStrokeAttr(eng_id) +
            ' rx="2.5"/>',
          '<text x="' +
            fmt1(plot_x + bw + 6) +
            '" y="' +
            fmt1(by + 8) +
            '" font-family="' +
            MONO_FONT +
            '" font-size="9.5" font-weight="' +
            (is_hero ? '600' : '400') +
            '" fill="' +
            (is_hero ? SVG_INK : SVG_SUBTLE) +
            '">' +
            val_lbl +
            '</text>'
        )
      }
    }

    out_li.push(
      '<text x="' +
        (rx + 18) +
        '" y="' +
        (ry + rh - 14) +
        '" font-family="' +
        MONO_FONT +
        '" font-size="10" fill="' +
        SVG_SUBTLE +
        '">Linear scale (MB/s); omitted bars indicate unsupported language or mode.</text>'
    )
    return out_li
  }

export default (pair_li) => {
  const [host, data] = pair_li[0],
    sub = xmlEsc(hostTitle(host) + ' · ' + hostSpec(host, LANG_EN)),
    out_li = [
      ...svgHead(
        H,
        'mcut vs Rust tokenizers overview',
        'mcut vs Rust Tokenizers — Memory &amp; Throughput',
        sub + ' · isolated child processes'
      ),
      ...memCardSvg(data, 24, 72, 388, 432),
      ...thruCardSvg(data, 428, 72, 508, 432),
      '</svg>'
    ]
  return out_li.join('\n')
}
