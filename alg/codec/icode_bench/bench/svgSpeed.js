import {
  MONO_FONT,
  SANS_FONT,
  SVG_W,
  fmt1,
  fmt2,
  fmtTime,
  fmtX,
  geomean,
  xmlEsc
} from './svgBase.js'

const CARD_X = 24,
  CARD_W = 832,
  CARD_R = CARD_X + CARD_W,
  HEADER_Y = 74,
  CARD_GAP = 16,
  CARD_HEAD_H = 58,
  ROW_H = 46,
  BAR_MAX_W = 82,
  COL_SPEC_LI = [
    ['SERIALIZE', 'ser', 180, false],
    ['DESERIALIZE', 'de', 346, false],
    ['BORROW', 'bor', 512, false],
    ['ZSTD TIME', 'zt', 678, true]
  ],
  ceilStep = (v) => Math.max(1.6, Math.ceil(v * 5) / 5),
  metricSpeedup = (row, key) => {
    const pair = row[key]
    return pair ? pair[0] / pair[1] : null
  },
  hostPanel = (host, idx, codec_max, zstd_max) => {
    const row_li = host.row_li,
      card_y =
        HEADER_Y + idx * (CARD_HEAD_H + row_li.length * ROW_H + 16 + CARD_GAP),
      card_h = CARD_HEAD_H + row_li.length * ROW_H + 16,
      ser_gm = geomean(row_li.map((r) => r.ser[0] / r.ser[1])),
      de_gm = geomean(row_li.map((r) => r.de[0] / r.de[1])),
      zt_gm = geomean(row_li.map((r) => r.zt[0] / r.zt[1])),
      part_li = [
        '<rect x="' +
          CARD_X +
          '" y="' +
          card_y +
          '" width="' +
          CARD_W +
          '" height="' +
          card_h +
          '" rx="10" fill="#ffffff" stroke="#cbd5e1"/>',
        '<rect x="' +
          (CARD_X + 1) +
          '" y="' +
          (card_y + 1) +
          '" width="' +
          (CARD_W - 2) +
          '" height="32" rx="9" fill="#f8fafc"/>',
        '<line x1="' +
          CARD_X +
          '" y1="' +
          (card_y + 33) +
          '" x2="' +
          CARD_R +
          '" y2="' +
          (card_y + 33) +
          '" stroke="#e2e8f0"/>',
        '<text x="40" y="' +
          (card_y + 21) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="11.5" font-weight="700" fill="#0f172a">' +
          xmlEsc(host.name) +
          '</text>',
        '<text x="' +
          (48 + host.name.length * 7.2) +
          '" y="' +
          (card_y + 21) +
          '" font-family="' +
          MONO_FONT +
          '" font-size="9.5" fill="#64748b">' +
          xmlEsc(host.arch) +
          '</text>',
        '<text x="' +
          (CARD_R - 14) +
          '" y="' +
          (card_y + 21) +
          '" text-anchor="end" font-family="' +
          MONO_FONT +
          '" font-size="9.5" font-weight="600" fill="#0f766e">Geomean: ' +
          fmt2(ser_gm) +
          'x ser · ' +
          fmt2(de_gm) +
          'x de · ' +
          fmt2(zt_gm) +
          'x zstd</text>',
        '<text x="40" y="' +
          (card_y + 50) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="8.5" font-weight="700" letter-spacing="0.06em" fill="#64748b">DATASET</text>',
        '<line x1="' +
          CARD_X +
          '" y1="' +
          (card_y + CARD_HEAD_H) +
          '" x2="' +
          CARD_R +
          '" y2="' +
          (card_y + CARD_HEAD_H) +
          '" stroke="#f1f5f9"/>'
      ],
      plot_top = card_y + CARD_HEAD_H + 2,
      plot_bot = card_y + card_h - 14

    for (const [title, , col_x, is_zstd] of COL_SPEC_LI) {
      const scale_max = is_zstd ? zstd_max : codec_max,
        base_x = col_x + (1 / scale_max) * BAR_MAX_W
      part_li.push(
        '<text x="' +
          col_x +
          '" y="' +
          (card_y + 50) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="8.5" font-weight="700" letter-spacing="0.05em" fill="#64748b">' +
          title +
          '</text>',
        '<line x1="' +
          fmt1(base_x) +
          '" y1="' +
          plot_top +
          '" x2="' +
          fmt1(base_x) +
          '" y2="' +
          plot_bot +
          '" stroke="#94a3b8" stroke-width="1" stroke-dasharray="2.5,2.5"/>',
        '<text x="' +
          fmt1(base_x) +
          '" y="' +
          (plot_bot + 10) +
          '" text-anchor="middle" font-family="' +
          MONO_FONT +
          '" font-size="7.5" fill="#94a3b8">1.0x</text>'
      )
    }

    row_li.forEach((row, r_idx) => {
      const ry = card_y + CARD_HEAD_H + r_idx * ROW_H
      if (r_idx > 0) {
        part_li.push(
          '<line x1="40" y1="' +
            ry +
            '" x2="' +
            (CARD_R - 14) +
            '" y2="' +
            ry +
            '" stroke="#f1f5f9"/>'
        )
      }
      part_li.push(
        '<text x="40" y="' +
          (ry + 20) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="10.5" font-weight="700" fill="#0f172a">' +
          xmlEsc(row.id) +
          '</text>',
        '<text x="40" y="' +
          (ry + 34) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="8.5" fill="#64748b">' +
          xmlEsc(row.note) +
          '</text>'
      )

      for (const [, key, col_x, is_zstd] of COL_SPEC_LI) {
        const pair = row[key]
        if (!pair) {
          part_li.push(
            '<text x="' +
              (col_x + BAR_MAX_W / 2) +
              '" y="' +
              (ry + 25) +
              '" text-anchor="middle" font-family="' +
              MONO_FONT +
              '" font-size="10" paint-order="stroke" stroke="#ffffff" stroke-width="4" fill="#cbd5e1">—</text>'
          )
          continue
        }
        const [bit_us, ico_us] = pair,
          sp = bit_us / ico_us,
          scale_max = is_zstd ? zstd_max : codec_max,
          w = Math.max(4, Math.min(BAR_MAX_W, (sp / scale_max) * BAR_MAX_W)),
          fast = sp >= 1,
          fill = fast ? 'url(#spWin)' : 'url(#spLag)',
          txt_color = fast ? '#0f766e' : '#b45309'
        part_li.push(
          '<rect x="' +
            col_x +
            '" y="' +
            (ry + 9) +
            '" width="' +
            BAR_MAX_W +
            '" height="12" rx="3" fill="#f1f5f9"/>',
          '<rect x="' +
            col_x +
            '" y="' +
            (ry + 9) +
            '" width="' +
            fmt1(w) +
            '" height="12" rx="3" fill="' +
            fill +
            '"/>',
          '<text x="' +
            fmt1(col_x + w + 6) +
            '" y="' +
            (ry + 18) +
            '" font-family="' +
            MONO_FONT +
            '" font-size="9.5" font-weight="700" paint-order="stroke" stroke="#ffffff" stroke-width="3" stroke-linejoin="round" fill="' +
            txt_color +
            '">' +
            fmtX(sp) +
            '</text>',
          '<text x="' +
            col_x +
            '" y="' +
            (ry + 35) +
            '" font-family="' +
            MONO_FONT +
            '" font-size="8.2" fill="#64748b">' +
            fmtTime(ico_us) +
            ' vs ' +
            fmtTime(bit_us) +
            '</text>'
        )
      }
    })

    return [part_li.join(''), card_y + card_h]
  },
  svgSpeed = (host_li) => {
    const codec_val_li = host_li.flatMap((h) =>
        h.row_li.flatMap((r) =>
          ['ser', 'de', 'bor']
            .map((k) => metricSpeedup(r, k))
            .filter((v) => v !== null)
        )
      ),
      zt_val_li = host_li.flatMap((h) =>
        h.row_li.map((r) => metricSpeedup(r, 'zt'))
      ),
      codec_max = ceilStep(Math.max(...codec_val_li)),
      zstd_max = ceilStep(Math.max(...zt_val_li)),
      all_ser_gm = geomean(
        host_li.flatMap((h) => h.row_li.map((r) => r.ser[0] / r.ser[1]))
      ),
      all_de_gm = geomean(
        host_li.flatMap((h) => h.row_li.map((r) => r.de[0] / r.de[1]))
      ),
      all_zt_gm = geomean(
        host_li.flatMap((h) => h.row_li.map((r) => r.zt[0] / r.zt[1]))
      ),
      panel_li = host_li.map((h, i) => hostPanel(h, i, codec_max, zstd_max)),
      last_y = panel_li[panel_li.length - 1][1],
      svg_h = last_y + 34,
      legend_y = last_y + 20,
      head = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="' +
          SVG_W +
          '" height="' +
          svg_h +
          '" viewBox="0 0 ' +
          SVG_W +
          ' ' +
          svg_h +
          '">',
        '<defs>',
        '<linearGradient id="spWin" x1="0" y1="0" x2="1" y2="0">',
        '<stop offset="0%" stop-color="#14b8a6"/>',
        '<stop offset="100%" stop-color="#0f766e"/>',
        '</linearGradient>',
        '<linearGradient id="spLag" x1="0" y1="0" x2="1" y2="0">',
        '<stop offset="0%" stop-color="#fbbf24"/>',
        '<stop offset="100%" stop-color="#d97706"/>',
        '</linearGradient>',
        '</defs>',
        '<rect x="0.5" y="0.5" width="' +
          (SVG_W - 1) +
          '" height="' +
          (svg_h - 1) +
          '" rx="14" fill="#ffffff" stroke="#cbd5e1"/>',
        '<rect x="24" y="18" width="4" height="36" rx="2" fill="#0d9488"/>',
        '<text x="36" y="33" font-family="' +
          SANS_FONT +
          '" font-size="15.5" font-weight="700" fill="#0f172a">icode vs bitcode 0.6.9 · Speed Comparison</text>',
        '<text x="36" y="51" font-family="' +
          SANS_FONT +
          '" font-size="10.5" fill="#64748b">Relative Speedup (bitcode / icode) &amp; Latency · Higher Bar = Faster · Dashed Line = 1.0x Baseline</text>',
        '<rect x="602" y="18" width="254" height="36" rx="8" fill="#f0fdfa" stroke="#99f6e4"/>',
        '<text x="614" y="31" font-family="' +
          SANS_FONT +
          '" font-size="8.5" font-weight="700" letter-spacing="0.05em" fill="#0f766e">2-ARCH GEOMEAN SPEEDUP</text>',
        '<text x="614" y="46" font-family="' +
          MONO_FONT +
          '" font-size="10" font-weight="700" fill="#115e59">' +
          fmt2(all_ser_gm) +
          'x ser · ' +
          fmt2(all_de_gm) +
          'x de · ' +
          fmt2(all_zt_gm) +
          'x zstd</text>'
      ],
      foot = [
        '<rect x="24" y="' +
          (legend_y - 7) +
          '" width="12" height="8" rx="2" fill="url(#spWin)"/>',
        '<text x="41" y="' +
          legend_y +
          '" font-family="' +
          SANS_FONT +
          '" font-size="9" fill="#334155">icode faster (&gt;= 1.0x)</text>',
        '<rect x="166" y="' +
          (legend_y - 7) +
          '" width="12" height="8" rx="2" fill="url(#spLag)"/>',
        '<text x="183" y="' +
          legend_y +
          '" font-family="' +
          SANS_FONT +
          '" font-size="9" fill="#334155">bitcode faster (&lt; 1.0x)</text>',
        '<line x1="308" y1="' +
          (legend_y - 3) +
          '" x2="324" y2="' +
          (legend_y - 3) +
          '" stroke="#94a3b8" stroke-width="1.2" stroke-dasharray="2.5,2.5"/>',
        '<text x="330" y="' +
          legend_y +
          '" font-family="' +
          SANS_FONT +
          '" font-size="9" fill="#64748b">1.0x bitcode baseline</text>',
        '<text x="856" y="' +
          legend_y +
          '" text-anchor="end" font-family="' +
          MONO_FONT +
          '" font-size="8.5" fill="#94a3b8">rust_serialization_benchmark · profile.bench</text>',
        '</svg>'
      ]

    return head.join('') + panel_li.map((p) => p[0]).join('') + foot.join('')
  }

export default svgSpeed
