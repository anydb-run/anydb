import {
  MONO_FONT,
  SANS_FONT,
  SVG_W,
  fmt1,
  fmtByte,
  fmtPct,
  geomean,
  xmlEsc
} from './svgBase.js'

const CARD_X = 24,
  CARD_Y = 74,
  CARD_W = 832,
  CARD_R = CARD_X + CARD_W,
  HEAD_H = 30,
  ROW_H = 60,
  BAR_MAX_W = 90,
  COL_SPEC_LI = [
    ['RAW WIRE SIZE', 'raw', 194],
    ['AFTER ZLIB', 'zlib', 412],
    ['AFTER ZSTD', 'zstd', 630]
  ],
  svgSize = (size_li) => {
    const raw_gm = geomean(size_li.map((r) => r.raw[1] / r.raw[0])),
      zlib_gm = geomean(size_li.map((r) => r.zlib[1] / r.zlib[0])),
      zstd_gm = geomean(size_li.map((r) => r.zstd[1] / r.zstd[0])),
      card_h = HEAD_H + size_li.length * ROW_H + 10,
      svg_h = CARD_Y + card_h + 34,
      legend_y = CARD_Y + card_h + 20,
      part_li = [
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
        '<linearGradient id="szWin" x1="0" y1="0" x2="1" y2="0">',
        '<stop offset="0%" stop-color="#14b8a6"/>',
        '<stop offset="100%" stop-color="#0f766e"/>',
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
          '" font-size="15.5" font-weight="700" fill="#0f172a">icode vs bitcode 0.6.9 · Wire &amp; Compressed Size</text>',
        '<text x="36" y="51" font-family="' +
          SANS_FONT +
          '" font-size="10.5" fill="#64748b">Deterministic Little-Endian Wire Stream (Identical on arm64 &amp; x86_64) · Shorter Bar = Smaller</text>',
        '<rect x="582" y="18" width="274" height="36" rx="8" fill="#f0fdfa" stroke="#99f6e4"/>',
        '<text x="594" y="31" font-family="' +
          SANS_FONT +
          '" font-size="8.5" font-weight="700" letter-spacing="0.05em" fill="#0f766e">4-DATASET GEOMEAN SAVINGS</text>',
        '<text x="594" y="46" font-family="' +
          MONO_FONT +
          '" font-size="10" font-weight="700" fill="#115e59">' +
          fmtPct(raw_gm) +
          ' Wire · ' +
          fmtPct(zlib_gm) +
          ' zlib · ' +
          fmtPct(zstd_gm) +
          ' zstd</text>',
        '<rect x="' +
          CARD_X +
          '" y="' +
          CARD_Y +
          '" width="' +
          CARD_W +
          '" height="' +
          card_h +
          '" rx="10" fill="#ffffff" stroke="#cbd5e1"/>',
        '<text x="40" y="' +
          (CARD_Y + 20) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="8.5" font-weight="700" letter-spacing="0.06em" fill="#64748b">DATASET</text>',
        '<line x1="' +
          CARD_X +
          '" y1="' +
          (CARD_Y + HEAD_H) +
          '" x2="' +
          CARD_R +
          '" y2="' +
          (CARD_Y + HEAD_H) +
          '" stroke="#f1f5f9"/>'
      ]

    for (const [title, , col_x] of COL_SPEC_LI) {
      part_li.push(
        '<text x="' +
          col_x +
          '" y="' +
          (CARD_Y + 20) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="8.5" font-weight="700" letter-spacing="0.05em" fill="#64748b">' +
          title +
          '</text>'
      )
    }

    size_li.forEach((row, idx) => {
      const ry = CARD_Y + HEAD_H + idx * ROW_H
      if (idx > 0) {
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
          (ry + 25) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="11" font-weight="700" fill="#0f172a">' +
          xmlEsc(row.id) +
          '</text>',
        '<text x="40" y="' +
          (ry + 40) +
          '" font-family="' +
          SANS_FONT +
          '" font-size="8.8" fill="#64748b">' +
          xmlEsc(row.note) +
          '</text>'
      )

      for (const [, key, col_x] of COL_SPEC_LI) {
        const [bit_sz, ico_sz] = row[key],
          ratio = ico_sz / bit_sz,
          ico_w = Math.max(4, ratio * BAR_MAX_W),
          pct_str = fmtPct(ratio)
        part_li.push(
          '<rect x="' +
            col_x +
            '" y="' +
            (ry + 13) +
            '" width="' +
            BAR_MAX_W +
            '" height="11" rx="2.5" fill="#cbd5e1"/>',
          '<text x="' +
            (col_x + BAR_MAX_W + 8) +
            '" y="' +
            (ry + 22) +
            '" font-family="' +
            MONO_FONT +
            '" font-size="8.5" fill="#64748b">' +
            fmtByte(bit_sz) +
            '</text>',
          '<rect x="' +
            col_x +
            '" y="' +
            (ry + 30) +
            '" width="' +
            BAR_MAX_W +
            '" height="13" rx="2.5" fill="#f1f5f9"/>',
          '<rect x="' +
            col_x +
            '" y="' +
            (ry + 30) +
            '" width="' +
            fmt1(ico_w) +
            '" height="13" rx="2.5" fill="url(#szWin)"/>',
          '<text x="' +
            (col_x + BAR_MAX_W + 8) +
            '" y="' +
            (ry + 40) +
            '" font-family="' +
            MONO_FONT +
            '" font-size="9" font-weight="700" fill="#0f172a">' +
            fmtByte(ico_sz) +
            '</text>',
          '<rect x="' +
            (col_x + BAR_MAX_W + 60) +
            '" y="' +
            (ry + 28) +
            '" width="48" height="16" rx="4" fill="#ccfbf1"/>',
          '<text x="' +
            (col_x + BAR_MAX_W + 84) +
            '" y="' +
            (ry + 39) +
            '" text-anchor="middle" font-family="' +
            MONO_FONT +
            '" font-size="8.5" font-weight="700" fill="#0f766e">' +
            pct_str +
            '</text>'
        )
      }
    })

    part_li.push(
      '<rect x="24" y="' +
        (legend_y - 7) +
        '" width="12" height="8" rx="2" fill="url(#szWin)"/>',
      '<text x="41" y="' +
        legend_y +
        '" font-family="' +
        SANS_FONT +
        '" font-size="9" fill="#334155">icode</text>',
      '<rect x="92" y="' +
        (legend_y - 7) +
        '" width="12" height="8" rx="2" fill="#cbd5e1"/>',
      '<text x="109" y="' +
        legend_y +
        '" font-family="' +
        SANS_FONT +
        '" font-size="9" fill="#334155">bitcode 0.6.9 (100% reference)</text>',
      '<text x="856" y="' +
        legend_y +
        '" text-anchor="end" font-family="' +
        MONO_FONT +
        '" font-size="8.5" fill="#94a3b8">FNV-64 identical across arm64 &amp; x86_64</text>',
      '</svg>'
    )

    return part_li.join('')
  }

export default svgSize
