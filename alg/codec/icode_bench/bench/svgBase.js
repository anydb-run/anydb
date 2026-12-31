export const SVG_W = 880,
  SANS_FONT =
    "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif",
  MONO_FONT =
    "ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, 'Liberation Mono', monospace",
  xmlEsc = (s) =>
    String(s)
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll('"', '&quot;'),
  fmt1 = (n) => n.toFixed(1),
  fmt2 = (n) => n.toFixed(2),
  fmtX = (n) => fmt2(n) + 'x',
  fmtPct = (ratio) => {
    const pct = (ratio - 1) * 100
    return (pct >= 0 ? '+' : '') + fmt1(pct) + '%'
  },
  fmtTime = (us) => (us >= 1000 ? fmt2(us / 1000) + ' ms' : fmt1(us) + ' µs'),
  fmtByte = (n) => {
    if (n >= 1048576) return fmt2(n / 1048576) + ' MiB'
    if (n >= 1024) return fmt1(n / 1024) + ' KiB'
    return String(n) + ' B'
  },
  geomean = (val_li) =>
    Math.exp(val_li.reduce((acc, v) => acc + Math.log(v), 0) / val_li.length)
