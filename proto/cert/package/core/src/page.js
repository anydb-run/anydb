const DATE_RE =
    /^(\d{4})-(\d{2})-(\d{2})[ T]([01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?$/,
  TXT_MAX_LEN = 255

export const expires = (value, offset = '+00:00') => {
    if (typeof value !== 'string' || !value) return null
    const match = DATE_RE.exec(value)
    if (!match) return null
    const [, year, month, day] = match
    if (
      +month < 1 ||
      +month > 12 ||
      +day < 1 ||
      +day > new Date(Date.UTC(+year, +month, 0)).getUTCDate()
    )
      return null
    const iso = value.replace(' ', 'T'),
      time = Date.parse(/(?:Z|[+-]\d\d:\d\d)$/i.test(iso) ? iso : iso + offset)
    return Number.isFinite(time) ? time : null
  },
  txtFormat = (raw) => {
    const trimmed = String(raw).trim(),
      quoted = /^"[^"]*"(?:\s+"[^"]*")*$/.test(trimmed)
    if (quoted) {
      const seg_li = trimmed.match(/"[^"]*"/g) ?? []
      if (
        seg_li.length > 0 &&
        seg_li.every((seg) => seg.length - 2 <= TXT_MAX_LEN)
      )
        return trimmed
      if (seg_li.length === 1) {
        const body = trimmed.slice(1, -1),
          chunk_li = []
        for (let i = 0; i < body.length; i += TXT_MAX_LEN)
          chunk_li.push('"' + body.slice(i, i + TXT_MAX_LEN) + '"')
        return (chunk_li.length ? chunk_li : ['""']).join(' ')
      }
    }
    const chunk_li = []
    for (let i = 0; i < trimmed.length; i += TXT_MAX_LEN)
      chunk_li.push('"' + trimmed.slice(i, i + TXT_MAX_LEN) + '"')
    return (chunk_li.length ? chunk_li : ['""']).join(' ')
  }

export default async function* pages(read, size, reverse = false) {
  if (!Number.isSafeInteger(size) || size < 1) throw Error('Invalid page size')
  let [rows, total] = await read(1, size)
  if (
    !Number.isSafeInteger(total) ||
    total < 0 ||
    !Array.isArray(rows) ||
    rows.length !== Math.min(total, size)
  )
    throw Error('Incomplete certificate list')
  if (!total) return
  const last = Math.ceil(total / size)
  if (!reverse || last === 1) yield rows
  if (last === 1) return
  const step = reverse ? -1 : 1
  for (let page = reverse ? last : 2; page >= 1 && page <= last; page += step) {
    const start = (page - 1) * size,
      expected = Math.min(size, total - start)
    let count
    ;[rows, count] = await read(page, size)
    if (
      !Array.isArray(rows) ||
      rows.length !== expected ||
      !Number.isSafeInteger(count) ||
      count > total ||
      count < (reverse ? start + expected : total)
    )
      throw Error('Certificate inventory changed during pagination')
    yield rows
  }
}
