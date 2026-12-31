import { MIN_PER_DAY, nowMin, renewAt } from '@anydb/cert-core/time'

const PATH = 'custom_hostnames',
  SSL = { type: 'dv', method: 'http' },
  normalized = (id) => id?.replaceAll('-', '').toLowerCase(),
  hostnameRead = async (zone, domain) => {
    const rows = await zone(PATH + '?hostname=' + encodeURIComponent(domain)),
      row = rows.find((item) => item.hostname === domain)
    if (row?.custom_origin_server) throw Error('Preserving custom origin')
    if (!row && (await zone(PATH + '?per_page=100')).length >= 100)
      throw Error('Check free custom hostname quota')
    return row
  },
  hostnameCreate = (zone, hostname) =>
    zone(PATH, 'POST', { hostname, ssl: SSL }),
  hostnameReady = (row) =>
    row.status === 'active' && row.ssl?.status === 'active',
  validity = (row, min) => {
    const { ssl } = row
    let expiry = Infinity,
      due = Infinity
    const leaves = (ssl.certificates ?? []).filter((cert) =>
      Number.isFinite(Date.parse(cert.expires_on))
    )
    for (const cert of leaves.length ? leaves : [ssl]) {
      const end = nowMin(Date.parse(cert.expires_on))
      if (!Number.isFinite(end)) continue
      const from = nowMin(
          Date.parse(cert.not_before ?? cert.issued_on ?? cert.uploaded_on)
        ),
        start =
          Number.isFinite(from) && from < end
            ? from
            : end -
              (cert.validity_days || ssl.validity_days || 90) * MIN_PER_DAY
      expiry = Math.min(expiry, end)
      due = Math.min(due, renewAt(start, end))
    }
    if (expiry === Infinity) expiry = null
    if (!hostnameReady(row)) return [expiry, min + 5]
    if (expiry === null) return [null, min + MIN_PER_DAY]
    if (due <= min) due = min + (expiry - min <= MIN_PER_DAY ? 60 : MIN_PER_DAY)
    return [expiry, due]
  }

export const open = (zone) => async (domain, min, previous, last) => {
  let row = await hostnameRead(zone, domain),
    validation =
      row && normalized(row.id) === normalized(previous) ? last : null,
    changed = 0
  if (!row) {
    row = await hostnameCreate(zone, domain)
    changed = 1
  } else if (
    row.status === 'active' &&
    row.ssl.method === 'http' &&
    ['pending_validation', 'validation_timed_out'].includes(row.ssl.status)
  ) {
    if (!validation || min - validation >= MIN_PER_DAY) {
      await zone(PATH + '/' + row.id, 'PATCH', { ssl: SSL })
      validation = min
      changed = 1
    }
  }
  return [
    [changed, 0, 1 - changed],
    [row.id, row.status, row.ssl.status, ...validity(row, min), validation],
    row.status !== 'active' &&
    row.ownership_verification?.type === 'txt' &&
    row.ownership_verification.name === '_cf-custom-hostname.' + domain
      ? row.ownership_verification.value
      : null
  ]
}
