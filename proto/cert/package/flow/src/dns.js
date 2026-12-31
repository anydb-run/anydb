import { txtFormat } from '@anydb/cert-core/page'
import { ACME_RR, SAAS_RR } from './constant.js'

const RR = ['', ACME_RR, SAAS_RR],
  TIMEOUT_MS = 8000,
  DNS_READ_ERROR = 1,
  DNS_CONFIRM = 2

export const dohTxtReady = async (fqdn, expected_li, fetch_impl = fetch) => {
    const url =
        'https://dns.google/resolve?name=' +
        encodeURIComponent(fqdn) +
        '&type=TXT',
      res = await fetch_impl(url, { signal: AbortSignal.timeout(8000) })
    if (!res.ok) return false
    const { Answer: answer_li = [] } = await res.json(),
      found_set = new Set(
        answer_li
          .filter((item) => item.type === 16)
          .map((item) => String(item.data ?? '').replace(/^"|"$/g, ''))
      )
    return expected_li.every((val) => found_set.has(val))
  },
  prepare = async (
    pending,
    min,
    timeout,
    open_dns,
    [id, domain_id, kind, job, name, account_id, rows]
  ) => {
    const expired = rows.filter((row) => row[3] <= min).map((row) => row[0])
    if (!rows.some((row) => row[3] > min || row[2]))
      return [id, job, 0, expired]
    try {
      const [existing, write] = await open_dns(
          domain_id,
          account_id,
          name,
          RR[kind],
          AbortSignal.timeout(timeout)
        ),
        add = [],
        drop = [],
        ownership = []
      for (const [value_id, value, owned, deadline] of rows) {
        const txt = txtFormat(value),
          present = existing.includes(txt)
        if (deadline <= min) {
          if (!owned || !present) continue
          drop.push(txt)
        } else {
          if (owned === false || (owned && present)) continue
          if (!present) add.push(txt)
        }
        ownership.push([value_id, deadline, owned, owned ?? !present])
      }
      if (!ownership.length) return [id, job, 0, expired]
      pending.push([
        [id, job, ownership],
        async () => {
          try {
            const confirm =
              (add.length || drop.length) && (await write(add, drop))
            return [id, job, confirm ? DNS_CONFIRM : 0, expired]
          } catch {
            return [id, job, DNS_READ_ERROR, expired]
          }
        }
      ])
    } catch {
      return [id, job, DNS_READ_ERROR, expired]
    }
  },
  processBatch = async (min, timeout, open_dns, own, rows) => {
    const pending = [],
      results = (
        await Promise.all(
          rows.map((row) => prepare(pending, min, timeout, open_dns, row))
        )
      ).filter(Boolean)
    if (pending.length) {
      const accepted = new Set(
          await own(
            min,
            pending.map(([row]) => row)
          )
        ),
        writes = pending.filter(([[id]]) => accepted.has(String(id)))
      results.push(...(await Promise.all(writes.map(([, write]) => write()))))
    }
    return results
  }

export const dnsTick = async (
  min,
  rows,
  open_dns,
  own,
  finish,
  timeout = TIMEOUT_MS
) => {
  if (!rows?.length) return []
  const publication = rows.filter((row) =>
      row[6].some(([, , , deadline]) => deadline > min)
    ),
    cleanup = rows.filter(
      (row) => !row[6].some(([, , , deadline]) => deadline > min)
    ),
    batches = await Promise.allSettled(
      [publication, cleanup].map((batch) =>
        processBatch(min, timeout, open_dns, own, batch)
      )
    ),
    results = batches.flatMap((batch) =>
      batch.status === 'fulfilled' ? batch.value : []
    )
  if (batches.some((batch) => batch.status === 'rejected'))
    console.error('DNS ownership batch failed')
  if (!results.length) return []
  const failed = await finish(min, results)
  for (const [id, exhausted] of failed)
    console.error(
      'DNS ' + (exhausted ? 'exhausted' : 'retry') + ' record_set_id=' + id
    )
  return results
}
