import { domainClean } from '@anydb/cert-core/domain'
import { txtFormat } from '@anydb/cert-core/page'
import { hwSignHeaders } from '@anydb/cert-sign/huawei'

export const HUAWEI_DNS_BASE = 'https://dns.myhuaweicloud.com',
  LINE_DEFAULT = 'default_view',
  hwDnsReq = async (
    ak,
    sk,
    method,
    path,
    body,
    base = HUAWEI_DNS_BASE,
    signal,
    fetch_impl = fetch
  ) => {
    const url = base + path,
      body_str = body === undefined ? '' : JSON.stringify(body),
      headers = await hwSignHeaders(ak, sk, method, url, body_str),
      init = {
        method,
        headers,
        redirect: 'manual',
        signal: signal ?? AbortSignal.timeout(10000)
      }
    if (body_str) init.body = body_str
    const res = await fetch_impl(url, init),
      text = await res.text()
    if (!res.ok)
      throw Error('Huawei DNS ' + method + ' failed (' + res.status + ')')
    return text ? JSON.parse(text) : null
  },
  hwZoneId = async (
    ak,
    sk,
    domain,
    base = HUAWEI_DNS_BASE,
    signal,
    fetch_impl = fetch
  ) => {
    const fqdn = domainClean(domain) + '.',
      path =
        '/v2/zones?name=' + encodeURIComponent(fqdn) + '&search_mode=equal',
      res = await hwDnsReq(
        ak,
        sk,
        'GET',
        path,
        undefined,
        base,
        signal,
        fetch_impl
      ),
      found = (res?.zones ?? []).find(
        (zone) => String(zone.name ?? '').toLowerCase() === fqdn
      )
    if (!found?.id) throw Error('Huawei DNS zone not found')
    return found.id
  },
  challengeChange = (rows, values, remove) => {
    const [row, extra] = rows.filter((item) => item.type === 'TXT')
    if (extra || rows.some((item) => item.type === 'CNAME') || row?.weight > 1)
      throw Error('Ambiguous DNS challenge record')
    const existing = (row?.records ?? []).map(txtFormat),
      desired = new Set(values.map(txtFormat)),
      next = remove
        ? existing.filter((value) => !desired.has(value))
        : [...new Set([...existing, ...desired])]
    if (
      next.length === existing.length &&
      next.every((value, index) => value === existing[index])
    )
      return
    return [row, next]
  },
  huaweiDnsOpen =
    (ak, sk, base = HUAWEI_DNS_BASE, fetch_impl = fetch) =>
    async (domain, rr, signal) => {
      const name = rr + '.' + domainClean(domain) + '.',
        zone = await hwZoneId(ak, sk, domain, base, signal, fetch_impl),
        path = '/v2/zones/' + zone + '/recordsets',
        request = (method, suffix, body) =>
          hwDnsReq(
            ak,
            sk,
            method,
            path + suffix,
            body,
            base,
            signal,
            fetch_impl
          ),
        data = await request(
          'GET',
          '?name=' + encodeURIComponent(name) + '&search_mode=equal'
        ),
        rows = (data.recordsets ?? []).filter(
          (row) => row.name.toLowerCase() === name
        )
      if (
        data.metadata?.total_count > rows.length ||
        rows.some(
          (row) =>
            row.status !== 'ACTIVE' || (row.line && row.line !== LINE_DEFAULT)
        )
      )
        throw Error('Incomplete or pending DNS response')
      challengeChange(rows, [], false)
      const row = rows.find((item) => item.type === 'TXT'),
        existing = (row?.records ?? []).map(txtFormat)
      return [
        existing,
        async (add, drop) => {
          const keep = existing.filter((value) => !drop.includes(value)),
            records = [...new Set([...keep, ...add])]
          if (
            records.length === existing.length &&
            records.every((value, index) => value === existing[index])
          )
            return
          if (!records.length) await request('DELETE', '/' + row.id)
          else
            await request(row ? 'PUT' : 'POST', row ? '/' + row.id : '', {
              name,
              type: 'TXT',
              records,
              ttl: row?.ttl ?? 60,
              description: row?.description
            })
          return true
        }
      ]
    }
