import { domainClean } from '@anydb/cert-core/domain'
import { txtFormat } from '@anydb/cert-core/page'
import { acs3Host } from '@anydb/cert-sign/acs3'

const PAGE_SIZE = 100,
  RECORD_TTL = 600,
  LINE_DEFAULT = 'default',
  unquote = (value) => {
    const text = String(value).trim(),
      seg_li = /^"[^"]*"(?:\s+"[^"]*")*$/.test(text)
        ? text.match(/"[^"]*"/g)
        : null
    return seg_li && seg_li.length
      ? seg_li.map((seg) => seg.slice(1, -1)).join('')
      : text
  },
  recordList = async (call, domain, rr) => {
    const row_li = []
    let total = null,
      page = 1
    for (;;) {
      const data = await call('DescribeDomainRecords', [
          ['DomainName', domain],
          ['RRKeyWord', rr],
          ['PageNumber', page],
          ['PageSize', PAGE_SIZE]
        ]),
        page_li = data?.DomainRecords?.Record,
        count = data?.TotalCount
      if (!Array.isArray(page_li) || !Number.isSafeInteger(count) || count < 0)
        throw Error('Incomplete or pending DNS response')
      if (total === null) total = count
      else if (count !== total)
        throw Error('Incomplete or pending DNS response')
      if (page_li.length !== Math.min(PAGE_SIZE, total - row_li.length))
        throw Error('Incomplete or pending DNS response')
      row_li.push(...page_li)
      if (row_li.length >= total) return row_li
      ++page
    }
  }

export const ALIYUN_DNS_HOST = 'alidns.aliyuncs.com',
  ALIYUN_DNS_VER = '2015-01-09'

export const aliyunDnsOpen =
  (ak, sk, host = ALIYUN_DNS_HOST, fetch_impl = fetch) =>
  async (domain, rr, signal) => {
    const name = domainClean(domain),
      target = String(rr),
      call = (action, param_li) =>
        acs3Host(
          ak,
          sk,
          host,
          action,
          ALIYUN_DNS_VER,
          param_li,
          'POST',
          [],
          fetch_impl,
          signal
        ),
      row_li = (await recordList(call, name, target)).filter(
        (row) => String(row?.RR ?? '').toLowerCase() === target.toLowerCase()
      )
    if (row_li.some((row) => row.Type !== 'TXT'))
      throw Error('Ambiguous DNS challenge record')
    if (
      row_li.some(
        (row) =>
          row.Status === 'DISABLE' || (row.Line && row.Line !== LINE_DEFAULT)
      )
    )
      throw Error('Incomplete or pending DNS response')
    const existing = [...new Set(row_li.map((row) => txtFormat(row.Value)))]
    return [
      existing,
      async (add, drop) => {
        const drop_set = new Set((drop ?? []).map(txtFormat)),
          drop_li = row_li.filter((row) =>
            drop_set.has(txtFormat(row.Value))
          ),
          kept_set = new Set(
            row_li
              .filter((row) => !drop_set.has(txtFormat(row.Value)))
              .map((row) => txtFormat(row.Value))
          ),
          add_li = [...new Set((add ?? []).map(txtFormat))].filter(
            (value) => !kept_set.has(value)
          )
        let changed = false
        for (const row of drop_li) {
          await call('DeleteDomainRecord', [['RecordId', row.RecordId]])
          changed = true
        }
        for (const value of add_li) {
          try {
            await call('AddDomainRecord', [
              ['DomainName', name],
              ['RR', target],
              ['Type', 'TXT'],
              ['Value', unquote(value)],
              ['TTL', RECORD_TTL]
            ])
            changed = true
          } catch (err) {
            if (err?.code !== 'DomainRecordDuplicate') throw err
          }
        }
        return changed
      }
    ]
  }
