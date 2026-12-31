import { domainClean } from '@anydb/cert-core/domain'
import { txtFormat } from '@anydb/cert-core/page'
import { TC3_HEADER_THREE, tc3Authorization } from '@anydb/cert-sign/tc3'

export const TENCENT_DNS_HOST = 'dnspod.tencentcloudapi.com',
  TENCENT_DNS_VER = '2021-03-23'

const CONTENT_TYPE = 'application/json; charset=utf-8',
  DNS_SERVICE = 'dnspod',
  PAGE_SIZE = 100,
  RECORD_TTL = 600,
  LINE_DEFAULT = '默认',
  NO_DATA_CODE = 'ResourceNotFound.NoDataOfRecord',
  DUPLICATE_CODE_LI = new Set([
    'InvalidParameterValue.RecordExist',
    'FailedOperation.RecordExist'
  ]),
  unquote = (value) => {
    const text = String(value).trim(),
      seg_li = /^"[^"]*"(?:\s+"[^"]*")*$/.test(text)
        ? text.match(/"[^"]*"/g)
        : null
    return seg_li && seg_li.length
      ? seg_li.map((seg) => seg.slice(1, -1)).join('')
      : text
  },
  tc3DnsReq = async (
    secret_id,
    secret_key,
    host,
    action,
    payload,
    fetch_impl,
    signal,
    now_ms = Date.now()
  ) => {
    const body = JSON.stringify(payload),
      timestamp_sec = Math.floor(now_ms / 1000),
      auth = await tc3Authorization(
        secret_id,
        secret_key,
        DNS_SERVICE,
        action,
        body,
        timestamp_sec,
        host,
        CONTENT_TYPE,
        TC3_HEADER_THREE
      ),
      res = await fetch_impl('https://' + host + '/', {
        method: 'POST',
        headers: [
          ['content-type', CONTENT_TYPE],
          ['host', host],
          ['x-tc-action', action],
          ['x-tc-version', TENCENT_DNS_VER],
          ['x-tc-timestamp', String(timestamp_sec)],
          ['authorization', auth]
        ],
        body,
        redirect: 'manual',
        signal: signal ?? AbortSignal.timeout(10000)
      }),
      text = await res.text(),
      parsed = text ? JSON.parse(text) : {},
      resp = parsed?.Response,
      api_err = resp?.Error
    if (api_err) {
      const err = Error(
        'Tencent DNS ' +
          action +
          ' failed: ' +
          (api_err.Code ?? 'UnknownError')
      )
      err.code = api_err.Code
      throw err
    }
    if (!res.ok || !resp)
      throw Error('Tencent DNS ' + action + ' failed (' + res.status + ')')
    return resp
  },
  recordList = async (call, domain, rr) => {
    const row_li = []
    let total = null,
      offset = 0
    for (;;) {
      let resp
      try {
        resp = await call('DescribeRecordList', {
          Domain: domain,
          Subdomain: rr,
          Offset: offset,
          Limit: PAGE_SIZE
        })
      } catch (err) {
        if (err?.code === NO_DATA_CODE && offset === 0) return []
        throw err
      }
      const page_li = resp.RecordList,
        count = resp.RecordCountInfo?.TotalCount
      if (!Array.isArray(page_li) || !Number.isSafeInteger(count) || count < 0)
        throw Error('Incomplete or pending DNS response')
      if (total === null) total = count
      else if (count !== total)
        throw Error('Incomplete or pending DNS response')
      if (page_li.length !== Math.min(PAGE_SIZE, total - row_li.length))
        throw Error('Incomplete or pending DNS response')
      row_li.push(...page_li)
      if (row_li.length >= total) return row_li
      offset += page_li.length
    }
  }

export const tencentDnsOpen =
  (secret_id, secret_key, host = TENCENT_DNS_HOST, fetch_impl = fetch) =>
  async (domain, rr, signal) => {
    const name = domainClean(domain),
      target = String(rr),
      call = (action, payload) =>
        tc3DnsReq(
          secret_id,
          secret_key,
          host,
          action,
          payload,
          fetch_impl,
          signal
        ),
      row_li = (await recordList(call, name, target)).filter(
        (row) => String(row?.Name ?? '').toLowerCase() === target.toLowerCase()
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
          await call('DeleteRecord', {
            Domain: name,
            RecordId: row.RecordId
          })
          changed = true
        }
        for (const value of add_li) {
          try {
            await call('CreateRecord', {
              Domain: name,
              SubDomain: target,
              RecordType: 'TXT',
              RecordLine: LINE_DEFAULT,
              Value: unquote(value),
              TTL: RECORD_TTL
            })
            changed = true
          } catch (err) {
            if (!DUPLICATE_CODE_LI.has(err?.code)) throw err
          }
        }
        return changed
      }
    ]
  }
