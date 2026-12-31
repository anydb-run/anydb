import { TC3_HEADER_THREE, tc3Authorization } from '@anydb/cert-sign/tc3'

export const SSL_HOST = 'ssl.tencentcloudapi.com',
  SSL_SERVICE = 'ssl',
  SSL_VER = '2019-12-05',
  TEO_HOST = 'teo.tencentcloudapi.com',
  TEO_SERVICE = 'teo',
  TEO_VER = '2022-09-01'

const CONTENT_TYPE = 'application/json; charset=utf-8'

export const tc3Call = async (
  secret_id,
  secret_key,
  host,
  service,
  version,
  action,
  payload = {},
  fetch_impl = fetch,
  signal,
  now_ms = Date.now()
) => {
  const body = JSON.stringify(payload),
    timestamp_sec = Math.floor(now_ms / 1000),
    auth = await tc3Authorization(
      secret_id,
      secret_key,
      service,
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
        ['x-tc-version', version],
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
      'Tencent ' + service + ' ' + action + ' failed: ' + (api_err.Code ?? 'UnknownError')
    )
    err.code = api_err.Code
    throw err
  }
  if (!res.ok || !resp)
    throw Error('Tencent ' + service + ' ' + action + ' failed (' + res.status + ')')
  return resp
}
