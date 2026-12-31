import { rfc3986 } from '@anydb/cert-core/encoding'
import { hmacHex, sha256Hex } from '@anydb/cert-core/hash'

export const ACS3_ALGO = 'ACS3-HMAC-SHA256',
  ACS3_FORM_TYPE = 'application/x-www-form-urlencoded',
  acs3Body = (param_li = []) =>
    param_li
      .filter(([, val]) => val !== undefined && val !== null)
      .sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))
      .map(([key, val]) => rfc3986(key) + '=' + rfc3986(val))
      .join('&'),
  acs3Headers = async (
    ak,
    sk,
    host,
    action,
    version,
    body = '',
    now_date = new Date(),
    nonce = crypto.randomUUID(),
    method = 'POST',
    query = ''
  ) => {
    const date = now_date.toISOString().replace(/\.\d{3}Z$/, 'Z'),
      body_hash = await sha256Hex(body),
      hdr_li = [
        ['content-type', ACS3_FORM_TYPE],
        ['host', host],
        ['x-acs-action', action],
        ['x-acs-content-sha256', body_hash],
        ['x-acs-date', date],
        ['x-acs-signature-nonce', nonce],
        ['x-acs-version', version]
      ],
      canon_hdr = hdr_li.map(([key, val]) => key + ':' + val + '\n').join(''),
      signed_hdr = hdr_li.map(([key]) => key).join(';'),
      canon_req = [method, '/', query, canon_hdr, signed_hdr, body_hash].join(
        '\n'
      ),
      str_to_sign = ACS3_ALGO + '\n' + (await sha256Hex(canon_req)),
      sig = await hmacHex(sk, str_to_sign),
      auth =
        ACS3_ALGO +
        ' Credential=' +
        ak +
        ',SignedHeaders=' +
        signed_hdr +
        ',Signature=' +
        sig
    return [
      ['content-type', ACS3_FORM_TYPE],
      ['x-acs-action', action],
      ['x-acs-version', version],
      ['x-acs-date', date],
      ['x-acs-signature-nonce', nonce],
      ['x-acs-content-sha256', body_hash],
      ['authorization', auth]
    ]
  },
  acs3Host = async (
    ak,
    sk,
    host,
    action,
    version,
    param_li = [],
    method = 'POST',
    query_li = [],
    fetch_impl = fetch,
    signal
  ) => {
    const body = acs3Body(param_li),
      query = acs3Body(query_li),
      headers = await acs3Headers(
        ak,
        sk,
        host,
        action,
        version,
        body,
        undefined,
        undefined,
        method,
        query
      ),
      res = await fetch_impl(
        'https://' + host + '/' + (query ? '?' + query : ''),
        {
          method,
          redirect: 'manual',
          headers,
          signal: signal ?? AbortSignal.timeout(15000),
          body: body || undefined
        }
      ),
      data = await res.json().catch(() => null)
    if (!data || (res.status >= 300 && res.status < 400))
      throw Error('Invalid Aliyun response')
    if (!res.ok) {
      const code =
          typeof data.Code === 'string' &&
          /^[A-Za-z][A-Za-z0-9_.-]{0,79}$/.test(data.Code)
            ? data.Code
            : 'unknown',
        err = Error(
          'Aliyun ' + action + ' failed (' + res.status + '): ' + code
        )
      err.code = code
      err.status = res.status
      throw err
    }
    return data
  }
