import { hex, utf8 } from '@anydb/cert-core/encoding'
import { hmacBytes, sha256Hex } from '@anydb/cert-core/hash'

export const TC3_HEADER_TWO = 0,
  TC3_HEADER_THREE = 1,
  TC3_ALGO = 'TC3-HMAC-SHA256',
  tc3Authorization = async (
    secret_id,
    secret_key,
    service,
    action,
    payload,
    timestamp_sec,
    host,
    content_type = 'application/json; charset=utf-8',
    signed_headers = TC3_HEADER_TWO
  ) => {
    if (!secret_id || !secret_key || !service || !host)
      throw Error('Missing Tencent Cloud credentials')
    const date = new Date(timestamp_sec * 1000).toISOString().slice(0, 10),
      scope = date + '/' + service + '/tc3_request',
      header_name =
        signed_headers === TC3_HEADER_THREE
          ? 'content-type;host;x-tc-action'
          : 'content-type;host',
      canonical_header =
        'content-type:' +
        content_type +
        '\nhost:' +
        host +
        '\n' +
        (signed_headers === TC3_HEADER_THREE
          ? 'x-tc-action:' + action.toLowerCase() + '\n'
          : ''),
      canonical =
        'POST\n/\n\n' +
        canonical_header +
        '\n' +
        header_name +
        '\n' +
        (await sha256Hex(payload)),
      msg =
        TC3_ALGO +
        '\n' +
        timestamp_sec +
        '\n' +
        scope +
        '\n' +
        (await sha256Hex(canonical)),
      day = await hmacBytes(utf8('TC3' + secret_key), utf8(date)),
      service_key = await hmacBytes(day, utf8(service)),
      signing_key = await hmacBytes(service_key, utf8('tc3_request')),
      signature = hex(await hmacBytes(signing_key, utf8(msg)))
    return (
      TC3_ALGO +
      ' Credential=' +
      secret_id +
      '/' +
      scope +
      ', SignedHeaders=' +
      header_name +
      ', Signature=' +
      signature
    )
  }
