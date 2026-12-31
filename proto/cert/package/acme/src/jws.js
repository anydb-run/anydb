import { b64uEncode, b64uJson, pemToDer, utf8 } from '@anydb/cert-core/encoding'
import { sha256B64u } from '@anydb/cert-core/hash'

export const ACCT_KEY = 0,
  ACCT_THUMB = 1,
  accountKeyImport = async (pem) => {
    const key = await crypto.subtle.importKey(
        'pkcs8',
        pemToDer(pem),
        { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' },
        true,
        ['sign']
      ),
      { e, kty, n } = await crypto.subtle.exportKey('jwk', key),
      thumb = await sha256B64u(JSON.stringify({ e, kty, n }))
    return [key, thumb]
  },
  dns01Val = (token, thumb) => sha256B64u(token + '.' + thumb),
  jwsSign = async (crypto_key, kid, url, nonce, payload) => {
    const prot_b64 = b64uJson({ alg: 'RS256', kid, nonce, url }),
      pay_b64 = payload === null ? '' : b64uJson(payload),
      sig = new Uint8Array(
        await crypto.subtle.sign(
          'RSASSA-PKCS1-v1_5',
          crypto_key,
          utf8(prot_b64 + '.' + pay_b64)
        )
      )
    return JSON.stringify({
      protected: prot_b64,
      payload: pay_b64,
      signature: b64uEncode(sig)
    })
  }
