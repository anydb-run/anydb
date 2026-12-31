import { dns01Val, jwsSign } from './jws.js'

const BAD_NONCE_TYPE = 'urn:ietf:params:acme:error:badNonce',
  ACME_FREESSL_DIR = 'https://acme.litessl.com/acme/v2/directory',
  CTX_KEY = 0,
  CTX_THUMB = 1,
  CTX_KID = 2,
  CTX_NONCE_URL = 3,
  CTX_ORDER_URL = 4,
  postOnce = async (
    crypto_key,
    kid,
    url,
    nonce,
    payload,
    accept = 'application/json',
    fetch_impl = fetch
  ) => {
    const body = await jwsSign(crypto_key, kid, url, nonce, payload),
      res = await fetch_impl(url, {
        method: 'POST',
        redirect: 'manual',
        signal: AbortSignal.timeout(8000),
        headers: {
          'content-type': 'application/jose+json',
          accept
        },
        body
      }),
      next_nonce = res.headers.get('replay-nonce') ?? '',
      loc = res.headers.get('location') ?? '',
      text = await res.text()
    return [res.ok, res.status, text, loc, next_nonce]
  },
  acmeNonce = async (nonce_url, fetch_impl = fetch) => {
    const res = await fetch_impl(nonce_url, {
        method: 'HEAD',
        redirect: 'manual',
        signal: AbortSignal.timeout(8000)
      }),
      nonce = res.headers.get('replay-nonce')
    if (!nonce) throw Error('ACME newNonce returned empty replay-nonce')
    return nonce
  },
  acmePost = async (
    ctx,
    url,
    payload,
    init_nonce = '',
    accept = 'application/json',
    fetch_impl = fetch
  ) => {
    const crypto_key = ctx[CTX_KEY],
      kid = ctx[CTX_KID],
      nonce_url = ctx[CTX_NONCE_URL],
      nonce = init_nonce || (await acmeNonce(nonce_url, fetch_impl))
    let [ok, status, text, loc, next_nonce] = await postOnce(
      crypto_key,
      kid,
      url,
      nonce,
      payload,
      accept,
      fetch_impl
    )
    if (!ok && text.includes(BAD_NONCE_TYPE)) {
      const retry_nonce = next_nonce || (await acmeNonce(nonce_url, fetch_impl))
      ;[ok, status, text, loc, next_nonce] = await postOnce(
        crypto_key,
        kid,
        url,
        retry_nonce,
        payload,
        accept,
        fetch_impl
      )
    }
    if (!ok) throw Error('ACME POST failed (' + status + ')')
    const data = accept.includes('json') ? JSON.parse(text || '{}') : text
    return [data, loc, next_nonce]
  }

export const acmeDir = async (
    dir_url = ACME_FREESSL_DIR,
    fetch_impl = fetch
  ) => {
    const res = await fetch_impl(dir_url, {
      redirect: 'manual',
      signal: AbortSignal.timeout(8000)
    })
    if (!res.ok) throw Error('ACME directory failed: ' + res.status)
    const { newNonce, newOrder } = await res.json()
    if (
      typeof newNonce !== 'string' ||
      !newNonce ||
      typeof newOrder !== 'string' ||
      !newOrder
    )
      throw Error('ACME directory missing endpoint')
    return [newNonce, newOrder]
  },
  acmeOrderCreate = async (ctx, domain_li, fetch_impl = fetch) => {
    const [order, order_url, n1] = await acmePost(
        ctx,
        ctx[CTX_ORDER_URL],
        { identifiers: domain_li.map((value) => ({ type: 'dns', value })) },
        '',
        'application/json',
        fetch_impl
      ),
      { authorizations = [], finalize } = order,
      challenge_li = []
    if (!order_url || !finalize) throw Error('Incomplete ACME order')
    let nonce = n1
    for (const authz_url of authorizations) {
      const [authz, , n2] = await acmePost(
        ctx,
        authz_url,
        null,
        nonce,
        'application/json',
        fetch_impl
      )
      nonce = n2
      if (authz.status === 'valid') continue
      const chal = (authz.challenges ?? []).find(
        (item) => item.type === 'dns-01'
      )
      if (!chal?.url || !chal.token)
        throw Error('ACME authz missing dns-01 challenge')
      challenge_li.push([chal.url, await dns01Val(chal.token, ctx[CTX_THUMB])])
    }
    return [order_url, finalize, challenge_li]
  },
  acmeChallengeTrigger = async (ctx, challenge_url_li, fetch_impl = fetch) => {
    let nonce = ''
    for (const url of challenge_url_li) {
      const [, , next_nonce] = await acmePost(
        ctx,
        url,
        {},
        nonce,
        'application/json',
        fetch_impl
      )
      nonce = next_nonce
    }
  },
  acmeOrderGet = async (ctx, order_url, fetch_impl = fetch) => {
    const [order] = await acmePost(
        ctx,
        order_url,
        null,
        '',
        'application/json',
        fetch_impl
      ),
      { status, finalize, certificate } = order
    return [status ?? '', finalize ?? '', certificate ?? '']
  },
  acmeOrderFinalize = async (
    ctx,
    finalize_url,
    csr_b64u,
    fetch_impl = fetch
  ) => {
    const [order] = await acmePost(
        ctx,
        finalize_url,
        { csr: csr_b64u },
        '',
        'application/json',
        fetch_impl
      ),
      { status, certificate } = order
    return [status ?? '', certificate ?? '']
  },
  acmeCertDownload = async (ctx, cert_url, fetch_impl = fetch) => {
    const [pem] = await acmePost(
      ctx,
      cert_url,
      null,
      '',
      'application/pem-certificate-chain',
      fetch_impl
    )
    return pem
  }
