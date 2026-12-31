import { expect, test } from 'bun:test'
import {
  acmeCertDownload,
  acmeChallengeTrigger,
  acmeDir,
  acmeOrderCreate,
  acmeOrderFinalize,
  acmeOrderGet
} from '../src/client.js'
import { csrCreate } from '../src/csr.js'
import { accountKeyImport, dns01Val, jwsSign } from '../src/jws.js'
import {
  b64uDecode,
  derToPem,
  pemToDer,
  textDecode,
  utf8
} from '@anydb/cert-core/encoding'
import { sha256B64u } from '@anydb/cert-core/hash'
import { derChildLi, derRead } from '@anydb/cert-core/der'

const pair = await crypto.subtle.generateKey(
    {
      name: 'RSASSA-PKCS1-v1_5',
      modulusLength: 2048,
      publicExponent: new Uint8Array([1, 0, 1]),
      hash: 'SHA-256'
    },
    true,
    ['sign', 'verify']
  ),
  acct_pem = derToPem(
    new Uint8Array(await crypto.subtle.exportKey('pkcs8', pair.privateKey)),
    'PRIVATE KEY'
  ),
  [acct_key, acct_thumb] = await accountKeyImport(acct_pem),
  { e, kty, n: modulus } = await crypto.subtle.exportKey(
    'jwk',
    pair.publicKey
  ),
  expected_thumb = await sha256B64u(JSON.stringify({ e, kty, n: modulus })),
  ctx = [
    acct_key,
    acct_thumb,
    'https://ca/acct/1',
    'https://ca/new-nonce',
    'https://ca/new-order'
  ]

const headerMap = (entries) => ({
    get: (name) => entries[name.toLowerCase()] ?? null
  }),
  reply = (body, options = {}) => {
    const { status = 200, nonce = 'nonce-next', location = '' } = options
    return {
      ok: status >= 200 && status < 300,
      status,
      headers: headerMap({ 'replay-nonce': nonce, location }),
      text: async () =>
        typeof body === 'string' ? body : JSON.stringify(body ?? {})
    }
  },
  jwsBody = (body) => {
    const parsed = JSON.parse(body)
    return {
      protected: JSON.parse(textDecode(b64uDecode(parsed.protected))),
      payload: parsed.payload
        ? JSON.parse(textDecode(b64uDecode(parsed.payload)))
        : null,
      raw_payload: parsed.payload,
      signature: parsed.signature
    }
  }

test('acmeDir reads directory endpoints and rejects invalid responses', async () => {
  const directory = async () => ({
    ok: true,
    status: 200,
    json: async () => ({
      newNonce: 'https://ca/new-nonce',
      newOrder: 'https://ca/new-order'
    })
  })
  expect(await acmeDir('https://ca/directory', directory)).toEqual([
    'https://ca/new-nonce',
    'https://ca/new-order'
  ])
  await expect(
    acmeDir('https://ca/directory', async () => ({ ok: false, status: 503 }))
  ).rejects.toThrow('ACME directory failed: 503')
  await expect(
    acmeDir('https://ca/directory', async () => ({
      ok: true,
      status: 200,
      json: async () => ({ newNonce: '', newOrder: 'https://ca/new-order' })
    }))
  ).rejects.toThrow('ACME directory missing endpoint')
})

test('account key import derives the RFC 7638 thumbprint and JWS signs payloads', async () => {
  expect(acct_thumb).toBe(expected_thumb)
  expect(acct_thumb).toMatch(/^[A-Za-z0-9_-]{43}$/)
  expect(await dns01Val('token-1', acct_thumb)).toBe(
    await sha256B64u('token-1.' + acct_thumb)
  )
  const body = await jwsSign(
      acct_key,
      'https://ca/acct/1',
      'https://ca/order/1',
      'nonce-1',
      { identifiers: [] }
    ),
    parsed = JSON.parse(body),
    verified = await crypto.subtle.verify(
      'RSASSA-PKCS1-v1_5',
      pair.publicKey,
      b64uDecode(parsed.signature),
      utf8(parsed.protected + '.' + parsed.payload)
    ),
    header = JSON.parse(textDecode(b64uDecode(parsed.protected))),
    payload = JSON.parse(textDecode(b64uDecode(parsed.payload)))
  expect(verified).toBe(true)
  expect(header).toEqual({
    alg: 'RS256',
    kid: 'https://ca/acct/1',
    nonce: 'nonce-1',
    url: 'https://ca/order/1'
  })
  expect(payload).toEqual({ identifiers: [] })
  const empty = JSON.parse(
    await jwsSign(
      acct_key,
      'https://ca/acct/1',
      'https://ca/order/1',
      'nonce-2',
      null
    )
  )
  expect(empty.payload).toBe('')
})

test('acmeOrderCreate posts the order and resolves dns-01 challenges', async () => {
  const posts = []
  let head_calls = 0
  const fetch_impl = async (url, init) => {
    if (init.method === 'HEAD') {
      head_calls += 1
      expect(url).toBe('https://ca/new-nonce')
      return reply(null, { nonce: 'nonce-1' })
    }
    posts.push([url, init.headers.accept, jwsBody(init.body)])
    if (url === 'https://ca/new-order')
      return reply(
        {
          status: 'pending',
          authorizations: ['https://ca/authz/1', 'https://ca/authz/2'],
          finalize: 'https://ca/finalize/1'
        },
        { nonce: 'nonce-2', location: 'https://ca/order/1' }
      )
    if (url === 'https://ca/authz/1')
      return reply({ status: 'valid' }, { nonce: 'nonce-3' })
    if (url === 'https://ca/authz/2')
      return reply(
        {
          status: 'pending',
          challenges: [
            { type: 'http-01', url: 'https://ca/chal/http', token: 't0' },
            { type: 'dns-01', url: 'https://ca/chal/2', token: 'token-2' }
          ]
        },
        { nonce: 'nonce-4' }
      )
    throw Error('unexpected ACME POST ' + url)
  }
  const [order_url, finalize, challenges] = await acmeOrderCreate(
    ctx,
    ['example.org', '*.example.org'],
    fetch_impl
  )
  expect(order_url).toBe('https://ca/order/1')
  expect(finalize).toBe('https://ca/finalize/1')
  expect(challenges).toEqual([
    ['https://ca/chal/2', await dns01Val('token-2', acct_thumb)]
  ])
  expect(head_calls).toBe(1)
  expect(posts[0][0]).toBe('https://ca/new-order')
  expect(posts[0][1]).toBe('application/json')
  expect(posts[0][2].protected.nonce).toBe('nonce-1')
  expect(posts[0][2].payload).toEqual({
    identifiers: [
      { type: 'dns', value: 'example.org' },
      { type: 'dns', value: '*.example.org' }
    ]
  })
  expect(posts[1][0]).toBe('https://ca/authz/1')
  expect(posts[1][2].raw_payload).toBe('')
  expect(posts[1][2].protected.nonce).toBe('nonce-2')
  expect(posts[2][2].protected.nonce).toBe('nonce-3')
})

test('acmeOrderCreate rejects incomplete orders and missing dns-01 challenges', async () => {
  const incomplete = async (url, init) => {
    if (init.method === 'HEAD') return reply(null, { nonce: 'nonce-1' })
    if (url === 'https://ca/new-order')
      return reply(
        { authorizations: [] },
        { nonce: 'nonce-2', location: 'https://ca/order/1' }
      )
    throw Error('unexpected ACME POST ' + url)
  }
  await expect(acmeOrderCreate(ctx, ['example.org'], incomplete)).rejects.toThrow(
    'Incomplete ACME order'
  )
  const no_dns = async (url, init) => {
    if (init.method === 'HEAD') return reply(null, { nonce: 'nonce-1' })
    if (url === 'https://ca/new-order')
      return reply(
        {
          authorizations: ['https://ca/authz/1'],
          finalize: 'https://ca/finalize/1'
        },
        { nonce: 'nonce-2', location: 'https://ca/order/1' }
      )
    if (url === 'https://ca/authz/1')
      return reply(
        {
          status: 'pending',
          challenges: [{ type: 'http-01', url: 'https://ca/chal/http' }]
        },
        { nonce: 'nonce-3' }
      )
    throw Error('unexpected ACME POST ' + url)
  }
  await expect(acmeOrderCreate(ctx, ['example.org'], no_dns)).rejects.toThrow(
    'ACME authz missing dns-01 challenge'
  )
})

test('acmeChallengeTrigger posts each challenge and chains nonces', async () => {
  const posts = []
  const fetch_impl = async (url, init) => {
    if (init.method === 'HEAD') return reply(null, { nonce: 'nonce-1' })
    posts.push([url, jwsBody(init.body)])
    if (url === 'https://ca/chal/1') return reply({}, { nonce: 'nonce-2' })
    if (url === 'https://ca/chal/2') return reply({}, { nonce: 'nonce-3' })
    throw Error('unexpected ACME POST ' + url)
  }
  await acmeChallengeTrigger(
    ctx,
    ['https://ca/chal/1', 'https://ca/chal/2'],
    fetch_impl
  )
  expect(posts.map((item) => item[0])).toEqual([
    'https://ca/chal/1',
    'https://ca/chal/2'
  ])
  expect(posts[0][1].protected.nonce).toBe('nonce-1')
  expect(posts[0][1].payload).toEqual({})
  expect(posts[1][1].protected.nonce).toBe('nonce-2')
})

test('acmeOrderGet, finalize and certificate download map ACME responses', async () => {
  let posted
  const fetch_impl = async (url, init) => {
    if (init.method === 'HEAD') return reply(null, { nonce: 'nonce-1' })
    posted = [url, init.headers, jwsBody(init.body)]
    if (url === 'https://ca/order/1')
      return reply(
        {
          status: 'ready',
          finalize: 'https://ca/finalize/1',
          certificate: 'https://ca/cert/1'
        },
        { nonce: 'nonce-2' }
      )
    if (url === 'https://ca/finalize/1')
      return reply(
        { status: 'valid', certificate: 'https://ca/cert/1' },
        { nonce: 'nonce-3' }
      )
    if (url === 'https://ca/cert/1')
      return reply('PEM-CHAIN', { nonce: 'nonce-4' })
    throw Error('unexpected ACME POST ' + url)
  }
  expect(await acmeOrderGet(ctx, 'https://ca/order/1', fetch_impl)).toEqual([
    'ready',
    'https://ca/finalize/1',
    'https://ca/cert/1'
  ])
  expect(posted[1].accept).toBe('application/json')
  expect(posted[2].raw_payload).toBe('')
  expect(
    await acmeOrderFinalize(ctx, 'https://ca/finalize/1', 'CSR-B64U', fetch_impl)
  ).toEqual(['valid', 'https://ca/cert/1'])
  expect(posted[2].payload).toEqual({ csr: 'CSR-B64U' })
  expect(await acmeCertDownload(ctx, 'https://ca/cert/1', fetch_impl)).toBe(
    'PEM-CHAIN'
  )
  expect(posted[1].accept).toBe('application/pem-certificate-chain')
  expect(posted[2].raw_payload).toBe('')
  const empty = async (url, init) =>
    init.method === 'HEAD'
      ? reply(null, { nonce: 'nonce-1' })
      : reply({}, { nonce: 'nonce-2' })
  expect(await acmeOrderGet(ctx, 'https://ca/order/2', empty)).toEqual([
    '',
    '',
    ''
  ])
})

test('ACME POST retries once on badNonce with the next or fresh nonce', async () => {
  const posts = []
  let heads = 0
  const fetch_impl = async (url, init) => {
    if (init.method === 'HEAD') {
      heads += 1
      return reply(null, { nonce: 'nonce-head-' + heads })
    }
    posts.push([url, jwsBody(init.body)])
    if (posts.length === 1)
      return reply(
        { type: 'urn:ietf:params:acme:error:badNonce' },
        { status: 400, nonce: 'nonce-retry' }
      )
    return reply({ status: 'ready' }, { nonce: 'nonce-done' })
  }
  expect(await acmeOrderGet(ctx, 'https://ca/order/1', fetch_impl)).toEqual([
    'ready',
    '',
    ''
  ])
  expect(heads).toBe(1)
  expect(posts.length).toBe(2)
  expect(posts[0][1].protected.nonce).toBe('nonce-head-1')
  expect(posts[1][1].protected.nonce).toBe('nonce-retry')
  expect(posts[0][1].protected.url).toBe(posts[1][1].protected.url)

  const fresh_posts = []
  let fresh_heads = 0
  const fresh_impl = async (url, init) => {
    if (init.method === 'HEAD') {
      fresh_heads += 1
      return reply(null, { nonce: 'nonce-' + fresh_heads })
    }
    fresh_posts.push(jwsBody(init.body))
    if (fresh_posts.length === 1)
      return reply('urn:ietf:params:acme:error:badNonce', {
        status: 400,
        nonce: ''
      })
    return reply({ status: 'valid' }, { nonce: 'nonce-final' })
  }
  expect(await acmeOrderGet(ctx, 'https://ca/order/1', fresh_impl)).toEqual([
    'valid',
    '',
    ''
  ])
  expect(fresh_heads).toBe(2)
  expect(fresh_posts[0].protected.nonce).toBe('nonce-1')
  expect(fresh_posts[1].protected.nonce).toBe('nonce-2')
})

test('ACME POST throws on non-retryable failures', async () => {
  const fetch_impl = async (url, init) => {
    if (init.method === 'HEAD') return reply(null, { nonce: 'nonce-1' })
    return reply(
      { type: 'urn:ietf:params:acme:error:unauthorized' },
      { status: 403 }
    )
  }
  await expect(
    acmeOrderGet(ctx, 'https://ca/order/1', fetch_impl)
  ).rejects.toThrow('ACME POST failed (403)')
})

test('csrCreate builds a P-256 key and SAN CSR', async () => {
  const [pem, csr_b64u] = await csrCreate('example.org')
  expect(pem.startsWith('-----BEGIN PRIVATE KEY-----')).toBe(true)
  const key = await crypto.subtle.importKey(
    'pkcs8',
    pemToDer(pem),
    { name: 'ECDSA', namedCurve: 'P-256' },
    false,
    ['sign']
  )
  expect(key.type).toBe('private')
  const csr_der = b64uDecode(csr_b64u),
    root = derRead(csr_der, 0),
    fields = derChildLi(csr_der, root[1], root[2]),
    text = textDecode(csr_der)
  expect(root[0]).toBe(0x30)
  expect(fields.length).toBe(3)
  expect(fields[1][0]).toBe(0x30)
  expect(fields[2][0]).toBe(0x03)
  expect(text.includes('example.org')).toBe(true)
  expect(text.includes('*.example.org')).toBe(true)
  const [, custom] = await csrCreate('example.org', [
      'a.example.org',
      'b.example.org'
    ]),
    custom_text = textDecode(b64uDecode(custom))
  expect(custom_text.includes('a.example.org')).toBe(true)
  expect(custom_text.includes('b.example.org')).toBe(true)
})
