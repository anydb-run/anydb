import { expect, test } from 'bun:test'
import read from '@1-/read'
import { domainClean, domainMatch } from '../src/domain.js'
import pages, { expires, txtFormat } from '../src/page.js'
import { b64uDecode, b64uEncode, hex, rfc3986 } from '../src/encoding.js'
import { certFingerprint, certValidity } from '../src/x509.js'
import {
  derBitStr,
  derChildLi,
  derInt,
  derOctet,
  derOid,
  derRead,
  derSeq,
  derSet,
  derTag,
  derUtf8
} from '../src/der.js'
import { hmacHex, sha256B64u, sha256Hex } from '../src/hash.js'
import { MIN_PER_DAY, nowMin, renewAt } from '../src/time.js'

test('domain normalization and single-label matching', () => {
  expect(domainClean('  Example.ORG.. ')).toBe('example.org')
  expect(domainMatch('example.org', 'a.example.org')).toBe(true)
  expect(domainMatch('example.org', 'a.b.example.org')).toBe(false)
  expect(domainMatch('example.org', 'example.org.')).toBe(true)
  expect(domainMatch('', 'example.org')).toBe(false)
})

test('pagination forward and reverse validates inventory consistency', async () => {
  const rows = Array.from({ length: 5 }, (_, i) => [i + 1])
  const read = (page, size) => {
    const start = (page - 1) * size,
      slice = rows.slice(start, start + size)
    return [slice, rows.length]
  }
  const forward = []
  for await (const page of pages(read, 2)) forward.push(...page)
  expect(forward).toEqual(rows)
  const reverse = []
  for await (const page of pages(read, 2, true)) reverse.push(...page)
  // Reverse pagination reads the last page first, then descends to page 1.
  expect(reverse).toEqual([[5], [3], [4], [1], [2]])
  const broken = async (page, size) => [
    page === 2 ? [] : rows.slice(0, size),
    rows.length
  ]
  let failed = false
  try {
    for await (const page of pages(broken, 2)) void page
  } catch {
    failed = true
  }
  expect(failed).toBe(true)
})

test('time parsing honors explicit timezone and rejects impossible dates', () => {
  expect(expires('2027-03-21T00:00:00Z', 'Z')).toBe(Date.UTC(2027, 2, 21))
  expect(expires('2027-03-21 08:00:00', '+08:00')).toBe(
    Date.UTC(2027, 2, 21, 0)
  )
  expect(expires('2027-02-30T00:00:00Z', 'Z')).toBeNull()
  expect(expires('', 'Z')).toBeNull()
})

test('TXT formatting splits long values without losing quotes', () => {
  const value = 'a'.repeat(300),
    formatted = txtFormat(value)
  expect(formatted).toContain('"')
  expect(formatted.replaceAll('"', '').replaceAll(' ', '')).toBe(value)
  expect(txtFormat('"short"')).toBe('"short"')
})

test('encoding helpers and PEM/X509 certificate validity', async () => {
  expect(rfc3986("a b!'()*~")).toBe('a%20b%21%27%28%29%2A~')
  expect(hex(Uint8Array.of(0, 15, 255))).toBe('000fff')
  const bytes = Uint8Array.of(1, 2, 3, 250),
    encoded = b64uEncode(bytes)
  expect(encoded.includes('=')).toBe(false)
  expect([...b64uDecode(encoded)]).toEqual([...bytes])
  const pem = await read(import.meta.dirname + '/fixture/leaf.pem')
  expect(await certFingerprint(pem)).toBe(
    '518a77cbd2274e46bf478eda20a7d239b51dd795e267f7b55b6e16b04732a439'
  )
  expect(certValidity(pem)).toEqual([
    Date.UTC(2026, 11, 27, 15, 19, 9),
    Date.UTC(2036, 11, 24, 15, 19, 9)
  ])
})

test('DER encoding round-trips short and long lengths and integer padding', () => {
  const short_buf = derTag(0x04, Uint8Array.of(1, 2, 3))
  expect([...short_buf]).toEqual([0x04, 0x03, 1, 2, 3])
  expect(derRead(short_buf, 0)).toEqual([0x04, 2, 5, 5])
  const long_buf = derTag(0x04, new Uint8Array(200))
  expect([...long_buf.subarray(0, 3)]).toEqual([0x04, 0x81, 200])
  expect(derRead(long_buf, 0)).toEqual([0x04, 3, 203, 203])
  expect([...derInt(Uint8Array.of(0, 0, 0x7f))]).toEqual([0x02, 0x01, 0x7f])
  expect([...derInt(Uint8Array.of(0x80))]).toEqual([0x02, 0x02, 0x00, 0x80])
  expect([...derInt(Uint8Array.of(0))]).toEqual([0x02, 0x01, 0x00])
  expect(() => derRead(Uint8Array.of(0x04), 0)).toThrow('Truncated DER')
  expect(() => derRead(Uint8Array.of(0x04, 0x05, 0x00), 0)).toThrow(
    'Truncated DER'
  )
  expect(() => derRead(Uint8Array.of(0x04, 0x80), 0)).toThrow(
    'Invalid DER length'
  )
  expect(() => derRead(Uint8Array.of(0x04, 0x85, 1, 2), 0)).toThrow(
    'Invalid DER length'
  )
})

test('DER builders compose containers and reject inconsistent children', () => {
  const seq = derSeq([
      derInt(Uint8Array.of(7)),
      derSet([derUtf8('a'), derOctet(Uint8Array.of(1))]),
      derBitStr(Uint8Array.of(0xab)),
      derOid([0x55, 0x04, 0x03])
    ]),
    root = derRead(seq, 0)
  expect(root[0]).toBe(0x30)
  const child_li = derChildLi(seq, root[1], root[2])
  expect(child_li.map((node) => node[0])).toEqual([0x02, 0x31, 0x03, 0x06])
  expect([...seq.subarray(child_li[1][1], child_li[1][2])]).toEqual([
    0x0c, 0x01, 0x61, 0x04, 0x01, 0x01
  ])
  expect([...seq.subarray(child_li[2][1], child_li[2][2])]).toEqual([
    0x00, 0xab
  ])
  expect(() => derChildLi(seq, root[1], root[2] - 1)).toThrow(
    'Invalid DER children'
  )
})

test('hash and HMAC helpers match known SHA-256 vectors', async () => {
  expect(await sha256Hex('')).toBe(
    'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'
  )
  expect(await sha256Hex('abc')).toBe(
    'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'
  )
  expect(await sha256B64u('abc')).toBe(
    'ungWv48Bz-pBQUDeXa4iI7ADYaOWF3qctBD_YfIAFa0'
  )
  expect(await hmacHex('key', 'The quick brown fox jumps over the lazy dog')).toBe(
    'f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8'
  )
})

test('time helpers convert minutes and clamp renewal lead time', () => {
  expect(MIN_PER_DAY).toBe(1440)
  expect(nowMin(0)).toBe(0)
  expect(nowMin(59999)).toBe(0)
  expect(nowMin(60000)).toBe(1)
  expect(nowMin(1440 * 60000)).toBe(1440)
  expect(nowMin(Date.now())).toBeLessThanOrEqual(
    Math.floor(Date.now() / 60000)
  )
  const ninety = 90 * MIN_PER_DAY
  expect(renewAt(0, ninety)).toBe(ninety - Math.ceil(ninety / 10))
  expect(renewAt(0, 3 * MIN_PER_DAY)).toBe(2 * MIN_PER_DAY)
  const long = 400 * MIN_PER_DAY
  expect(renewAt(0, long)).toBe(long - 10 * MIN_PER_DAY)
})
