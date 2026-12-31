import { expect, test } from 'bun:test'
import { acs3Headers, acs3Body } from '../src/acs3.js'
import { hwSignHeaders } from '../src/huawei.js'
import {
  TC3_HEADER_THREE,
  TC3_HEADER_TWO,
  tc3Authorization
} from '../src/tc3.js'

test('ACS3 signing matches the reference vector', async () => {
  expect(
    acs3Body([
      ['b', '2'],
      ['a', '1']
    ])
  ).toBe('a=1&b=2')
  const headers = await acs3Headers(
    'ak',
    'sk',
    'cdn.aliyuncs.com',
    'Test',
    '2020-01-01',
    'a=1',
    new Date(1700000000000),
    'nonce',
    'POST',
    ''
  )
  const map = new Map(headers)
  expect(map.get('x-acs-content-sha256')).toBe(
    'c22fea5d7428e5cf47ef6354c97c9223c95d6dcdc3e0d2300ff79056b1ff3d85'
  )
  expect(map.get('authorization')).toBe(
    'ACS3-HMAC-SHA256 Credential=ak,SignedHeaders=content-type;host;x-acs-action;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce;x-acs-version,Signature=003cff75d8e046cb017883f4412b5c6bac64512814515538704c2c81b9b8bbf8'
  )
})

test('Huawei DNS signing matches the reference vector', async () => {
  const headers = await hwSignHeaders(
    'ak',
    'sk',
    'GET',
    'https://dns.myhuaweicloud.com/v2/zones?name=x',
    '',
    new Date(1700000000000)
  )
  const map = new Map(headers.map(([key, value]) => [key.toLowerCase(), value]))
  expect(map.get('x-sdk-date')).toBe('20231114T221320Z')
  expect(map.get('authorization')).toBe(
    'SDK-HMAC-SHA256 Access=ak, SignedHeaders=host;x-sdk-date, Signature=ad14199ffa34e56f6f0258af5c0c1954a6efd8a966e8cf70b9b35db25ff59cbc'
  )
})

test('Tencent TC3 signing matches the reference vector', async () => {
  const auth = await tc3Authorization(
    'id',
    'key',
    'teo',
    'DescribeZones',
    '{"Filters":[]}',
    1700000000,
    'teo.tencentcloudapi.com',
    'application/json; charset=utf-8',
    TC3_HEADER_TWO
  )
  expect(auth).toBe(
    'TC3-HMAC-SHA256 Credential=id/2023-11-14/teo/tc3_request, SignedHeaders=content-type;host, Signature=a997cbccc52dafdc83b2cc99fbce57bb450f96570052313b301e5d7c7b9c84af'
  )
})

test('Tencent TC3 signing covers the action header and rejects weak credentials', async () => {
  const auth = await tc3Authorization(
    'id',
    'key',
    'teo',
    'DescribeZones',
    '{"Filters":[]}',
    1700000000,
    'teo.tencentcloudapi.com',
    'application/json; charset=utf-8',
    TC3_HEADER_THREE
  )
  expect(auth).toBe(
    'TC3-HMAC-SHA256 Credential=id/2023-11-14/teo/tc3_request, SignedHeaders=content-type;host;x-tc-action, Signature=f5d57a428bd609d69f7848fb6c491a27212be71dc414cf9b4b27054896fce8d0'
  )
  const cases = [
    [
      '',
      'key',
      'teo',
      'DescribeZones',
      '{}',
      1700000000,
      'teo.tencentcloudapi.com'
    ],
    [
      'id',
      '',
      'teo',
      'DescribeZones',
      '{}',
      1700000000,
      'teo.tencentcloudapi.com'
    ],
    [
      'id',
      'key',
      '',
      'DescribeZones',
      '{}',
      1700000000,
      'teo.tencentcloudapi.com'
    ],
    ['id', 'key', 'teo', 'DescribeZones', '{}', 1700000000, '']
  ]
  for (const item of cases)
    await expect(tc3Authorization(...item)).rejects.toThrow(
      'Missing Tencent Cloud credentials'
    )
})
