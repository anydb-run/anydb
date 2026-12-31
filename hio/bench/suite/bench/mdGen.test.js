// Self-check of the mdGen fairness key: rows measured under different hardware
// profiles must never share one average, and the generated tables must stay
// valid GFM.

import { expect, test } from 'bun:test'

import {
  categoryLi,
  defaultProfileKey,
  detailMd,
  escXml,
  gainDetailLi,
  intentKey,
  metaKey,
  overallGain,
  overviewMd,
  profileKey,
  speedupLi,
  thrText
} from './mdGen.js'

const profile = (over) => ({
    preset: 'balanced',
    page_byte: 4096,
    poll_mode: 'interrupt',
    poll_us: 0,
    net_busy_poll_us: 0,
    napi: false,
    cap_sqpoll: false,
    cap_iopoll: false,
    cap_napi: false,
    sq_cap: 64,
    max_blocking: 1,
    ...over
  }),
  row = (imp, ns_med, over = {}) => ({
    id: 'net/probe/' + imp,
    scene: 'net/probe',
    imp,
    ns_med,
    meta: { direct: false, thread: 1, ...over }
  }),
  report = (row_li, meta = { os: 'linux', arch: 'x86_64', cpu: 8 }) => ({
    meta,
    parity: 'p',
    row_li
  }),
  base = profile({}),
  latency = profile({
    preset: 'latency',
    poll_mode: 'busy_poll',
    poll_us: 50,
    sq_cap: 128
  }),
  napi = profile({ napi: true, net_busy_poll_us: 50, cap_napi: true }),
  // Every row of one GFM table must carry the same number of cells as its
  // header.
  gfmColumnCheck = (md) => {
    const line_li = md.split('\n'),
      table_li = []
    let table_line_li = []
    for (const line of line_li) {
      if (line.startsWith('|')) table_line_li.push(line)
      else if (table_line_li.length) {
        table_li.push(table_line_li)
        table_line_li = []
      }
    }
    if (table_line_li.length) table_li.push(table_line_li)
    for (const table of table_li) {
      const head_cnt = table[0].split('|').length - 2
      for (const line of table) {
        expect(line.split('|').length - 2).toBe(head_cnt)
      }
    }
  }

test('profile dimensions make the group key differ', () => {
  expect(profileKey(base)).not.toBe(profileKey(latency))
  expect(profileKey(base)).not.toBe(profileKey(napi))
  expect(profileKey(base)).not.toBe(profileKey(profile({ page_byte: 16384 })))
})

test('a rival without a profile joins the default profile group', () => {
  const default_key = profileKey(base)
  expect(metaKey(row('tokio', 20), default_key)).toBe(
    metaKey(row('hio', 10, { profile: base }), default_key)
  )
})

test('speedup never averages rows from different profiles', () => {
  // A naive key would pick hio-napi as the fastest hio row and report 5x. The
  // profile-aware key keeps the explicit rows in their own groups and reports
  // the default hio row against the rival, 2x.
  const rep = report([
      row('hio', 10, { profile: base }),
      row('tokio', 20),
      row('hio-latency', 5, { profile: latency }),
      row('hio-napi', 4, { profile: napi })
    ]),
    [entry] = speedupLi([['local', rep]])
  expect(entry[0]).toBe('net/probe')
  expect(entry[2]).toBeCloseTo(2)
})

test('skipped rows never enter a comparison group', () => {
  expect(
    metaKey(row('hio-napi', 0, { skip_reason: 'Cap.napi unavailable' }))
  ).toBe('')
})

test('cached rows without meta keep the legacy group', () => {
  const old_hio = {
      id: 'net/probe/hio',
      scene: 'net/probe',
      imp: 'hio',
      ns_med: 10
    },
    old_rival = {
      id: 'net/probe/tokio',
      scene: 'net/probe',
      imp: 'tokio',
      ns_med: 20
    },
    [entry] = speedupLi([['old', report([old_hio, old_rival])]])
  expect(metaKey(old_hio)).toBe('legacy')
  expect(entry[2]).toBeCloseTo(2)
})

test('a meta record without profile joins the scene default profile', () => {
  const rep = report([row('hio', 10, { profile: base }), row('tokio', 20)])
  expect(defaultProfileKey(rep, 'net/probe')).toBe(profileKey(base))
  expect(metaKey(rep.row_li[1], defaultProfileKey(rep, 'net/probe'))).toBe(
    metaKey(rep.row_li[0], profileKey(base))
  )
})

test('a skipped default hio row falls back to the legacy profile', () => {
  const rep = report([
      row('hio', 0, { skip_reason: 'runtime unavailable' }),
      row('hio-latency', 5, { profile: latency })
    ]),
    default_key = defaultProfileKey(rep, 'net/probe')
  expect(default_key).toBe('legacy')
  expect(metaKey(rep.row_li[0], default_key)).toBe('')
})

test('intent key ignores per-host page and ring geometry', () => {
  const a = profile({ page_byte: 4096, sq_cap: 64, max_blocking: 1 }),
    b = profile({ page_byte: 16384, sq_cap: 256, max_blocking: 8 }),
    row_a = row('hio', 10, { profile: a }),
    row_b = row('tokio', 20)
  expect(intentKey(row_a)).toBe(intentKey(row_b, profileKey(b)))
})

test('speedup aggregates one scene across hosts with different geometry', () => {
  const local = report([
      row('hio', 10, { profile: profile({ page_byte: 4096, sq_cap: 64 }) }),
      row('tokio', 20)
    ]),
    remote = report(
      [
        row('hio', 5, { profile: profile({ page_byte: 16384, sq_cap: 256 }) }),
        row('tokio', 20)
      ],
      { os: 'linux', arch: 'aarch64', cpu: 6 }
    ),
    [entry] = speedupLi([
      ['local', local],
      ['remote', remote]
    ])
  expect(entry[0]).toBe('net/probe')
  // Geometric mean of 2x on local and 4x on remote.
  expect(entry[2]).toBeCloseTo(Math.sqrt(8))
})

test('gain detail keeps the winner names and the geometric mean times', () => {
  const rep = report([
      row('hio', 10, { profile: base }),
      row('tokio', 20),
      row('hio-latency', 5, { profile: latency })
    ]),
    [entry] = gainDetailLi([['local', rep]])
  expect(entry.scene).toBe('net/probe')
  expect(entry.hio_imp).toBe('hio')
  expect(entry.rival_imp).toBe('tokio')
  expect(entry.hio_ns).toBeCloseTo(10)
  expect(entry.rival_ns).toBeCloseTo(20)
  expect(entry.host_cnt).toBe(1)
  expect(entry.gain).toBeCloseTo(2)
})

test('category means weight every scene once and the overall mean spans all', () => {
  const detail_li = [
      { scene: 'chan/a', gain: 4 },
      { scene: 'chan/b', gain: 1 },
      { scene: 'fs/a', gain: 2 }
    ],
    [head, ...rest_li] = categoryLi(detail_li)
  expect(head[0]).toBe('chan')
  expect(head[1]).toBe(2)
  expect(head[2]).toBeCloseTo(2)
  expect(rest_li[0][0]).toBe('fs')
  expect(overallGain(detail_li)).toBeCloseTo(2)
})

test('a single-host overview names the measured host and the overall gain', () => {
  const rep = report([row('hio', 10, { profile: base }), row('tokio', 20)], {
      os: 'macos',
      arch: 'aarch64',
      cpu: 12
    }),
    md = overviewMd([['local', rep]], '')
  expect(md).toContain('macOS aarch64 · 12 核真机原生编译评测')
  expect(md).toContain('| 全部 | 1 | 2 |')
  expect(md).toContain('| net/probe |')
})

test('the overview splits platforms by os and architecture', () => {
  const linux_x64 = report([row('hio', 10), row('tokio', 20)]),
    linux_arm = report([row('hio', 20), row('tokio', 20)], {
      os: 'linux',
      arch: 'aarch64',
      cpu: 6
    }),
    mac_arm = report([row('hio', 5), row('tokio', 20)], {
      os: 'macos',
      arch: 'aarch64',
      cpu: 12
    }),
    md = overviewMd(
      [
        ['c1', linux_x64],
        ['n1', linux_arm],
        ['m2', mac_arm]
      ],
      ''
    )
  expect(md).toContain('#### Linux x86_64（1 台主机）')
  expect(md).toContain('#### Linux aarch64（1 台主机）')
  expect(md).toContain('#### macOS aarch64（1 台主机）')
})

test('the generated markdown keeps every GFM table rectangular', () => {
  const rep = report([row('hio', 10), row('tokio', 20)], {
      os: 'linux',
      arch: 'x86_64',
      cpu: 8
    }),
    pair_li = [['local', rep]],
    md = overviewMd(pair_li, '') + '\n' + detailMd(pair_li, '')
  gfmColumnCheck(md)
})

test('the detail lists only the fastest hio row and the best rival per scene', () => {
  const rep = report([
      row('hio', 10, { profile: base }),
      row('hio-slow', 30, { profile: base }),
      row('tokio', 20),
      row('smol', 40),
      {
        id: 'net/skip/hio',
        scene: 'net/skip',
        imp: 'hio',
        ns_med: 0,
        meta: { skip_reason: 'unavailable' }
      }
    ]),
    md = detailMd([['local', rep]], '')
  expect(md).toContain('### Linux x86_64')
  expect(md).toContain('#### Linux x86_64 · 8 核')
  expect(md).toContain('| net/probe | hio | 10 | tokio | 20 | 2 |')
  // The slow twin and the skipped-only scene never reach the detail table.
  expect(md).not.toContain('hio-slow')
  expect(md).not.toContain('net/skip')
})

test('svg text escapes markup characters', () => {
  expect(escXml('a<b>&\'"')).toBe('a&lt;b&gt;&amp;&apos;&quot;')
})

test('a message row never reports a byte rate', () => {
  expect(thrText({ work: 'msg', thr_s: 2.5e6 })).toBe('2.5 M msg/s')
  expect(thrText({ work: 'byte', thr_s: 2.5e9 })).toBe('2.5 GB/s')
  expect(thrText({ work: 'op', thr_s: 0 })).toBe('-')
})
