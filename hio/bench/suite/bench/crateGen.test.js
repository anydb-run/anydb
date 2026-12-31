// Self-check of the crate scene filter: a fragment must carry only the scenes
// of its own crate, stay a valid GFM snippet for mdt, and report a crate with
// no competitor as a baseline instead of inventing a speedup.

import { expect, test } from 'bun:test'
import { mkdir, mkdtemp, rm, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  CRATE_LI,
  crateGen,
  crateMd,
  cratePairLi,
  crateXmlLi,
  rivalFamily,
  rivalGainLi
} from './crateGen.js'

const profile = {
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
    max_blocking: 1
  },
  latency = { ...profile, preset: 'latency', sq_cap: 128 },
  row = (scene, imp, ns_med, row_profile = profile) => ({
    id: scene + '/' + imp,
    scene,
    imp,
    work: 'op',
    ns_med,
    meta: { direct: false, thread: 1, profile: row_profile }
  }),
  report = (row_li) => ({
    meta: { os: 'linux', arch: 'x86_64', cpu: 8 },
    parity: 'p',
    row_li
  }),
  crateOf = (file) => CRATE_LI.find((crate) => crate.file === file),
  pair_li = [
    [
      'host_a',
      report([
        row('buf/clone_handle', 'hio-local', 10),
        row('buf/clone_handle', 'bytes', 60),
        row('buf/split_view', 'hio-local', 5),
        row('buf/split_view', 'bytes', 20),
        row('buf/fill', 'hio-local', 50),
        row('buf/fill', 'vec', 40),
        row('buf/pool_64b', 'hio-pool', 30),
        row('chan/spsc_b100', 'hio-chan', 10),
        row('chan/spsc_b100', 'crossfire', 20),
        row('spawn/done', 'hio', 10),
        row('spawn/done', 'tokio', 50),
        row('timer/fire_batch', 'hio', 10),
        row('timer/fire_batch', 'tokio', 40),
        row('mock/wake_storm', 'mock', 5)
      ])
    ],
    [
      'host_b',
      report([
        row('chan/mpsc_b100', 'hio-chan', 10),
        row('chan/mpsc_b100', 'crossfire', 20),
        row('spawn/yield_rt', 'hio', 10),
        row('spawn/yield_rt', 'tokio', 100)
      ])
    ]
  ],
  sceneLi = (pair) =>
    pair.flatMap(([, { row_li }]) => row_li.map(({ scene }) => scene)),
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

test('a crate keeps only its own scene prefixes', () => {
  const pair = cratePairLi(pair_li, crateOf('kernel/buf'))
  expect(pair.map(([host]) => host)).toEqual(['host_a'])
  expect(sceneLi(pair).every((scene) => scene.startsWith('buf/'))).toBe(true)
  expect(sceneLi(pair)).toHaveLength(7)
})

test('exec owns spawn and timer without taking chan scenes', () => {
  const pair = cratePairLi(pair_li, crateOf('kernel/exec')),
    scene_li = [...new Set(sceneLi(pair))].sort()
  expect(pair.map(([host]) => host)).toEqual(['host_a', 'host_b'])
  expect(scene_li).toEqual(['spawn/done', 'spawn/yield_rt', 'timer/fire_batch'])
})

test('rival flavors merge into their family', () => {
  const family_of = (imp_li, family) => {
    for (const imp of imp_li) expect(rivalFamily(imp)).toBe(family)
  }
  family_of(
    [
      'tokio',
      'tokio-ct',
      'tokio-mt',
      'tokio-rustls',
      'tokio-udp',
      'tokio-table'
    ],
    'tokio'
  )
  family_of(['crossbeam', 'crossbeam-seg'], 'crossbeam')
  family_of(['crossfire', 'crossfire-inline'], 'crossfire')
  family_of(['hyper-ct', 'hyper-mt'], 'hyper')
  // Single-name rivals keep their own label.
  for (const imp of ['bytes', 'vec', 'smol', 'monoio', 'compio', 'std']) {
    expect(rivalFamily(imp)).toBe(imp)
  }
})

test('the rival summary splits multi-host winners and merges families', () => {
  const rival_li = rivalGainLi([
    { scene: 'net/a', gain: 2, rival_imp: 'tokio/smol' },
    { scene: 'net/b', gain: 8, rival_imp: 'tokio-ct' },
    { scene: 'net/c', gain: 0.5, rival_imp: 'tokio-mt/smol' }
  ])
  // tokio wins all three scenes: ∛(2 × 8 × 0.5) = 2. smol wins two: √(2 × 0.5) = 1.
  expect(rival_li).toEqual([
    ['tokio', 3, 2],
    ['smol', 2, 1]
  ])
})

test('each fairness group credits only the rival that won it', () => {
  // One scene, two groups with different winners: neither family inherits the
  // other group's ratio, and the scene is still counted once per family.
  const rival_li = rivalGainLi([
    { scene: 'net/x', gain: 2, rival_imp: 'tokio' },
    { scene: 'net/x', gain: 8, rival_imp: 'smol' }
  ])
  expect(rival_li.map(([family, scene_cnt]) => [family, scene_cnt])).toEqual([
    ['smol', 1],
    ['tokio', 1]
  ])
  expect(rival_li[0][2]).toBeCloseTo(8)
  expect(rival_li[1][2]).toBeCloseTo(2)
})

test('the fragment leads with the geometric mean and one row per rival', () => {
  const [overview, detail] = crateMd(crateOf('kernel/buf'), pair_li),
    line_li = overview.split('\n')
  expect(line_li[0]).toBe('hio_buf 覆盖 3 个可对比场景，几何平均加速比 ×2.7。')
  expect(overview).toContain('| 竞品 | 场景数 | 几何平均加速比 |')
  expect(overview).toContain('| bytes | 2 | 4.9 |')
  expect(overview).toContain('| vec | 1 | 0.8 |')
  expect(overview).toContain('> 大于 1 表示 hio 更快。')
  expect(line_li.indexOf('| bytes | 2 | 4.9 |')).toBeLessThan(
    line_li.indexOf('| vec | 1 | 0.8 |')
  )
  expect(overview).not.toContain('领先')
  expect(overview).not.toContain('落后')
  expect(overview).not.toContain('chan/')
  expect(overview).not.toContain('spawn/')
  expect(detail).not.toContain('chan/')
  expect(detail).not.toContain('spawn/')
})

test('a crate with several rivals embeds the uploaded chart before the table', () => {
  const url = 'https://example.test/buf.svg',
    [overview, detail] = crateMd(crateOf('kernel/buf'), pair_li, url)
  expect(overview).toContain(`![hio_buf 相对各竞品的几何平均加速比](${url})`)
  expect(overview.indexOf('![')).toBeLessThan(overview.indexOf('| 竞品'))
  expect(detail).toContain('### Linux x86_64')
})

test('a crate with one rival skips the chart', () => {
  const [overview] = crateMd(
    crateOf('kernel/exec'),
    pair_li,
    'https://example.test/exec.svg'
  )
  expect(overview).not.toContain('![')
  expect(overview).toContain('| tokio | 3 | 5.8 |')
})

test('a scene measured in several fairness groups counts once', () => {
  const pair = [
      [
        'host_a',
        report([
          row('buf/clone_handle', 'hio-local', 10),
          row('buf/clone_handle', 'bytes', 60),
          row('buf/clone_handle', 'hio-local', 10, latency),
          row('buf/clone_handle', 'bytes', 40, latency),
          row('buf/split_view', 'hio-local', 5),
          row('buf/split_view', 'bytes', 10)
        ])
      ]
    ],
    [overview] = crateMd(crateOf('kernel/buf'), pair),
    lead = overview.split('\n')[0]
  // ×6 and ×4 share one scene and merge to √24, while split_view is ×2. Both
  // the lead and the rival table average the two scene-level gains, so they
  // agree on ×3.1 instead of weighting clone_handle twice.
  expect(lead).toBe('hio_buf 覆盖 2 个可对比场景，几何平均加速比 ×3.1。')
  expect(overview).toContain('| bytes | 2 | 3.1 |')
})

test('fragment headings stay below the README chapter', () => {
  const [overview, detail] = crateMd(crateOf('kernel/exec'), pair_li)
  expect(overview).not.toMatch(/^#{1,2} /m)
  expect(detail).not.toMatch(/^#{1,2} /m)
  expect(detail).toMatch(/^### Linux x86_64$/m)
  expect(detail).toMatch(/^#### Linux x86_64 · 8 核$/m)
  gfmColumnCheck(overview)
  gfmColumnCheck(detail)
})

test('a crate without a competitor is reported as a baseline', () => {
  const [overview, detail] = crateMd(crateOf('kernel/mock'), pair_li)
  expect(overview).toContain('没有外部竞品')
  expect(overview).not.toContain('加速比')
  expect(overview).not.toContain('几何平均')
  expect(detail).toContain('| 场景 | 实现 | 中位耗时 |')
  expect(detail).toContain('| mock/wake_storm | mock | 5 |')
  expect(detail).not.toContain('加速比')
  expect(detail).not.toContain('几何平均')
  gfmColumnCheck(overview)
  gfmColumnCheck(detail)
})

test('an offline render keeps the cached chart link', async () => {
  const root_dir = await mkdtemp(join(tmpdir(), 'hio-crate-')),
    crate_dir = join(root_dir, 'kernel', 'buf', 'i18n', 'zh'),
    buf_md = join(crate_dir, 'bench.md'),
    old_url = 'https://example.test/cached-buf.svg'
  await mkdir(crate_dir, { recursive: true })
  await Bun.write(buf_md, `![hio_buf 相对各竞品的几何平均加速比](${old_url})\n`)
  // Without a URL function the render is offline: the previous link survives.
  await crateGen(root_dir, pair_li)
  expect(await Bun.file(buf_md).text()).toContain(old_url)
  // A URL function replaces it after an upload.
  const new_url = 'https://example.test/fresh-buf.svg'
  await crateGen(root_dir, pair_li, () => new_url)
  expect(await Bun.file(buf_md).text()).toContain(new_url)
  await rm(root_dir, { recursive: true, force: true })
})

test('crate prefixes are unique and claim every scene once', () => {
  const prefix_li = CRATE_LI.flatMap((crate) => crate.prefix_li)
  expect(new Set(prefix_li).size).toBe(prefix_li.length)
  for (const scene of new Set(sceneLi(pair_li))) {
    expect(
      CRATE_LI.filter((crate) =>
        crate.prefix_li.some((prefix) => scene.startsWith(prefix))
      )
    ).toHaveLength(1)
  }
})

test('crateGen writes one fragment per crate', async () => {
  const root_dir = await mkdtemp(join(tmpdir(), 'hio-crate-')),
    xml_li = crateXmlLi(pair_li)
  await crateGen(root_dir, pair_li)
  // Only hio_buf races two rival families in this fixture; a single rival
  // would produce a one-bar chart with nothing to compare.
  expect(xml_li.map(({ crate }) => crate.file)).toEqual(['kernel/buf'])
  expect(xml_li[0].xml).toStartWith('<svg')
  expect(
    await Bun.file(
      join(root_dir, 'kernel', 'slab', 'i18n', 'zh', 'bench.md')
    ).text()
  ).toContain('没有采集到相关场景')
  expect(
    await Bun.file(
      join(root_dir, 'kernel', 'slab', 'i18n', 'zh', 'bench', 'detail.md')
    ).text()
  ).toBe('')
  // Each fragment must land under its real workspace-relative crate directory,
  // so a stale flat path cannot silently pass by matching a top-level readdir.
  for (const crate of CRATE_LI) {
    expect(
      (await stat(join(root_dir, crate.file, 'i18n', 'zh'))).isDirectory()
    ).toBe(true)
    gfmColumnCheck(
      await Bun.file(
        join(root_dir, crate.file, 'i18n', 'zh', 'bench.md')
      ).text()
    )
    gfmColumnCheck(
      await Bun.file(
        join(root_dir, crate.file, 'i18n', 'zh', 'bench', 'detail.md')
      ).text()
    )
  }
  await rm(root_dir, { recursive: true, force: true })
})
