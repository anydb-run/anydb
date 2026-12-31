import { mkdir, mkdtemp, rm, utimes } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { expect, test } from 'bun:test'

import {
  MODE_ALL,
  MODE_HOST,
  MODE_LOCAL,
  MODE_RENDER,
  cliParse,
  hostName,
  linuxNoMusl,
  parityGuard,
  routeGroupLi,
  routeSpecLi,
  routeText,
  staleStageClean
} from './bench.js'

const hostRow = (name, parity, os = 'linux', arch = 'x86_64') => [
    name,
    { parity, meta: { os, arch, cpu: 8 }, row_li: [] }
  ],
  hostEntry = (name, distro, tag_li, env = {}, ssh = name) => ({
    name,
    distro,
    ssh,
    is_local: false,
    build: true,
    target: '',
    env,
    pin: '',
    tag_li
  }),
  routeEntry = (
    run_host,
    build_host,
    target,
    same_host,
    env = {},
    pin = ''
  ) => ({
    run_host,
    build_host,
    target,
    same_host,
    env,
    pin,
    fixture_li: []
  }),
  // A fleet mirroring the real config: one fused ARM builder (`n1`) also builds
  // for `6t`, and the Windows `winyx-arm` alias shares the `winyx` host.
  fleetRoute = () => {
    const local = hostEntry('local', 'macos', ['arm64']),
      n1 = hostEntry('n1', 'ubuntu', ['arm64']),
      six_t = hostEntry('6t', 'nixos', ['arm64', 'android']),
      c2 = hostEntry('c2', 'ubuntu', ['x86_64']),
      sea = hostEntry('sea', 'macos', ['arm64']),
      winyx = hostEntry('winyx', 'windows', []),
      winyx_arm = hostEntry('winyx-arm', 'windows', [], {}, 'winyx'),
      warm = hostEntry('warm', 'windows', ['arm64'])
    return {
      local: routeEntry(local, local, '', true),
      n1: routeEntry(n1, n1, '', true),
      six_t: routeEntry(six_t, n1, 'aarch64-unknown-linux-gnu', false),
      c2: routeEntry(c2, c2, '', true),
      sea: routeEntry(sea, sea, '', true),
      winyx: routeEntry(winyx, winyx, '', true),
      warm: routeEntry(warm, winyx_arm, 'aarch64-pc-windows-msvc', false)
    }
  }

test('cliParse supports all, local, host, render, and offline across modes', () => {
  expect(cliParse([])).toEqual({
    mode: MODE_ALL,
    route_arg_li: [],
    local_name: '',
    offline: false,
    timeout_sec: 1800
  })
  expect(cliParse(['--all', '--offline'])).toEqual({
    mode: MODE_ALL,
    route_arg_li: [],
    local_name: '',
    offline: true,
    timeout_sec: 1800
  })
  expect(cliParse(['--local'])).toEqual({
    mode: MODE_LOCAL,
    route_arg_li: [],
    local_name: 'local',
    offline: false,
    timeout_sec: 1800
  })
  expect(cliParse(['--local', 'c1', '--offline'])).toEqual({
    mode: MODE_LOCAL,
    route_arg_li: [],
    local_name: 'c1',
    offline: true,
    timeout_sec: 1800
  })
  expect(
    cliParse(['--local', '--name', 'c1', '--offline', '--timeout', '600'])
  ).toEqual({
    mode: MODE_LOCAL,
    route_arg_li: [],
    local_name: 'c1',
    offline: true,
    timeout_sec: 600
  })
  expect(cliParse(['--host', 'n1, sea', '--offline'])).toEqual({
    mode: MODE_HOST,
    route_arg_li: ['n1', 'sea'],
    local_name: '',
    offline: true,
    timeout_sec: 1800
  })
  expect(cliParse(['--render', '--offline'])).toEqual({
    mode: MODE_RENDER,
    route_arg_li: [],
    local_name: '',
    offline: true,
    timeout_sec: 1800
  })
})

test('cliParse rejects invalid combinations and unsafe names', () => {
  expect(() => cliParse(['--timeout', '0'])).toThrow()
  expect(() => cliParse(['--name', 'c1'])).toThrow()
  expect(() => cliParse(['--local', '../bad'])).toThrow()
  expect(() => cliParse(['--local', '.hidden'])).toThrow()
  expect(() => cliParse(['--host', ','])).toThrow()
  expect(() => cliParse(['--bogus'])).toThrow()
})

test('linuxNoMusl and routeText disable musl on Linux routes', () => {
  expect(linuxNoMusl('x86_64-unknown-linux-musl', true)).toBe('')
  expect(linuxNoMusl('aarch64-unknown-linux-musl', false)).toBe(
    'aarch64-unknown-linux-gnu'
  )
  expect(linuxNoMusl('aarch64-apple-darwin', true)).toBe('aarch64-apple-darwin')
  expect(
    routeText({
      run_host: { name: 'c1' },
      build_host: { name: 'c1' },
      target: 'x86_64-unknown-linux-musl',
      same_host: true
    })
  ).toBe('c1')
  expect(
    routeText({
      run_host: { name: 'n1' },
      build_host: { name: 'c1' },
      target: 'aarch64-unknown-linux-musl',
      same_host: false
    })
  ).toBe('n1@c1:aarch64-unknown-linux-gnu')
  expect(hostName('n1@c1:aarch64-unknown-linux-gnu')).toBe('n1')
})

test('parityGuard warns on stale unrelated caches in partial runs and rejects mismatched active runs', () => {
  const mixed_li = [hostRow('c1', 'new_hash'), hostRow('c2', 'old_hash')]
  expect(() => parityGuard(mixed_li, true, ['c1'])).not.toThrow()
  expect(() => parityGuard(mixed_li, false, ['c1', 'c2'])).toThrow()
  expect(() => parityGuard(mixed_li, true, ['c1', 'c2'])).toThrow()
})

test('same_host routes adopt a sibling native gnu target so the build host compiles once', () => {
  const n1 = hostEntry('n1', 'ubuntu', ['arm64'], {
      RUSTUP_HOME: '/opt/rust'
    }),
    six_t = hostEntry('6t', 'nixos', ['arm64', 'android']),
    spec_li = routeSpecLi([
      routeEntry(n1, n1, '', true),
      routeEntry(six_t, n1, 'aarch64-unknown-linux-gnu', false)
    ])
  expect(spec_li[0]).toEqual({
    run: 'n1',
    build: 'n1',
    target: 'aarch64-unknown-linux-gnu',
    env: {}
  })
  expect(spec_li[1]).toEqual({
    run: '6t',
    build: 'n1',
    target: 'aarch64-unknown-linux-gnu',
    env: {}
  })
  expect(spec_li[0].target).toBe(spec_li[1].target)
})

test('same_host routes keep their target when no native sibling route exists', () => {
  const n1 = hostEntry('n1', 'ubuntu', ['arm64']),
    spec_li = routeSpecLi([routeEntry(n1, n1, '', true)])
  expect(spec_li[0].target).toBe('')
})

test('Windows alias build hosts stay separate so the primary route stays fused', () => {
  const winyx = hostEntry('winyx', 'windows', [], {
      CC_PREFER_CLANG_CL_OVER_MSVC: '1'
    }),
    winyx_arm = hostEntry(
      'winyx-arm',
      'windows',
      [],
      {
        LIB: 'C:/xwin-aarch64/crt/lib/arm64',
        INCLUDE: 'C:/xwin-aarch64/crt/include'
      },
      'winyx'
    ),
    warm = hostEntry('warm', 'windows', ['arm64']),
    spec_li = routeSpecLi([
      routeEntry(winyx, winyx, '', true),
      routeEntry(
        warm,
        winyx_arm,
        'aarch64-pc-windows-msvc',
        false,
        {},
        'taskset -c 2'
      )
    ])
  // `winyx` must keep building on itself (`is_fused_single`) instead of handing
  // off to `winyx-arm`, whose build path breaks on native Windows Bun.
  expect(spec_li[0]).toEqual({
    run: 'winyx',
    build: 'winyx',
    target: '',
    env: {}
  })
  expect(spec_li[1]).toEqual({
    run: 'warm',
    build: 'winyx-arm',
    target: 'aarch64-pc-windows-msvc',
    env: {},
    pin: 'taskset -c 2'
  })
  expect(spec_li[1].build).not.toBe(spec_li[0].build)
})

test('POSIX alias build hosts fold into the primary host without leaking env', () => {
  const n1 = hostEntry('n1', 'ubuntu', ['arm64'], {
      RUSTUP_HOME: '/opt/rust'
    }),
    n1_arm = hostEntry(
      'n1-arm',
      'ubuntu',
      ['arm64'],
      { LIB: '/opt/cross/lib' },
      'n1'
    ),
    sea = hostEntry('sea', 'macos', ['arm64']),
    spec_li = routeSpecLi([
      routeEntry(n1, n1, '', true),
      routeEntry(
        sea,
        n1_arm,
        'aarch64-unknown-linux-gnu',
        false,
        {},
        'taskset -c 2'
      )
    ])
  expect(spec_li[0]).toEqual({
    run: 'n1',
    build: 'n1',
    target: '',
    env: {}
  })
  expect(spec_li[1]).toEqual({
    run: 'sea',
    build: 'n1',
    target: 'aarch64-unknown-linux-gnu',
    env: { LIB: '/opt/cross/lib' },
    pin: 'taskset -c 2'
  })
  expect(spec_li[0].env).not.toHaveProperty('LIB')
})

test('routeGroupLi groups routes by shared physical host', () => {
  const route = fleetRoute(),
    group_li = routeGroupLi([
      route.local,
      route.n1,
      route.c2,
      route.sea,
      route.winyx,
      route.warm,
      route.six_t
    ])
  expect(group_li.map((group) => group.map(({ run }) => run))).toEqual([
    ['local'],
    ['n1', '6t'],
    ['c2'],
    ['sea'],
    ['winyx', 'warm']
  ])
  // `n1` and `6t` share one unified aarch64 gnu build.
  expect(group_li[1].map(({ build, target }) => [build, target])).toEqual([
    ['n1', 'aarch64-unknown-linux-gnu'],
    ['n1', 'aarch64-unknown-linux-gnu']
  ])
  // `winyx` stays fused while `warm` builds on the `winyx-arm` alias.
  expect(
    group_li[4].map(({ run, build, target }) => [run, build, target])
  ).toEqual([
    ['winyx', 'winyx', ''],
    ['warm', 'winyx-arm', 'aarch64-pc-windows-msvc']
  ])
})

test('routeGroupLi isolates independent hosts so one failure cannot abort siblings', () => {
  const route = fleetRoute()
  expect(
    routeGroupLi([
      route.n1,
      route.c2,
      route.sea,
      route.winyx,
      route.warm,
      route.six_t
    ]).map((group) => group.map(({ run }) => run))
  ).toEqual([['n1', '6t'], ['c2'], ['sea'], ['winyx', 'warm']])
  expect(
    routeGroupLi([route.local, route.c2, route.sea]).map((group) =>
      group.map(({ run }) => run)
    )
  ).toEqual([['local'], ['c2'], ['sea']])
})

test('staleStageClean promotes newer orphan results and keeps live runs', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hio-bench-')),
    data_dir = join(root, 'data'),
    payload = {
      parity: 'new',
      meta: { os: 'linux', arch: 'aarch64' },
      row_li: []
    },
    dead_dir = join(data_dir, '.run-dead'),
    esrch_dir = join(data_dir, '.run-esrch'),
    live_dir = join(data_dir, '.run-live')
  await mkdir(data_dir)
  await mkdir(dead_dir)
  await mkdir(esrch_dir)
  await mkdir(live_dir)
  await Bun.write(join(esrch_dir, '.pid'), '2147483647')
  await Bun.write(join(esrch_dir, 'winyx.json'), JSON.stringify(payload))
  await Bun.write(
    join(data_dir, 'n1.json'),
    JSON.stringify({ ...payload, parity: 'old' })
  )
  await utimes(join(data_dir, 'n1.json'), new Date(0), new Date(0))
  await Bun.write(join(dead_dir, 'n1.json'), JSON.stringify(payload))
  await Bun.write(join(dead_dir, '6t.json'), JSON.stringify(payload))
  await Bun.write(join(dead_dir, '.pid'), '')
  await Bun.write(
    join(data_dir, 'c1.json'),
    JSON.stringify({ ...payload, parity: 'newer' })
  )
  await utimes(
    join(data_dir, 'c1.json'),
    new Date(Date.now() + 60_000),
    new Date(Date.now() + 60_000)
  )
  await Bun.write(join(dead_dir, 'c1.json'), JSON.stringify(payload))
  await Bun.write(join(live_dir, 'sea.json'), JSON.stringify(payload))
  await Bun.write(join(live_dir, '.pid'), String(process.pid))

  const promoted_li = await staleStageClean(data_dir)
  expect(promoted_li.sort()).toEqual(['6t', 'n1', 'winyx'])
  expect(await Bun.file(join(data_dir, 'winyx.json')).json()).toEqual(payload)
  expect(await Bun.file(join(esrch_dir, '.pid')).exists()).toBe(false)
  expect(await Bun.file(join(data_dir, 'n1.json')).json()).toEqual(payload)
  expect(await Bun.file(join(data_dir, '6t.json')).json()).toEqual(payload)
  expect(await Bun.file(join(data_dir, 'c1.json')).json()).toEqual({
    ...payload,
    parity: 'newer'
  })
  expect(await Bun.file(join(data_dir, 'sea.json')).exists()).toBe(false)
  expect(await Bun.file(join(dead_dir, '.pid')).exists()).toBe(false)
  expect(await Bun.file(join(live_dir, '.pid')).exists()).toBe(true)
  await rm(root, { recursive: true, force: true })
})
