// Regression tests for the baseline update path of `tool/insGuard.js`.
//
// The guard spawns `tool/insBench.js` for every protected row. Those tests
// replace it through `INS_GUARD_BENCH` with a stub that returns controlled rows
// or fails on request, so the merge/validation logic is exercised without a
// Linux host and without building the bench example.

import { afterAll, expect, test } from 'bun:test'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { cpus, hostname, tmpdir } from 'node:os'
import { join } from 'node:path'
import { ROOT } from './lib/base/const.js'

const GUARD = join(ROOT, 'tool', 'insGuard.js'),
  CPU_MODEL = cpus()[0]?.model ?? 'unknown',
  HOST = {
    key:
      hostname() +
      '|' +
      process.platform +
      '/' +
      process.arch +
      '|' +
      CPU_MODEL,
    host: hostname(),
    os: process.platform,
    arch: process.arch,
    cpu_model: CPU_MODEL
  },
  MPMC4 = { scene: 'chan/mpmc4_unbounded', imp: 'hio-chan' },
  SPSC = { scene: 'queue/spsc_seg_round', imp: 'hio-spsc-seg' },
  dir_li = []

const benchFile = async (dir) => {
  const path = join(dir, 'fakeBench.js')
  await writeFile(
    path,
    `const arg_li = process.argv.slice(2)
const opt = (name, fallback = '') => {
  const at = arg_li.indexOf(name)
  return at < 0 ? fallback : arg_li[at + 1]
}
const scene = opt('--scene'),
  imp = opt('--imp'),
  fail_li = (process.env.INS_FAKE_FAIL ?? '').split(',').filter(Boolean),
  skip_li = (process.env.INS_FAKE_SKIP ?? '').split(',').filter(Boolean)
if (fail_li.includes(scene)) {
  process.stderr.write('fake bench refuses ' + scene + '\\n')
  process.exit(1)
}
if (skip_li.includes(scene)) {
  console.log(
    JSON.stringify({
      host: {},
      row: {
        scene,
        imp,
        unit: '',
        skipped: true,
        skip_reason: 'fake skip'
      }
    })
  )
  process.exit(0)
}
console.log(
  JSON.stringify({
    host: {},
    row: {
      scene,
      imp,
      unit: 'msg',
      instr: Number(process.env.INS_FAKE_INSTR ?? '100'),
      cycle: Number(process.env.INS_FAKE_CYCLE ?? '200'),
      cv_instr: scene === process.env.INS_FAKE_NOISY
        ? 20 : Number(process.env.INS_FAKE_CV_INSTR ?? '1'),
      cv_cycle: Number(process.env.INS_FAKE_CV_CYCLE ?? '2')
    }
  })
)
`
  )
  return path
}

const rowOf = (item, instr) => ({
  ...item,
  unit: 'msg',
  instr,
  cycle: instr * 2,
  instr_drift_pct: 3,
  cycle_drift_pct: 50,
  measured_cv_instr: 1,
  measured_cv_cycle: 2
})

const hostEntry = ({ repeat = 3, sec = 0.2, cpu = '20-31' } = {}) => ({
  ...HOST,
  created_at: '2020-01-01T00:00:00.000Z',
  repeat,
  sec,
  cpu,
  row_li: [rowOf(SPSC, 500), rowOf(MPMC4, 100)]
})

const baselineFile = async (dir, host_li) => {
  const path = join(dir, 'insGuard.json'),
    text = JSON.stringify({ version: 1, host_li }, null, 2) + '\n'
  await writeFile(path, text)
  return { path, text }
}

const setup = async (host_li) => {
  const dir = await mkdtemp(join(tmpdir(), 'ins-guard-'))
  dir_li.push(dir)
  const bench = await benchFile(dir),
    baseline = await baselineFile(dir, host_li)
  return { dir, bench, baseline }
}

const guardRun = async ({ bench, baseline }, arg_li, env = {}) => {
  const proc = Bun.spawn(
      [
        'bun',
        GUARD,
        '--baseline',
        baseline.path,
        '--exe',
        '/bin/true',
        ...arg_li
      ],
      {
        cwd: ROOT,
        env: {
          ...process.env,
          NODE_ENV: 'test',
          INS_GUARD_BENCH: bench,
          ...env
        },
        stdout: 'pipe',
        stderr: 'pipe'
      }
    ),
    [stdout, stderr, code] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited
    ])
  return { code, stdout, stderr }
}

afterAll(async () => {
  await Promise.all(
    dir_li.map((dir) => rm(dir, { recursive: true, force: true }))
  )
})

test('a failed measurement rejects an --update --only run', async () => {
  const ctx = await setup([hostEntry()])
  const { code } = await guardRun(ctx, ['--update', '--only', 'mpmc4'], {
    INS_FAKE_FAIL: MPMC4.scene
  })
  expect(code).not.toBe(0)
  expect(await readFile(ctx.baseline.path, 'utf8')).toBe(ctx.baseline.text)
})

test('a skipped measurement rejects an --update --only run', async () => {
  const ctx = await setup([hostEntry()])
  const { code, stderr } = await guardRun(
    ctx,
    ['--update', '--only', 'mpmc4'],
    { INS_FAKE_SKIP: MPMC4.scene }
  )
  expect(code).not.toBe(0)
  expect(stderr).toContain('fake skip')
  expect(stderr).not.toContain('TypeError')
  expect(await readFile(ctx.baseline.path, 'utf8')).toBe(ctx.baseline.text)
})

test('a skipped measurement reports SKIP instead of crashing', async () => {
  const ctx = await setup([hostEntry()])
  const { code, stderr } = await guardRun(ctx, ['--only', 'mpmc4'], {
    INS_FAKE_SKIP: MPMC4.scene
  })
  expect(code).not.toBe(0)
  expect(stderr).toContain('could not measure')
  expect(stderr).not.toContain('TypeError')
})

test('a partial failure rejects a full update', async () => {
  const ctx = await setup([hostEntry()])
  const { code } = await guardRun(ctx, ['--update'], {
    INS_FAKE_FAIL: MPMC4.scene
  })
  expect(code).not.toBe(0)
  expect(await readFile(ctx.baseline.path, 'utf8')).toBe(ctx.baseline.text)
})

test('kept rows with different sampling parameters reject the update', async () => {
  const ctx = await setup([hostEntry({ repeat: 5 })])
  const { code } = await guardRun(ctx, [
    '--update',
    '--only',
    'mpmc4',
    '--repeat',
    '3'
  ])
  expect(code).not.toBe(0)
  expect(await readFile(ctx.baseline.path, 'utf8')).toBe(ctx.baseline.text)
})

test('a complete update replaces the selected row and keeps the rest', async () => {
  const ctx = await setup([hostEntry()])
  const { code } = await guardRun(
    ctx,
    ['--update', '--only', 'mpmc4', '--cpu', '20-31'],
    { INS_FAKE_INSTR: '110', INS_FAKE_CYCLE: '210' }
  )
  expect(code).toBe(0)
  const base = JSON.parse(await readFile(ctx.baseline.path, 'utf8')),
    entry = base.host_li.find((item) => item.key === HOST.key),
    mpmc4 = entry.row_li.find((row) => row.scene === MPMC4.scene),
    spsc = entry.row_li.find((row) => row.scene === SPSC.scene)
  expect(entry.repeat).toBe(3)
  expect(entry.sec).toBe(0.2)
  expect(entry.cpu).toBe('20-31')
  expect(entry.created_at).not.toBe('2020-01-01T00:00:00.000Z')
  expect(mpmc4.instr).toBe(110)
  expect(mpmc4.cycle).toBe(210)
  expect(spsc.instr).toBe(500)
  expect(spsc.cycle).toBe(1000)
})

test('a noisy row blocks partial and full updates before any write', async () => {
  const env = { INS_FAKE_NOISY: MPMC4.scene }
  for (const filter of [[], ['--only', 'mpmc4']]) {
    const ctx = await setup([hostEntry()])
    const arg_li = ['--update', '--cv-max', '10', '--cpu', '20-31', ...filter]
    for (const exists of [true, false]) {
      if (!exists) await rm(ctx.baseline.path)
      const { code, stderr } = await guardRun(ctx, arg_li, env)
      expect(code).not.toBe(0)
      expect(stderr).toContain('instr spread 20.00% exceeds 10.00%')
      if (exists) {
        expect(await readFile(ctx.baseline.path, 'utf8')).toBe(
          ctx.baseline.text
        )
      } else {
        expect(await Bun.file(ctx.baseline.path).exists()).toBe(false)
      }
    }
  }
})

test('instruction spread at the limit allows an update despite cycle noise', async () => {
  const ctx = await setup([hostEntry()])
  const { code } = await guardRun(
    ctx,
    ['--update', '--only', 'mpmc4', '--cpu', '20-31', '--cv-max', '10'],
    { INS_FAKE_CV_INSTR: '10', INS_FAKE_CV_CYCLE: '20' }
  )
  expect(code).toBe(0)
  const base = JSON.parse(await readFile(ctx.baseline.path, 'utf8')),
    row = base.host_li[0].row_li.find((item) => item.scene === MPMC4.scene)
  expect(row.measured_cv_instr).toBe(10)
})

test('comparison skips noisy rows but still checks usable rows', async () => {
  const host = hostEntry()
  host.row_li.push(
    rowOf({ scene: 'chan/mpsc4_unbounded', imp: 'hio-chan' }, 100)
  )
  const ctx = await setup([host]),
    env = { INS_FAKE_NOISY: MPMC4.scene }
  const skipped = await guardRun(ctx, ['--only', 'mpmc4'], env)
  expect(skipped.code).not.toBe(0)
  expect(skipped.stdout).toContain('spread FAIL')
  expect(skipped.stderr).toContain('no protected row was compared')

  const mixed = await guardRun(ctx, ['--only', '4_unbounded'], env)
  expect(mixed.code).toBe(0)
  expect(mixed.stderr).toContain('1 row(s) within band, 1 skipped')
})
