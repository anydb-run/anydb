#!/usr/bin/env -S bun
// Load independent per-unit audit of one benchmark row.
//
// The suite's own figure is wall time per operation, which only answers a
// question about an idle machine: a neighbour process, a turbo change or a
// frequency cap moves `ns_med` by tens of percent while the work the row does
// stays the same. `perf stat` counts that work directly, so instructions per
// unit barely moves with the machine load: repeated runs of one binary stay
// inside 1%, and two builds can be compared while the host is shared.
//
// The counters cover the whole benchmark process: warm-up, calibration and the
// timed samples all run the same row. The tool therefore rebuilds the unit
// count the bench itself used (see `hio_bench::measure_inner`) and divides by
// it, instead of pretending the process ran exactly the timed window.
//
// That normalisation has one failure mode worth knowing: a share of the
// process work is fixed startup, so when a neighbour steals enough CPU that the
// run completes far fewer units, the fixed share divides into a bigger per-unit
// figure. The spread printed for each side is the guard: `spread ... PASS`
// means the two builds are comparable, `FAIL` means the difference between the
// sides is not attributable and only a wider `--repeat` (or an idle host) can
// settle it. Comparing an unchanged scene to itself is therefore a real check
// of the tool, not of the build.
//
// ```sh
// ./tool/insBench.js --scene chan/rt_select4_rr --imp hio-chan
// ./tool/insBench.js --scene chan/rt_select4_rr --imp hio-chan --repeat 5 --json
// ./tool/insBench.js --scene chan/mpsc2_b100 --imp hio-chan --base-imp std
// ./tool/insBench.js --check
// ```
//
// `--base` names whole builds and compares the same row across them, its two
// sides interleaved round by round. Two competitors that ship in one binary
// need `--base-imp`, which names the baseline row's implementation so both
// rows come from the same executable; that is the honest way to price our
// implementation against the rival's without a second build.

import { mkdir, writeFile } from 'node:fs/promises'
import { hostname } from 'node:os'
import { join } from 'node:path'
import { exit, stderr } from 'node:process'
import { $ } from 'zx'
import { ERR_EXEC, ROOT, ST_OK, TXT_FAIL, TXT_PASS } from './lib/base/const.js'
import { runIdNew } from './lib/base/id.js'
import { pairSkip } from './lib/base/skip.js'
import { median, unitEst } from './lib/base/stat.js'
import { benchExeEnsure } from './lib/build/benchExe.js'
import { cliPass, usageFail } from './lib/cli/arg.js'
import { tablePrint } from './lib/cli/table.js'
import { cleanAll } from './lib/proc/clean.js'
import { binCheck, procRun } from './lib/proc/run.js'
import { sigTrap } from './lib/proc/signal.js'

$.verbose = 1

const USAGE =
    'usage: $0 [option...]\n\n' +
    'Count the work one benchmark row does per unit with `perf stat`, so the\n' +
    'figure stays comparable across builds on a machine that is not idle.\n\n' +
    '  --scene <filter>   scene substring, exact row is selected from the report\n' +
    '  --imp <name>       implementation name, matched exactly\n' +
    '  --repeat <n>       benchmark runs, the median is reported\n' +
    '  --exe <path>       measure this bench binary instead of building one\n' +
    '  --base <path>      baseline binary, measured interleaved with --exe\n' +
    '  --base-imp <name>  baseline implementation of the same binary, so two\n' +
    '                     competitors are interleaved inside one process file\n' +
    '  --check            run the built-in parity and stability self-check\n\n' +
    'Every figure is per message (or per byte / per operation, whatever unit\n' +
    'the scene reports) and normalised by the unit count reconstructed from the\n' +
    'report row, not by the process wall time.',
  SCENE_DEFAULT = 'chan/rt_select4_rr',
  IMP_DEFAULT = 'hio-chan',
  SEC_DEFAULT = 0.2,
  REPEAT_DEFAULT = 3,
  // Counters a per-unit A/B needs. The first two are mandatory: without an
  // instruction count there is nothing load independent to report.
  EVENT_LI = [
    'instructions',
    'cycles',
    'branches',
    'branch-misses',
    'L1-dcache-load-misses',
    'task-clock'
  ],
  EVENT_REQUIRED_LI = ['instructions', 'cycles'],
  // Wall time the reconstructed units should cover, over the process lifetime.
  // The harness runs warm-up, calibration and the tail probe around the timed
  // batches, so the span sits just under one on an idle machine; a loaded one
  // stretches `ns_med` and the span with it. Only a span far past one means the
  // reconstruction stopped matching the harness.
  SPAN_WARN = 1.15,
  SPAN_MAX = 3,
  // Self-check pair: the same four-ring fan-in selected by `Select` and by
  // `TypedSelect`, its type-pinned shell. Both run the same bitmap and
  // homogeneous sweep, so their instruction counts per message must agree
  // within `CHECK_RATIO_TOL`; a drift means the shell stopped being a thin
  // wrapper. Both rows are single-row scenes in the `bench-hiochan` build, so
  // the counters are attributable; a spread that swamps the difference also
  // fails the check.
  CHECK_LI = [
    { scene: 'chan/rt_select4_typed_rr', imp: 'hio-chan' },
    { scene: 'chan/rt_select4_rr', imp: 'hio-chan' }
  ],
  CHECK_RATIO_TOL = 0.05,
  CV_MAX_DEFAULT = 2,
  PERF = 'perf'

const [argv] = cliPass('tool/insBench.js', USAGE, (cli) =>
  cli
    .option('scene', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: SCENE_DEFAULT,
      describe: 'scene substring of the measured row'
    })
    .option('imp', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: IMP_DEFAULT,
      describe: 'implementation name of the measured row'
    })
    .option('sec', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: SEC_DEFAULT,
      describe: 'seconds one timed sample aims for'
    })
    .option('repeat', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: REPEAT_DEFAULT,
      describe: 'benchmark runs; the median is reported'
    })
    .option('cpu', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'pin the benchmark to this CPU with taskset'
    })
    .option('exe', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'measure this bench binary instead of building one'
    })
    .option('base', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'baseline bench binary; measure it interleaved with --exe'
    })
    .option('base-imp', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'baseline implementation of the same binary, interleaved'
    })
    .option('check', {
      type: 'boolean',
      default: false,
      describe: 'run the built-in self-check instead of one row'
    })
    .option('cv-max', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: CV_MAX_DEFAULT,
      describe: 'largest allowed repeat coefficient of variation, in percent'
    })
    .option('raw', {
      type: 'boolean',
      default: false,
      describe: 'print the reconstruction inputs of every run'
    })
    .option('json', {
      type: 'boolean',
      default: false,
      describe: 'print the result as one JSON document'
    })
    .option('out', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'result directory, default target/bench/insBench/<run_id>'
    })
)

const scene = argv.scene,
  imp = argv.imp,
  sec = Number(argv.sec),
  repeat_cnt = Number(argv.repeat),
  cpu = argv.cpu,
  cv_max = Number(argv['cv-max']),
  check = argv.check
if (scene === '') usageFail('--scene must not be empty')
if (imp === '') usageFail('--imp must not be empty')
if (!Number.isFinite(sec) || sec < 0.001 || sec > 1) {
  usageFail('--sec must be within 0.001 and 1')
}
if (!Number.isInteger(repeat_cnt) || repeat_cnt < 1) {
  usageFail('--repeat must be a positive integer')
}
if (!Number.isFinite(cv_max) || cv_max < 0) {
  usageFail('--cv-max must not be negative')
}

const sigStopping = sigTrap(cleanAll),
  run_id = runIdNew(),
  out_dir =
    argv.out === ''
      ? join(ROOT, 'target', 'bench', 'insBench', run_id)
      : argv.out,
  host = hostname()

/** Coefficient of variation, in percent; zero for a single sample. */
const cvPct = (li) => {
  if (li.length < 2) return 0
  const mean = li.reduce((sum, x) => sum + x, 0) / li.length
  if (!(mean > 0)) return 0
  const var_ = li.reduce((sum, x) => sum + (x - mean) ** 2, 0) / (li.length - 1)
  return (Math.sqrt(var_) / mean) * 100
}

/** `true` when `perf stat` can count this event on this host. */
const eventOk = async (event) => {
  const out = await procRun(
    $({
      cwd: ROOT,
      nothrow: true,
      quiet: true
    })`${PERF} stat -x, -e ${event} -- true`.nothrow()
  )
  const text = out.stderr
  return out.exitCode === 0 && !text.includes('<not supported>')
}

/**
 * Refuses to report a zero the kernel never counted.
 *
 * A missing `perf` or a `perf_event_paranoid` above 2 turns every figure into a
 * silent zero, which would read as "this row does almost no work". The tool
 * stops instead and names the knob.
 */
const perfEnsure = async () => {
  await binCheck([PERF])
  const out = await procRun(
      $({
        cwd: ROOT,
        nothrow: true,
        quiet: true
      })`${PERF} stat -x, -e instructions -- true`.nothrow()
    ),
    text = out.stderr
  if (out.exitCode !== 0) {
    stderr.write(
      'error: `perf stat` cannot count instructions on this host (exit ' +
        out.exitCode +
        ')\n' +
        text.split('\n').slice(-10).join('\n') +
        '\n' +
        'hint: raise the counter permission, e.g. `sysctl kernel.perf_event_paranoid=1`,\n' +
        '      or run the measurement on a host that allows it\n'
    )
    exit(ERR_EXEC)
  }
  const ok_li = []
  for (const event of EVENT_LI) {
    if (await eventOk(event)) {
      ok_li.push(event)
      continue
    }
    if (EVENT_REQUIRED_LI.includes(event)) {
      stderr.write('error: required event ' + event + ' is unavailable\n')
      exit(ERR_EXEC)
    }
    stderr.write('warning: event ' + event + ' is unavailable, skipped\n')
  }
  return ok_li
}

/**
 * Parses the `-x,` counter lines of `perf stat`.
 *
 * Format: `value,unit,event,...`. Unsupported events print `<not supported>`
 * instead of a number and are dropped here; the caller already rejected the
 * mandatory ones.
 */
const perfParse = (text) => {
  const map = new Map()
  for (const line of text.split('\n')) {
    const cell_li = line.split(',')
    if (cell_li.length < 3) continue
    const value = Number(cell_li[0]),
      event = cell_li[2].trim()
    if (event === '' || !Number.isFinite(value) || map.has(event)) continue
    map.set(event, value)
  }
  return map
}

/**
 * Marks a row the tool cannot normalise. The caller reports it and keeps
 * scanning: one stale row must not hide the rest of a table.
 */
const skipRun = (item, reason) => ({
  scene: item.scene,
  imp: item.imp,
  unit: '',
  skipped: true,
  skip_reason: reason
})

/**
 * Runs the row once under `perf stat`.
 *
 * `exact` asks the bench for whole-name matching. The counters cover the whole
 * process, so a filter that selects more than one row cannot be normalised per
 * row: the caller retries with `exact` and fails only when that still cannot
 * pin the row down.
 */
const perfOnce = async (exe, event_li, item, exact) => {
  const cmd_li = [
      exe,
      '--filter',
      item.scene,
      '--imp',
      item.imp,
      '--sec',
      String(sec),
      '--json'
    ],
    exact_li = exact ? ['--exact'] : [],
    prefixed_li =
      cpu === ''
        ? [...cmd_li, ...exact_li]
        : ['taskset', '-c', cpu, ...cmd_li, ...exact_li],
    out = await procRun(
      $({
        cwd: ROOT,
        nothrow: true,
        quiet: true
      })`${PERF} stat -x, -e ${event_li.join(',')} -- ${prefixed_li}`.nothrow()
    )
  if (out.exitCode !== 0 || out.signal !== null) {
    stderr.write(
      'error: measurement failed for ' +
        item.scene +
        '/' +
        item.imp +
        ' (exit ' +
        out.exitCode +
        ')\n' +
        out.stderr.split('\n').slice(-20).join('\n') +
        '\n'
    )
    exit(ERR_EXEC)
  }
  const cnt = perfParse(out.stderr),
    at = out.stdout.indexOf('{')
  if (at < 0) {
    stderr.write('error: bench printed no report for ' + item.scene + '\n')
    exit(ERR_EXEC)
  }
  return { cnt, report: JSON.parse(out.stdout.slice(at)), exact }
}

/** Runs the row once, asking for whole-name matching when the filter is not unique. */
const rowOnce = async (exe, event_li, item) => {
  const first = await perfOnce(exe, event_li, item, false)
  if (first.report.row_li.length <= 1) return first
  stderr.write(
    'note: ' +
      item.scene +
      ' selected ' +
      first.report.row_li.length +
      ' rows by substring, retrying with --exact\n'
  )
  return perfOnce(exe, event_li, item, true)
}

/** Runs the row once under `perf stat` and normalises every counter. */
const rowMeasure = async (exe, event_li, item) => {
  const { cnt, report, exact } = await rowOnce(exe, event_li, item),
    seen_li = report.row_li.map((r) => r.scene + '/' + r.imp),
    // The bench filters on substrings, so `--scene chan/rt_spsc_b100` also
    // selects `chan/rt_spsc_b100_sc`. The counters below cover every row the
    // process ran, which only divides out when exactly one row ran.
    row = report.row_li.find(
      (r) => r.scene === item.scene && r.imp === item.imp
    )
  if (row === undefined) {
    stderr.write(
      'error: no measured row ' +
        item.scene +
        '/' +
        item.imp +
        '\nseen: ' +
        seen_li.join(', ') +
        '\n'
    )
    exit(ERR_EXEC)
  }
  if (report.row_li.length !== 1) {
    stderr.write(
      'error: ' +
        (exact ? 'the exact filter' : 'the filter') +
        ' ran ' +
        report.row_li.length +
        ' rows (' +
        seen_li.join(', ') +
        '); the counters cover all of them, so one row cannot be attributed\n' +
        'hint: pass the whole scene and implementation name, or list them with\n' +
        '      `<bench> --list`\n'
    )
    exit(ERR_EXEC)
  }
  if (row.meta.skip_reason) {
    stderr.write(
      'error: ' +
        item.scene +
        '/' +
        item.imp +
        ' was skipped: ' +
        row.meta.skip_reason +
        '\n'
    )
    exit(ERR_EXEC)
  }
  const instr = cnt.get('instructions')
  if (!(instr > 0)) {
    return skipRun(item, 'perf reported no instruction count')
  }
  const { per_op, op_cnt, unit, set_cnt } = unitEst(row)
  if (!(per_op > 0) || !(unit > 0)) {
    return skipRun(
      item,
      'cannot reconstruct the unit count (work ' + row.work + ')'
    )
  }
  // CPU time the counted ops should have taken. `ns_med` times one op, not one
  // message, so the multiplier is `op_cnt`; multiplying by `unit` over-counts
  // a batched row by its batch size. `task-clock` sums every thread, which is
  // an upper bound on the wall time and therefore a conservative denominator
  // for a multi-thread row: a span over the bar means the reconstruction is
  // stale even under that generous bound.
  const wall_s = (cnt.get('task-clock') ?? 0) / 1000,
    span = wall_s > 0 ? (op_cnt * row.ns_med) / 1e9 / wall_s : 0
  if (span > SPAN_MAX) {
    return skipRun(
      item,
      'reconstructed ' +
        op_cnt +
        ' ops spanning ' +
        span.toFixed(2) +
        'x the process CPU time; the sample reconstruction is stale'
    )
  }
  if (span > SPAN_WARN) {
    stderr.write(
      'note: reconstructed span ' +
        span.toFixed(2) +
        'x wall time; the machine is loaded, so the instruction figure is the\n' +
        '      one to compare (it does not depend on the sample length)\n'
    )
  }
  return {
    scene: item.scene,
    imp: item.imp,
    unit: row.work,
    // The header says per unit, and a batched row's `ns_med` times one op.
    ns: row.ns_med / per_op,
    raw: {
      ns_op: row.ns_med,
      iter: row.iter,
      cal_iter: row.cal_iter,
      retry_cnt: row.retry_cnt ?? 0,
      lat_iter: row.lat_iter,
      ops_s: row.ops_s,
      thr_s: row.thr_s,
      work: row.work,
      batch: per_op,
      thread_cnt:
        (row.unit_li ?? [])
          .filter(([key]) => key === 'producer' || key === 'consumer')
          .reduce((sum, [, value]) => sum + value, 0) || 1,
      per_op,
      op_cnt,
      set_cnt,
      task_clock_s: wall_s
    },
    instr: instr / unit,
    cycle: (cnt.get('cycles') ?? 0) / unit,
    branch: (cnt.get('branches') ?? 0) / unit,
    branch_miss: ((cnt.get('branch-misses') ?? 0) / unit) * 1000,
    l1_miss: ((cnt.get('L1-dcache-load-misses') ?? 0) / unit) * 1000,
    ipc: cnt.get('cycles') > 0 ? instr / cnt.get('cycles') : 0,
    unit_cnt: unit,
    op_cnt,
    set_cnt,
    retry_cnt: row.retry_cnt ?? 0,
    wall_s,
    span
  }
}

/** Measures one row `repeat` times and reduces each column to its median. */
const rowReport = async (exe, event_li, item) => {
  const run_li = []
  for (let i = 0; i < repeat_cnt; ++i) {
    if (sigStopping()) exit(ERR_EXEC)
    const run = await rowMeasure(exe, event_li, item)
    if (run.skipped) return run
    run_li.push(run)
    stderr.write(
      'run ' +
        (i + 1) +
        '/' +
        repeat_cnt +
        ' ' +
        item.scene +
        ' ' +
        item.imp +
        ' ' +
        run.instr.toFixed(1) +
        ' instr/unit ' +
        run.ns.toFixed(1) +
        ' ns\n'
    )
  }
  return reduceRun(run_li, item)
}

/** Reduces the runs of one row to its reported figures. */
const reduceRun = (run_li, item) => {
  const pick = (key) => run_li.map((run) => run[key]),
    med = (key) => median(pick(key))
  return {
    scene: item.scene,
    imp: item.imp,
    unit: run_li[0].unit,
    run_cnt: run_li.length,
    ns: med('ns'),
    instr: med('instr'),
    cycle: med('cycle'),
    branch: med('branch'),
    branch_miss: med('branch_miss'),
    l1_miss: med('l1_miss'),
    ipc: med('ipc'),
    raw: run_li[0].raw,
    unit_cnt: med('unit_cnt'),
    // Counts are integers: the median of an even run count would otherwise
    // print a half replay.
    set_cnt: Math.round(med('set_cnt')),
    retry_cnt: Math.round(med('retry_cnt')),
    wall_s: med('wall_s'),
    span: med('span'),
    // Spread of the load independent figure is the tool's own error bar.
    cv_instr: cvPct(pick('instr')),
    cv_cycle: cvPct(pick('cycle')),
    cv_ns: cvPct(pick('ns'))
  }
}

/**
 * Measures `base` and `exe` interleaved `repeat` times.
 *
 * Interleaving is what makes an A/B trustworthy: a machine that drifts between
 * the two runs would otherwise hand the drift to whichever build ran second.
 */
const pairReport = async (base_exe, exe, event_li, item) => {
  // Two competitors can live in one binary: `--base-imp` names the baseline
  // row's implementation, so the pair is interleaved without a second build.
  // Without it both sides measure the same row of two different binaries.
  const base_item = {
      scene: item.scene,
      imp: argv['base-imp'] === '' ? item.imp : argv['base-imp']
    },
    cur_item = item
  const base_li = [],
    cur_li = []
  for (let i = 0; i < repeat_cnt; ++i) {
    if (sigStopping()) exit(ERR_EXEC)
    // The role travels with the binary: `--base` and `--exe` may name the same
    // file, so comparing paths would file both measurements under one role.
    const job_li =
        i % 2 === 0
          ? [
              ['base', base_exe, base_item],
              ['current', exe, cur_item]
            ]
          : [
              ['current', exe, cur_item],
              ['base', base_exe, base_item]
            ],
      round_li = []
    for (const [role, path, job_item] of job_li) {
      const run = await rowMeasure(path, event_li, job_item)
      if (role === 'base') base_li.push(run)
      else cur_li.push(run)
      round_li.push(
        run.skipped ? role + ' skip' : role + ' ' + run.instr.toFixed(1)
      )
    }
    stderr.write(
      'round ' +
        (i + 1) +
        '/' +
        repeat_cnt +
        ' ' +
        item.scene +
        ' ' +
        base_item.imp +
        ' vs ' +
        cur_item.imp +
        ' ' +
        round_li.join(', ') +
        ' instr/unit\n'
    )
  }
  // A side the tool cannot normalise has no per-unit figure; reporting the
  // other side alone would read as a result, so the pair is skipped whole.
  const skip_pair = pairSkip(base_li, cur_li)
  if (skip_pair !== undefined) return skip_pair
  return [reduceRun(base_li, base_item), reduceRun(cur_li, cur_item)]
}

const head_li = [
    'scene',
    'imp',
    'unit',
    'ns/unit',
    'instr/unit',
    'cyc/unit',
    'br/unit',
    'br-miss/k',
    'L1-miss/k',
    'IPC',
    'cv%'
  ],
  rowPrint = (res) =>
    tablePrint(head_li, [
      [
        res.scene,
        res.imp,
        res.unit,
        res.ns.toFixed(2),
        res.instr.toFixed(1),
        res.cycle.toFixed(1),
        res.branch.toFixed(2),
        res.branch_miss.toFixed(2),
        res.l1_miss.toFixed(2),
        res.ipc.toFixed(2),
        res.cv_instr.toFixed(2)
      ]
    ])

const event_li = await perfEnsure(),
  // `--exe` skips the build of the bench example.
  exe = await benchExeEnsure(argv.exe)
let fail_code = ST_OK

/** Writes the per-row report, skipped or measured, and returns its path. */
const reportWrite = async (res) => {
  await mkdir(out_dir, { recursive: true })
  const path = join(out_dir, host + '.json')
  await writeFile(
    path,
    JSON.stringify(
      { host, generated_at: new Date().toISOString(), row: res },
      null,
      2
    ) + '\n'
  )
  stderr.write('report ' + path + '\n')
  return path
}

if (check) {
  // Parity and stability self-check: the type-shell row must match its
  // heterogeneous twin's instruction count per message within the tolerance,
  // and repeating one row must land inside the coefficient of variation bar.
  const res_li = []
  for (const item of CHECK_LI) res_li.push(await rowReport(exe, event_li, item))
  const skip = res_li.find((res) => res.skipped)
  if (skip) {
    stderr.write(
      'skip: self-check row ' + skip.scene + ': ' + skip.skip_reason + '\n'
    )
    fail_code = ERR_EXEC
  } else {
    const [typed, dyn_] = res_li,
      ratio = typed.instr / dyn_.instr,
      cv_ok = res_li.every((res) => res.cv_instr <= cv_max),
      dir_ok = Math.abs(ratio - 1) <= CHECK_RATIO_TOL
    console.log('==> self-check ' + host)
    rowPrint(typed)
    rowPrint(dyn_)
    console.log(
      'instr ratio typed/heterogeneous ' +
        ratio.toFixed(3) +
        ' (tolerance ±' +
        CHECK_RATIO_TOL.toFixed(2) +
        '): ' +
        (dir_ok ? TXT_PASS : TXT_FAIL)
    )
    console.log(
      'instr/unit spread ' +
        Math.max(...res_li.map((res) => res.cv_instr)).toFixed(2) +
        '% (max ' +
        cv_max.toFixed(2) +
        '%): ' +
        (cv_ok ? TXT_PASS : TXT_FAIL)
    )
    if (!dir_ok || !cv_ok) fail_code = ERR_EXEC
  }
} else if (argv.base !== '' || argv['base-imp'] !== '') {
  // `--base-imp` alone pairs two rows of one binary, so the baseline path is
  // the measured executable unless `--base` names another build.
  const base_exe = argv.base === '' ? exe : argv.base,
    [base, cur] = await pairReport(base_exe, exe, event_li, {
      scene,
      imp
    })
  const skip = base.skipped ? base : cur.skipped ? cur : null
  if (skip) {
    stderr.write(
      'skip: ' + skip.scene + '/' + skip.imp + ': ' + skip.skip_reason + '\n'
    )
  } else {
    const unit = cur.unit === 'op' ? 'op' : cur.unit,
      cur_lbl = cur.imp,
      base_lbl = base.imp,
      instr_pct = ((cur.instr - base.instr) / base.instr) * 100,
      cycle_pct = ((cur.cycle - base.cycle) / base.cycle) * 100
    rowPrint(base)
    rowPrint(cur)
    console.log(
      cur_lbl +
        ' vs ' +
        base_lbl +
        ', per ' +
        unit +
        ': instructions ' +
        instr_pct.toFixed(2) +
        '%, cycles ' +
        cycle_pct.toFixed(2) +
        '%'
    )
    const cv_ok = base.cv_instr <= cv_max && cur.cv_instr <= cv_max
    console.log(
      'spread ' +
        base_lbl +
        ' ' +
        base.cv_instr.toFixed(2) +
        '% ' +
        cur_lbl +
        ' ' +
        cur.cv_instr.toFixed(2) +
        '% (max ' +
        cv_max.toFixed(2) +
        '%): ' +
        (cv_ok ? TXT_PASS : TXT_FAIL)
    )
    if (!cv_ok) fail_code = ERR_EXEC
    if (Math.abs(instr_pct) < cur.cv_instr + base.cv_instr) {
      stderr.write(
        'note: the difference is inside the repeat spread (' +
          base.cv_instr.toFixed(2) +
          '% and ' +
          cur.cv_instr.toFixed(2) +
          '%); raise --repeat\n'
      )
    }
  }
} else {
  const res = await rowReport(exe, event_li, { scene, imp })
  if (res.skipped) {
    stderr.write(
      'skip: ' + res.scene + '/' + res.imp + ': ' + res.skip_reason + '\n'
    )
  } else {
    rowPrint(res)
    if (argv.raw) stderr.write(JSON.stringify(res.raw) + '\n')
    stderr.write(
      'units ' +
        Math.round(res.unit_cnt) +
        ' (retry ' +
        res.retry_cnt +
        ') over ' +
        res.wall_s.toFixed(2) +
        ' s cpu, span ' +
        res.span.toFixed(2) +
        '; ns/unit spread ' +
        res.cv_ns.toFixed(2) +
        '%\n'
    )
    if (res.cv_instr > cv_max) {
      stderr.write(
        'warning: instr/unit spread ' +
          res.cv_instr.toFixed(2) +
          '% exceeds ' +
          cv_max.toFixed(2) +
          '%\n'
      )
    }
  }
  await reportWrite(res)
  if (argv.json) console.log(JSON.stringify({ host, row: res }, null, 2))
}

// Set the status instead of calling `exit`: a console write still buffered
// when the process exits would drop the summary line of a piped run.
process.exitCode = fail_code
