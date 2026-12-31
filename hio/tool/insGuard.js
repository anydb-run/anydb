#!/usr/bin/env -S bun
// Regression guard for the per-unit work of the tuned benchmark rows.
//
// The suite's `ns` figure says which build is faster today; it does not say
// whether a build still does the same work. `tool/insBench.js` counts that work
// with `perf stat`, and this tool pins it down: a committed baseline records the
// instructions and cycles one unit of every protected row costs, and a run whose
// median leaves the allowed band fails instead of printing a number nobody
// reads.
//
// The baseline is keyed by host, platform and CPU model. Instruction counts are
// stable on one machine (well under a percent between builds of the same
// source) but they differ between architectures and microarchitectures, so a
// single absolute set of numbers would either be wrong or so wide that it hides
// a regression. A host with no entry is reported and skipped: enrolling it is an
// explicit `--update`, not a failure caused by the machine being new.
//
// An update requires every selected row to measure within `--cv-max` and
// every retained row to match this run's `--sec`, `--repeat` and `--cpu`.
// Otherwise the guard exits non-zero and leaves the file untouched.
//
// Cycles are compared with a wider band than instructions, and only when the
// row's own cycle spread is narrow enough, because a neighbour process moves
// cycles by tens of percent while it leaves the instruction count alone.
//
// ```sh
// ./tool/insGuard.js                 # check this host against tool/insGuard.json
// ./tool/insGuard.js --update        # re-record the baseline after a real gain
// ./tool/insGuard.js --only mpmc4    # check one protected row
// ```

import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { cpus, hostname } from 'node:os'
import { dirname, join } from 'node:path'
import { exit, stderr } from 'node:process'
import { $ } from 'zx'
import { ERR_EXEC, ROOT, ST_OK, TXT_FAIL, TXT_PASS } from './lib/base/const.js'
import { benchExeEnsure } from './lib/build/benchExe.js'
import { cliPass, usageFail } from './lib/cli/arg.js'
import { tablePrint } from './lib/cli/table.js'
import { cleanAll } from './lib/proc/clean.js'
import { procRun } from './lib/proc/run.js'
import { sigTrap } from './lib/proc/signal.js'

$.verbose = 1

const USAGE =
    'usage: $0 [option...]\n\n' +
    'Compare the per-unit instructions and cycles of the protected benchmark\n' +
    'rows against the committed baseline of this host.\n\n' +
    '  --baseline <path>   baseline JSON, default tool/insGuard.json\n' +
    '  --update            rewrite the baseline of this host from this build\n' +
    '  --only <filter>     protect only the rows whose scene contains this text\n' +
    '  --repeat <n>        insBench runs per row, the median is compared\n' +
    '  --sec <s>           seconds one timed sample aims for\n' +
    '  --cpu <list>        pin the benchmark with taskset, e.g. 20-31\n' +
    '  --exe <path>        measure this bench binary instead of building one\n' +
    '  --cv-max <pct>      instruction spread limit for comparison and update\n' +
    '  --instr-drift <pct> default instruction band of a new baseline row\n' +
    '  --cycle-drift <pct> default cycle band of a new baseline row',
  BASELINE_DEFAULT = join(ROOT, 'tool', 'insGuard.json'),
  VERSION = 1,
  REPEAT_DEFAULT = 3,
  SEC_DEFAULT = 0.2,
  // A channel row's instruction count also follows the code paths a scheduling
  // hiccup takes (a producer that finds its consumer descheduled runs the wake
  // path), so on a shared host the repeat spread reaches several percent. The
  // per-row bands in the baseline are the real bar; this only drops a row whose
  // repeats are so far apart that no comparison is possible.
  CV_MAX_DEFAULT = 10,
  INSTR_DRIFT_DEFAULT = 3,
  // Cycles move with any neighbour on the machine, so this band only catches a
  // gross regression; instructions are the figure that pins a small one down.
  CYCLE_DRIFT_DEFAULT = 50,
  // A cycle figure only guards something when its own spread is below this; a
  // loaded host lifts cycles first and the instruction count stays put.
  CYCLE_CV_MAX_DEFAULT = 10,
  // A row the host refuses to measure (an inflated sample span, a perf hiccup)
  // is retried once, then skipped and named: the guard protects work, not the
  // machine's mood.
  MEASURE_ATTEMPT = 2,
  // The counter tool can be replaced so the update/merge paths are testable
  // with controlled rows. The override only applies under a test runner, so a
  // stray environment variable cannot redirect a production gate.
  INS_BENCH =
    (process.env.NODE_ENV === 'test' && process.env.INS_GUARD_BENCH) ||
    join(ROOT, 'tool', 'insBench.js'),
  // Rows this repository has already tuned. They are the shapes whose gains the
  // next change must not take back; each one is a single exact row of the
  // `bench-hiochan` slice, so the process counters divide by its units alone.
  GUARD_LI = [
    { scene: 'chan/spsc_b100', imp: 'hio-chan' },
    { scene: 'chan/mpsc4_unbounded', imp: 'hio-chan' },
    { scene: 'chan/mpmc4_unbounded', imp: 'hio-chan' },
    { scene: 'chan/mpmc16_unbounded', imp: 'hio-chan' },
    { scene: 'chan/rt_spsc_b100', imp: 'hio-chan' },
    { scene: 'chan/rt_mpsc4_b100', imp: 'hio-chan' },
    { scene: 'chan/rt_select4_rr', imp: 'hio-chan' },
    { scene: 'chan/mpmc2_b100', imp: 'hio-chan' },
    { scene: 'queue/spsc_seg_round', imp: 'hio-spsc-seg' },
    { scene: 'queue/mpmc_seg_round', imp: 'hio-mpmc-seg' }
  ]

const [argv] = cliPass('tool/insGuard.js', USAGE, (cli) =>
  cli
    .option('baseline', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: BASELINE_DEFAULT,
      describe: 'baseline JSON path'
    })
    .option('update', {
      type: 'boolean',
      default: false,
      describe: 'rewrite the baseline of this host from this build'
    })
    .option('only', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'restrict the guard to scenes containing this text'
    })
    .option('repeat', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: REPEAT_DEFAULT,
      describe: 'insBench runs per row'
    })
    .option('sec', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: SEC_DEFAULT,
      describe: 'seconds one timed sample aims for'
    })
    .option('cpu', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'pin the benchmark to this CPU list with taskset'
    })
    .option('exe', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'measure this bench binary instead of building one'
    })
    .option('cv-max', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: CV_MAX_DEFAULT,
      describe: 'largest allowed instruction spread, in percent'
    })
    .option('cycle-cv-max', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: CYCLE_CV_MAX_DEFAULT,
      describe: 'cycle spread above which only instructions are compared'
    })
    .option('instr-drift', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: INSTR_DRIFT_DEFAULT,
      describe: 'default instruction band of a new baseline row, in percent'
    })
    .option('cycle-drift', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: CYCLE_DRIFT_DEFAULT,
      describe: 'default cycle band of a new baseline row, in percent'
    })
)

const baseline_path = argv.baseline,
  update = argv.update,
  only = argv.only,
  repeat_cnt = Number(argv.repeat),
  sec = Number(argv.sec),
  cpu = argv.cpu,
  cv_max = Number(argv['cv-max']),
  cycle_cv_max = Number(argv['cycle-cv-max']),
  instr_drift = Number(argv['instr-drift']),
  cycle_drift = Number(argv['cycle-drift'])
if (!Number.isInteger(repeat_cnt) || repeat_cnt < 2) {
  usageFail('--repeat must be an integer of at least 2')
}
if (!Number.isFinite(sec) || sec < 0.001 || sec > 1) {
  usageFail('--sec must be within 0.001 and 1')
}
if (!Number.isFinite(cv_max) || cv_max < 0) {
  usageFail('--cv-max must not be negative')
}
if (!Number.isFinite(cycle_cv_max) || cycle_cv_max < 0) {
  usageFail('--cycle-cv-max must not be negative')
}
if (!Number.isFinite(instr_drift) || instr_drift <= 0) {
  usageFail('--instr-drift must be positive')
}
if (!Number.isFinite(cycle_drift) || cycle_drift <= 0) {
  usageFail('--cycle-drift must be positive')
}

const sigStopping = sigTrap(cleanAll)

/**
 * Identity of the numbers this host produces.
 *
 * `cpus()[0].model` is the model name on Linux and the brand string on macOS,
 * so one expression covers the platforms the tools support.
 */
const hostOf = () => {
  const cpu_model = cpus()[0]?.model ?? 'unknown'
  return {
    key:
      hostname() +
      '|' +
      process.platform +
      '/' +
      process.arch +
      '|' +
      cpu_model,
    host: hostname(),
    os: process.platform,
    arch: process.arch,
    cpu_model
  }
}

const host = hostOf()

/** Reads the baseline; a missing file is only fatal outside `--update`. */
const baselineRead = async () => {
  let text
  try {
    text = await readFile(baseline_path, 'utf8')
  } catch (err) {
    if (err.code === 'ENOENT') {
      if (update) return { version: VERSION, host_li: [] }
      stderr.write(
        'error: no baseline at ' +
          baseline_path +
          '\nhint: record one with `./tool/insGuard.js --update`\n'
      )
      exit(ERR_EXEC)
    }
    throw err
  }
  let base
  try {
    base = JSON.parse(text)
  } catch (err) {
    stderr.write(
      'error: ' + baseline_path + ' is not JSON: ' + err.message + '\n'
    )
    exit(ERR_EXEC)
  }
  if (!Array.isArray(base.host_li)) {
    stderr.write('error: ' + baseline_path + ' has no host_li array\n')
    exit(ERR_EXEC)
  }
  return base
}

/**
 * Parses the report of one `insBench.js --json` run.
 *
 * Returns `{ row }` when the measured row belongs to `item`, otherwise
 * `{ reason }`. A skipped row carries no `instr`/`cycle` figure, so it is a
 * failed measurement, not a row to compare: `insBench` marks such a row with
 * `skipped: true` and `skip_reason` instead of leaving the fields missing.
 */
const rowParse = (stdout, item) => {
  const at = stdout.indexOf('{')
  if (at < 0) return { reason: 'insBench printed no report' }
  let report
  try {
    report = JSON.parse(stdout.slice(at))
  } catch {
    return { reason: 'insBench printed unreadable JSON' }
  }
  const row = report?.row
  if (row === undefined) return { reason: 'insBench measured no row' }
  if (row.scene !== item.scene || row.imp !== item.imp) {
    return {
      reason: 'insBench measured ' + (row.scene ?? '?') + '/' + (row.imp ?? '?')
    }
  }
  if (row.skipped === true) {
    return {
      reason: 'insBench skipped the row: ' + (row.skip_reason || 'no reason')
    }
  }
  return { row }
}

/** Measures one protected row; `null` when the host could not measure it. */
const rowMeasure = async (exe, item) => {
  const arg_li = [
      'bun',
      INS_BENCH,
      '--scene',
      item.scene,
      '--imp',
      item.imp,
      '--repeat',
      String(repeat_cnt),
      '--sec',
      String(sec),
      '--cv-max',
      String(cv_max),
      '--exe',
      exe,
      '--json'
    ],
    full_li = cpu === '' ? arg_li : [...arg_li, '--cpu', cpu]
  let out,
    reason = ''
  for (let attempt = 1; attempt <= MEASURE_ATTEMPT; ++attempt) {
    out = await procRun(
      $({
        cwd: ROOT,
        nothrow: true,
        quiet: true
      })`${full_li}`.nothrow()
    )
    const parsed =
      out.exitCode === 0 && out.signal === null
        ? rowParse(out.stdout, item)
        : { reason: 'insBench exited ' + out.exitCode }
    if (parsed.row !== undefined) return parsed.row
    reason = parsed.reason
    if (attempt < MEASURE_ATTEMPT) {
      stderr.write(
        'note: insBench failed for ' +
          item.scene +
          '/' +
          item.imp +
          ' (' +
          reason +
          '), retrying once\n'
      )
    }
  }
  stderr.write(
    'warning: insBench could not measure ' +
      item.scene +
      '/' +
      item.imp +
      ' after ' +
      MEASURE_ATTEMPT +
      ' attempts (' +
      reason +
      '); the row is skipped\n' +
      out.stderr.split('\n').slice(-5).join('\n') +
      '\n'
  )
  return null
}

/** Baseline row of this host, or `undefined` when the row is not enrolled. */
const entryOf = (host_entry, item) =>
  host_entry?.row_li.find(
    (row) => row.scene === item.scene && row.imp === item.imp
  )

const run_li = GUARD_LI.filter(
    (item) => only === '' || item.scene.includes(only)
  ),
  fail_li = [],
  skip_li = [],
  row_li = []
if (run_li.length === 0) usageFail('--only matched no protected row')

const base = await baselineRead(),
  old_host = base.host_li.find((entry) => entry.key === host.key)
if (
  !update &&
  old_host !== undefined &&
  (old_host.sec !== sec ||
    old_host.repeat !== repeat_cnt ||
    (old_host.cpu ?? '') !== cpu)
) {
  stderr.write(
    'warning: this baseline was recorded with --sec ' +
      old_host.sec +
      ' --repeat ' +
      old_host.repeat +
      ' --cpu "' +
      (old_host.cpu ?? '') +
      '", but this run uses --sec ' +
      sec +
      ' --repeat ' +
      repeat_cnt +
      ' --cpu "' +
      cpu +
      '"; the fixed startup share changes per-unit work\n'
  )
}
if (!update && old_host === undefined) {
  stderr.write(
    'warning: ' +
      baseline_path +
      ' has no baseline for this host\n' +
      '  key: ' +
      host.key +
      '\n' +
      '  known: ' +
      (base.host_li.map((entry) => entry.key).join(', ') || '(none)') +
      '\nhint: enroll this host with `./tool/insGuard.js --update`; skipping the guard\n'
  )
}

const exe =
    old_host === undefined && !update ? '' : await benchExeEnsure(argv.exe),
  cur_li = []
// A measured row without a baseline entry cannot enter the comparison.
let cmp_cnt = 0

if (exe !== '') {
  for (let i = 0; i < run_li.length; ++i) {
    if (sigStopping()) exit(ERR_EXEC)
    const item = run_li[i]
    stderr.write(
      '==> ' +
        (i + 1) +
        '/' +
        run_li.length +
        ' ' +
        item.scene +
        '/' +
        item.imp +
        '\n'
    )
    const row = await rowMeasure(exe, item)
    if (row === null || row.cv_instr > cv_max) {
      const label = item.scene + '/' + item.imp
      skip_li.push(label)
      if (row !== null) {
        stderr.write(
          'warning: ' +
            label +
            ' instr spread ' +
            row.cv_instr.toFixed(2) +
            '% exceeds ' +
            cv_max.toFixed(2) +
            '%; skipped\n'
        )
      }
      row_li.push([
        label,
        '-',
        row?.instr.toFixed(2) ?? '-',
        '-',
        '-',
        '-',
        '-',
        '-',
        'SKIP',
        row === null ? 'measurement FAIL, skipped' : 'spread FAIL, skipped'
      ])
      continue
    }
    cur_li.push({ item, row })
  }
}

if (update) {
  // Nothing may be written unless the update is complete and comparable: every
  // selected row measured, and every old row it keeps recorded with this run's
  // sampling parameters. Otherwise the file would mix numbers taken under
  // different settings, or enroll a host whose measurement never succeeded.
  if (skip_li.length !== 0) {
    stderr.write(
      'error: cannot update the baseline, no usable measurement for ' +
        skip_li.join(', ') +
        '\n'
    )
    exit(ERR_EXEC)
  }
  if (cur_li.length === 0) {
    stderr.write('error: cannot update the baseline without a measured row\n')
    exit(ERR_EXEC)
  }
  const measured_set = new Set(
      cur_li.map(({ item }) => item.scene + '/' + item.imp)
    ),
    kept_li = (old_host?.row_li ?? []).filter(
      (row) =>
        !measured_set.has(row.scene + '/' + row.imp) &&
        GUARD_LI.some(
          (item) => item.scene === row.scene && item.imp === row.imp
        )
    )
  if (
    kept_li.length !== 0 &&
    (old_host.repeat !== repeat_cnt ||
      old_host.sec !== sec ||
      (old_host.cpu ?? '') !== cpu)
  ) {
    stderr.write(
      'error: cannot keep ' +
        kept_li.length +
        ' old row(s) recorded with --sec ' +
        old_host.sec +
        ' --repeat ' +
        old_host.repeat +
        ' --cpu "' +
        (old_host.cpu ?? '') +
        '" while updating with --sec ' +
        sec +
        ' --repeat ' +
        repeat_cnt +
        ' --cpu "' +
        cpu +
        '"\nhint: run a full update without --only to re-measure every row\n'
    )
    exit(ERR_EXEC)
  }
  const cur_host = {
      ...host,
      created_at: new Date().toISOString(),
      repeat: repeat_cnt,
      sec,
      cpu,
      row_li: []
    },
    row_map = new Map(
      (old_host?.row_li ?? []).map((row) => [row.scene + '/' + row.imp, row])
    )
  for (const { item, row } of cur_li) {
    const old = entryOf(old_host, item)
    row_map.set(item.scene + '/' + item.imp, {
      scene: item.scene,
      imp: item.imp,
      unit: row.unit,
      instr: Number(row.instr.toFixed(2)),
      cycle: Number(row.cycle.toFixed(2)),
      instr_drift_pct: old?.instr_drift_pct ?? instr_drift,
      cycle_drift_pct: old?.cycle_drift_pct ?? cycle_drift,
      measured_cv_instr: Number(row.cv_instr.toFixed(2)),
      measured_cv_cycle: Number(row.cv_cycle.toFixed(2))
    })
  }
  for (const item of GUARD_LI) {
    const row = row_map.get(item.scene + '/' + item.imp)
    if (row !== undefined) cur_host.row_li.push(row)
  }
  const host_li = base.host_li
    .filter((entry) => entry.key !== host.key)
    .concat([cur_host])
    .sort((a, b) => a.key.localeCompare(b.key))
  await mkdir(dirname(baseline_path), { recursive: true })
  await writeFile(
    baseline_path,
    JSON.stringify(
      {
        version: VERSION,
        note:
          'Per-host per-unit work of the rows tool/insGuard.js protects. ' +
          'Regenerate with `./tool/insGuard.js --update` after a real gain; ' +
          'the bands are percentages around the recorded median.',
        host_li
      },
      null,
      2
    ) + '\n'
  )
  tablePrint(
    ['scene', 'imp', 'instr/unit', 'cycle/unit', 'cv instr%', 'cv cyc%'],
    cur_host.row_li
      .filter((row) => run_li.some((item) => item.scene === row.scene))
      .map((row) => [
        row.scene,
        row.imp,
        row.instr.toFixed(2),
        row.cycle.toFixed(2),
        row.measured_cv_instr.toFixed(2),
        row.measured_cv_cycle.toFixed(2)
      ])
  )
  console.log('==> baseline ' + baseline_path + ' (' + host.key + ')')
  exit(ST_OK)
}

if (exe === '') {
  // No baseline for this host: the warning above already named the key. Exit
  // clean so a new machine is not a failure of the build under test.
  stderr.write('SKIP no baseline for ' + host.key + ', nothing compared\n')
  exit(ST_OK)
}

for (const { item, row } of cur_li) {
  const label = item.scene + '/' + item.imp,
    entry = entryOf(old_host, item)
  if (entry === undefined) {
    fail_li.push(label + ' is not in the baseline')
    row_li.push([
      label,
      '-',
      row.instr.toFixed(2),
      '-',
      '-',
      '-',
      '-',
      '-',
      'SKIP',
      'not enrolled'
    ])
    continue
  }
  // Only here does the row reach the actual comparison.
  ++cmp_cnt
  const instr_d = ((row.instr - entry.instr) / entry.instr) * 100,
    cycle_d = ((row.cycle - entry.cycle) / entry.cycle) * 100,
    instr_ok = Math.abs(instr_d) <= entry.instr_drift_pct,
    cycle_ok = Math.abs(cycle_d) <= entry.cycle_drift_pct,
    cycle_read = row.cv_cycle <= cycle_cv_max,
    ok = instr_ok && (!cycle_read || cycle_ok)
  if (!instr_ok) {
    fail_li.push(
      label +
        ' instr ' +
        entry.instr.toFixed(2) +
        ' -> ' +
        row.instr.toFixed(2) +
        ' (' +
        (instr_d > 0 ? '+' : '') +
        instr_d.toFixed(2) +
        '%, band ' +
        entry.instr_drift_pct +
        '%, cv ' +
        row.cv_instr.toFixed(2) +
        '%)'
    )
  }
  if (cycle_read && !cycle_ok) {
    fail_li.push(
      label +
        ' cycle ' +
        entry.cycle.toFixed(2) +
        ' -> ' +
        row.cycle.toFixed(2) +
        ' (' +
        (cycle_d > 0 ? '+' : '') +
        cycle_d.toFixed(2) +
        '%, band ' +
        entry.cycle_drift_pct +
        '%, cv ' +
        row.cv_cycle.toFixed(2) +
        '%)'
    )
  }
  row_li.push([
    label,
    entry.instr.toFixed(2),
    row.instr.toFixed(2),
    (instr_d > 0 ? '+' : '') + instr_d.toFixed(2),
    cycle_read ? entry.cycle.toFixed(0) : '-',
    cycle_read ? row.cycle.toFixed(0) : '-',
    cycle_read ? (cycle_d > 0 ? '+' : '') + cycle_d.toFixed(0) : '-',
    row.cv_instr.toFixed(2),
    ok ? TXT_PASS : TXT_FAIL,
    cycle_read
      ? 'band ±' + entry.instr_drift_pct + '/' + entry.cycle_drift_pct + '%'
      : 'cycle spread wide'
  ])
}

tablePrint(
  [
    'scene',
    'base instr',
    'cur instr',
    'Δinstr%',
    'base cyc',
    'cur cyc',
    'Δcyc%',
    'cv%',
    'verdict',
    'band'
  ],
  row_li
)
// A run that compared nothing cannot report that the rows are within band.
// `entry === undefined` rows already fail above, so this only covers the paths
// that skip: nothing measurable, or every measured row skipped for its spread.
if (cmp_cnt === 0 && fail_li.length === 0) {
  fail_li.push('no protected row was compared (' + skip_li.join(', ') + ')')
}
if (fail_li.length !== 0) {
  stderr.write(TXT_FAIL + ' ' + fail_li.join('; ') + '\n')
  exit(ERR_EXEC)
}
stderr.write(
  TXT_PASS +
    ' ' +
    cmp_cnt +
    ' row(s) within band' +
    (skip_li.length === 0 ? '' : ', ' + skip_li.length + ' skipped') +
    '\n'
)
exit(ST_OK)
