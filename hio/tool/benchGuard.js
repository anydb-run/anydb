#!/usr/bin/env -S bun
// Benchmark guard for the small-bound SC rule of `hio_chan`.
//
// `ASYNC_SC_MAX_BOUND` makes bounded async endpoints up to that capacity use
// the symmetric SC wake protocol so intermittent parks never pay a process-wide
// membarrier flush, while wider bounds (`> ASYNC_SC_MAX_BOUND`) keep the
// asymmetric pair. Both sides need a regression bar fixed in the repository:
//
//   * park rows (capacity 1) must not lose to their forced-asymmetric twins;
//   * throughput rows (capacity 100) follow SC when `cap <= ASYNC_SC_MAX_BOUND`
//     (matching their forced-SC twins) or beat forced-SC when `cap > ASYNC_SC_MAX_BOUND`
//     and the platform's light barrier is free.
//
// The tool builds `hio_bench` once, measures every row in its own process,
// alternates the protocol order over rounds and reports the median ratios.
// Results land in `target/bench/guard/<run_id>/<host>.json`; the exit status is
// non-zero as soon as one bound is violated.
//
// ```sh
// ./tool/benchGuard.js --round 3 --sec 0.2
// ```

import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { cpus, hostname } from 'node:os'
import { join } from 'node:path'
import { exit, stderr } from 'node:process'
import { $ } from 'zx'
import { ERR_EXEC, ROOT, ST_OK, TXT_FAIL, TXT_PASS } from './lib/base/const.js'
import { runIdNew } from './lib/base/id.js'
import { median } from './lib/base/stat.js'
import { benchExeEnsure } from './lib/build/benchExe.js'
import { cliPass, usageFail } from './lib/cli/arg.js'
import { tablePrint } from './lib/cli/table.js'
import { cleanAll } from './lib/proc/clean.js'
import { procRun } from './lib/proc/run.js'
import { sigTrap } from './lib/proc/signal.js'

$.verbose = 1

const USAGE =
    'usage: $0 [option...] [cargo arg...] [-- bench arg...]\n\n' +
    'Guard the capacity rule of `ASYNC_SC_MAX_BOUND`: park-dense endpoints\n' +
    'must beat their forced-asymmetric twins and capacity-100 endpoints must\n' +
    'match SC (when `cap <= ASYNC_SC_MAX_BOUND`) or beat it (when `cap > ASYNC_SC_MAX_BOUND`).\n\n' +
    'Cargo arguments before the first -- reach the `hio_bench` build; every\n' +
    'argument after it is appended to each bench run. The tool measures this\n' +
    'machine natively, like `tool/perfAudit.js`.',
  ROUND_DEFAULT = 3,
  SEC_DEFAULT = 0.2,
  PARK_RATIO_DEFAULT = 1.3,
  THROUGH_RATIO_DEFAULT = 1.15,
  IMP_AUTO = 'hio-chan',
  // The forcing twin differs by scene: the park rows compare against the
  // asymmetric pair, the throughput rows against the forced-SC pair.
  IMP_SC = 'hio-chan-sc',
  IMP_ASYM = 'hio-chan-asym',
  BOUND_SRC = ROOT + '/kernel/chan/src/shared.rs',
  BOUND_RE = /ASYNC_SC_MAX_BOUND\s*:\s*usize\s*=\s*(\d+)/,
  // Capacity of the park rows and of the throughput rows; they bracket the
  // bound, so a constant outside `(park, through)` contradicts the scenes.
  PARK_BOUND = 1,
  THROUGH_BOUND = 100,
  SCENE_LI = [
    {
      id: 'spsc_park',
      scene: 'chan/rt_spsc_park',
      sc: 'chan/rt_spsc_park_asym',
      imp_sc: IMP_ASYM,
      cap: PARK_BOUND,
      kind: 'park'
    },
    {
      id: 'mpsc4_park',
      scene: 'chan/rt_mpsc4_park',
      sc: 'chan/rt_mpsc4_park_asym',
      imp_sc: IMP_ASYM,
      cap: PARK_BOUND,
      kind: 'park'
    },
    {
      id: 'spsc_b100',
      scene: 'chan/rt_spsc_b100',
      sc: 'chan/rt_spsc_b100_sc',
      imp_sc: IMP_SC,
      cap: THROUGH_BOUND,
      kind: 'through'
    },
    {
      id: 'mpsc4_b100',
      scene: 'chan/rt_mpsc4_b100',
      sc: 'chan/rt_mpsc4_b100_sc',
      imp_sc: IMP_SC,
      cap: THROUGH_BOUND,
      kind: 'through'
    }
  ]

const [argv, build_li, run_li] = cliPass('tool/benchGuard.js', USAGE, (cli) =>
  cli
    .option('round', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: ROUND_DEFAULT,
      describe: 'measurement rounds; medians span all rounds'
    })
    .option('sec', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: SEC_DEFAULT,
      describe: 'seconds one timed sample aims for'
    })
    .option('park-ratio', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: PARK_RATIO_DEFAULT,
      describe: 'largest allowed park / forced-asymmetric median ratio'
    })
    .option('through-ratio', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: THROUGH_RATIO_DEFAULT,
      describe: 'smallest allowed forced-SC / throughput median ratio'
    })
    .option('exe', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'run this bench binary instead of building one'
    })
    .option('out', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'result directory, default target/bench/guard/<run_id>'
    })
)

const round_cnt = Number(argv.round),
  sec = Number(argv.sec),
  park_ratio = Number(argv['park-ratio']),
  through_ratio = Number(argv['through-ratio'])
if (!Number.isInteger(round_cnt) || round_cnt < 1) {
  usageFail('--round must be a positive integer')
}
if (!Number.isFinite(sec) || sec < 0.001 || sec > 1) {
  usageFail('--sec must be within 0.001 and 1')
}
if (!Number.isFinite(park_ratio) || park_ratio < 1) {
  usageFail('--park-ratio must be at least 1')
}
if (!Number.isFinite(through_ratio) || through_ratio < 1) {
  usageFail('--through-ratio must be at least 1')
}

const sigStopping = sigTrap(cleanAll)

/** Reads the constant under test; a guard cannot run without its bound. */
const boundRead = async () => {
  let text
  try {
    text = await readFile(BOUND_SRC, 'utf8')
  } catch (err) {
    stderr.write('error: cannot read ' + BOUND_SRC + ': ' + err.message + '\n')
    exit(ERR_EXEC)
  }
  const match = BOUND_RE.exec(text)
  if (!match) {
    stderr.write('error: ASYNC_SC_MAX_BOUND not found in ' + BOUND_SRC + '\n')
    exit(ERR_EXEC)
  }
  return Number(match[1])
}

/** A bound below the park capacity would flip the park guard's polarity. */
const boundCheck = (bound) => {
  for (const item of SCENE_LI) {
    if (item.kind === 'park' && item.cap > bound) {
      stderr.write(
        'error: ASYNC_SC_MAX_BOUND = ' +
          bound +
          ' contradicts the capacity-' +
          item.cap +
          ' park scene: it would be asymmetric\n'
      )
      exit(ERR_EXEC)
    }
  }
}

/** One bench process; returns the parsed report and keeps stderr for errors. */
const benchRun = async (exe, filter, imp) => {
  const out = await procRun(
    $({
      cwd: ROOT,
      nothrow: true,
      quiet: true
    })`${exe} --filter ${filter} --exact --imp ${imp} --sec ${String(sec)} --json ${run_li}`.nothrow()
  )
  if (out.exitCode !== 0 || out.signal !== null) {
    stderr.write(
      'error: bench failed for ' +
        filter +
        '/' +
        imp +
        ' (exit ' +
        out.exitCode +
        ')\n' +
        out.stderr.split('\n').slice(-20).join('\n') +
        '\n'
    )
    exit(ERR_EXEC)
  }
  const text = out.stdout,
    at = text.indexOf('{')
  if (at < 0) {
    stderr.write('error: bench printed no report for ' + filter + '\n')
    exit(ERR_EXEC)
  }
  return JSON.parse(text.slice(at))
}

/** Reads one exact row, failing when the case was skipped or not measured. */
const rowRead = (report, scene, imp) => {
  const row = report.row_li.find((r) => r.scene === scene && r.imp === imp)
  if (row === undefined) {
    stderr.write('error: no measured row ' + scene + '/' + imp + '\n')
    exit(ERR_EXEC)
  }
  if (row.meta.skip_reason) {
    stderr.write(
      'error: ' +
        scene +
        '/' +
        imp +
        ' was skipped: ' +
        row.meta.skip_reason +
        '\n'
    )
    exit(ERR_EXEC)
  }
  if (!(row.ns_med > 0)) {
    stderr.write('error: ' + scene + '/' + imp + ' has no timing\n')
    exit(ERR_EXEC)
  }
  return row
}

/** Measures one pair; the auto row is first in its own process, and the forced
 * SC row is first in a separate one, so neither inherits the other's warm-up.
 */
const pairRun = async (exe, item, reverse) => {
  const auto_job = { scene: item.scene, imp: IMP_AUTO, filter: item.scene },
    sc_job = { scene: item.sc, imp: item.imp_sc, filter: item.sc },
    job_li = reverse ? [sc_job, auto_job] : [auto_job, sc_job],
    ns = {}
  let light_free
  for (const job of job_li) {
    const report = await benchRun(exe, job.filter, job.imp)
    ns[job.scene] = rowRead(report, job.scene, job.imp).ns_med
    light_free = report.meta.light_barrier_free ?? light_free
  }
  return { auto: ns[item.scene], sc: ns[item.sc], light_free }
}

const bound = await boundRead()
boundCheck(bound)
// A performance guard must measure the host build: a cross target or a musl
// triple would answer a different question than the native one.
const exe = await benchExeEnsure(argv.exe, build_li)

const sample_li = SCENE_LI.map((item) => ({
    item,
    auto_li: [],
    sc_li: [],
    light_free: undefined
  })),
  loop_start = Date.now()
for (let round = 0; round < round_cnt; ++round) {
  if (sigStopping()) exit(ERR_EXEC)
  for (let i = 0; i < sample_li.length; ++i) {
    const sample = sample_li[i],
      res = await pairRun(exe, sample.item, (round + i) % 2 === 1)
    sample.auto_li.push(res.auto)
    sample.sc_li.push(res.sc)
    sample.light_free = res.light_free ?? sample.light_free
    stderr.write(
      'round ' +
        (round + 1) +
        '/' +
        round_cnt +
        ' ' +
        sample.item.id +
        ' auto ' +
        res.auto.toFixed(1) +
        ' ns sc ' +
        res.sc.toFixed(1) +
        ' ns\n'
    )
  }
}

const light_free = sample_li.every((s) => s.light_free !== false),
  row_li = [],
  fail_li = []
for (const sample of sample_li) {
  const { item } = sample,
    auto = median(sample.auto_li),
    sc = median(sample.sc_li)
  let value, bar, ok, note
  if (item.kind === 'park') {
    value = auto / sc
    bar = park_ratio
    ok = value <= bar
    note = 'auto / asym <= ' + bar
  } else if (item.cap <= bound) {
    value = auto / sc
    bar = through_ratio
    ok = value <= bar
    note = 'auto / sc <= ' + bar
  } else if (!light_free) {
    value = sc / auto
    bar = through_ratio
    ok = true
    note = 'skipped, light barrier not free'
  } else {
    value = sc / auto
    bar = through_ratio
    ok = value >= bar
    note = 'sc / auto >= ' + bar
  }
  if (!ok) fail_li.push(item.id + ' ' + value.toFixed(3) + ' (bar ' + bar + ')')
  row_li.push([
    item.id,
    item.cap.toString(),
    auto.toFixed(1),
    sc.toFixed(1),
    value.toFixed(3),
    ok ? TXT_PASS : TXT_FAIL,
    note
  ])
}

const out_dir =
    argv.out === ''
      ? join(ROOT, 'target', 'bench', 'guard', runIdNew())
      : argv.out,
  summary = {
    host: hostname(),
    os: process.platform,
    arch: process.arch,
    cpu: cpus().length,
    time: new Date().toISOString(),
    elapsed_s: (Date.now() - loop_start) / 1000,
    round: round_cnt,
    sec,
    bound,
    light_barrier_free: light_free,
    park_ratio_max: park_ratio,
    through_ratio_min: through_ratio,
    row_li: sample_li.map((sample) => ({
      id: sample.item.id,
      cap: sample.item.cap,
      kind: sample.item.kind,
      auto_ns: median(sample.auto_li),
      sc_ns: median(sample.sc_li),
      auto_li: sample.auto_li,
      sc_li: sample.sc_li
    })),
    pass: fail_li.length === 0
  }
await mkdir(out_dir, { recursive: true })
const out_path = join(out_dir, hostname() + '.json')
await writeFile(out_path, JSON.stringify(summary, null, 2) + '\n')

tablePrint(
  ['scene', 'cap', 'auto ns', 'ctrl ns', 'ratio', 'verdict', 'bar'],
  row_li
)
console.log(
  'bound ' +
    bound +
    ', light barrier free ' +
    light_free +
    ', ' +
    round_cnt +
    ' round(s) in ' +
    summary.elapsed_s.toFixed(1) +
    ' s'
)
console.log('==> ' + out_path)
if (fail_li.length !== 0) {
  stderr.write(TXT_FAIL + ' ' + fail_li.join('; ') + '\n')
  exit(ERR_EXEC)
}
stderr.write(TXT_PASS + ' capacity rule holds\n')
exit(ST_OK)
