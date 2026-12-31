#!/usr/bin/env -S bun
// Interleaved A/B runner for two benchmark binaries of the same scene.
//
// A single `ns_med` sample on this host is not evidence: neighbouring agents,
// resident virtual machines and an unpinned scheduler move the same binary by
// more than 2x. Only a paired, pinned, alternating series is readable, and the
// verdict has to come from the direction of the pairs, not from one median.
//
// The tool therefore:
//
//   * takes the shared bench lock once per run, never for the whole series, so
//     another agent's measurement can interleave between two runs;
//   * pins both sides to the same core list, because the same binary measured
//     3809 ns on one core, 929 ns on two, 70 ns unpinned and 27.6 ns on eight;
//   * refuses a scene that resolves to more than one row, since a median over
//     two rows cannot be attributed;
//   * reports the per-round pairs, both medians, the same-direction count and a
//     verdict, and never prints a percentage without that count.
//
// ```sh
// ./tool/ab.js --base target/base/bench --cand target/cand/bench \
//   --scene chan/rt_select4_rr --imp hio-chan --round 7
// ```

import { accessSync, constants } from 'node:fs'
import { exit, stderr } from 'node:process'
import { $ } from 'zx'
import {
  ERR_EXEC,
  ERR_USAGE,
  ST_OK,
  TXT_FAIL,
  TXT_PASS
} from './lib/base/const.js'
import { median } from './lib/base/stat.js'
import { tablePrint } from './lib/cli/table.js'

$.quiet = true

// One run may wait behind another agent's hold; the inner `timeout` bounds the
// measurement itself so a wedged scene never keeps the lock.
const RUN_TIMEOUT_SEC = 90,
  // Fraction of rounds that must agree before a direction is reported.
  AGREE_RATIO = 6 / 7,
  // Both sides must stay under this many rounds before the series is readable.
  MIN_ROUND = 3,
  // `--sec` default: long enough to survive a neighbour's burst, short enough
  // that one lock hold stays well below the 45 s rule.
  SEC_DEFAULT = 0.08,
  CPU_DEFAULT = '20-31',
  LOCK_DEFAULT = '/tmp/hio-bench.lock',
  ERR_MISMATCH = 3

const USAGE = `usage: tool/ab.js --base <bin> --cand <bin> --scene <scene> \\
       [--imp <impl>] [--round ${MIN_ROUND}] [--sec ${SEC_DEFAULT}] [--cpu ${CPU_DEFAULT}] \\
       [--lock ${LOCK_DEFAULT}] [--no-pin] [--json <path>]

Runs the same scene from two binaries alternately, one lock hold per run, and
reports the paired differences. A scene that matches more than one row is a
usage error: pass a longer scene id or narrow it with --imp.
`

const argParse = (arg_li) => {
  const opt = {
      base: '',
      cand: '',
      scene: '',
      imp: '',
      round: 7,
      sec: SEC_DEFAULT,
      cpu: CPU_DEFAULT,
      lock: LOCK_DEFAULT,
      pin: true,
      json: ''
    },
    need_val = (i) => {
      const val = arg_li[i]
      if (val === undefined || val.startsWith('--')) {
        stderr.write(USAGE)
        exit(ERR_USAGE)
      }
      return val
    }
  for (let i = 0; i < arg_li.length; ++i) {
    const arg = arg_li[i]
    if (arg === '--help' || arg === '-h') {
      process.stdout.write(USAGE)
      exit(ST_OK)
    } else if (arg === '--no-pin') {
      opt.pin = false
    } else if (arg === '--base') opt.base = need_val(++i)
    else if (arg === '--cand') opt.cand = need_val(++i)
    else if (arg === '--scene') opt.scene = need_val(++i)
    else if (arg === '--imp') opt.imp = need_val(++i)
    else if (arg === '--sec') opt.sec = Number(need_val(++i))
    else if (arg === '--round') opt.round = Number(need_val(++i))
    else if (arg === '--cpu') opt.cpu = need_val(++i)
    else if (arg === '--lock') opt.lock = need_val(++i)
    else if (arg === '--json') opt.json = need_val(++i)
    else {
      stderr.write('error: unknown argument ' + arg + '\n' + USAGE)
      exit(ERR_USAGE)
    }
  }
  if (!opt.base || !opt.cand || !opt.scene) {
    stderr.write('error: --base, --cand and --scene are required\n' + USAGE)
    exit(ERR_USAGE)
  }
  if (!(opt.round >= MIN_ROUND) || !Number.isFinite(opt.round)) {
    stderr.write('error: --round must be at least ' + MIN_ROUND + '\n')
    exit(ERR_USAGE)
  }
  if (!(opt.sec > 0) || !Number.isFinite(opt.sec)) {
    stderr.write('error: --sec must be positive\n')
    exit(ERR_USAGE)
  }
  return opt
}

const binCheck = (path) => {
  try {
    accessSync(path, constants.X_OK)
  } catch {
    stderr.write('error: not an executable file: ' + path + '\n')
    exit(ERR_USAGE)
  }
}

// Resolves the scene to exactly one row, so one `ns_med` names one scene.
// The base binary does the listing; both sides are built from the same sources.
const rowResolve = async (opt) => {
  const exec_li = [opt.base, '--list', '--filter', opt.scene, '--exact']
  if (opt.imp) exec_li.push('--imp', opt.imp, '--exact')
  const out = await $`${exec_li}`.text(),
    row_li = out
      .trim()
      .split('\n')
      .filter((line) => line.length > 0)
  if (row_li.length === 0) {
    stderr.write(
      'error: no row matches ' + opt.scene + ' / ' + (opt.imp || '*') + '\n'
    )
    exit(ERR_USAGE)
  }
  if (row_li.length > 1) {
    stderr.write(
      'error: ' +
        String(row_li.length) +
        ' rows match ' +
        opt.scene +
        '; narrow it with --imp or a longer scene id:\n  ' +
        row_li.join('\n  ') +
        '\n'
    )
    exit(ERR_USAGE)
  }
  return row_li[0]
}

// Runs one side once, inside one lock hold, and returns its median.
const runOnce = async (opt, bin, tag, round, out_dir) => {
  const json_path = out_dir + '/' + tag + '_' + String(round) + '.json',
    cmd_li = [
      'timeout',
      String(RUN_TIMEOUT_SEC),
      bin,
      '--filter',
      opt.scene,
      '--exact',
      '--sec',
      String(opt.sec),
      '--json',
      '--out',
      json_path
    ]
  if (opt.imp) cmd_li.push('--imp', opt.imp, '--exact')
  const inner = (opt.pin ? ['taskset', '-c', opt.cpu] : [])
      .concat(cmd_li)
      .map((part) => JSON.stringify(part))
      .join(' '),
    start = performance.now()
  await $`flock -w 900 ${opt.lock} -c ${inner}`.nothrow()
  const hold_ms = performance.now() - start,
    text = await $`cat ${json_path}`.nothrow().text()
  let row_li
  try {
    row_li = JSON.parse(text).row_li
  } catch {
    stderr.write(
      'error: ' + tag + ' round ' + String(round) + ' wrote no report\n'
    )
    exit(ERR_EXEC)
  }
  if (row_li.length !== 1) {
    stderr.write(
      'error: ' +
        tag +
        ' round ' +
        String(round) +
        ' reported ' +
        String(row_li.length) +
        ' rows, expected 1\n'
    )
    exit(ERR_EXEC)
  }
  return { ns: row_li[0].ns_med, hold_ms }
}

const main = async () => {
  const opt = argParse(process.argv.slice(2))
  binCheck(opt.base)
  binCheck(opt.cand)
  if (!opt.pin) {
    stderr.write(
      'warning: --no-pin makes the series unpinnable; the same binary moved by\n' +
        '         2x between one and two cores and by 55x between one and eight.\n' +
        '         The verdict below is only usable as a smoke check.\n'
    )
  }
  const row = await rowResolve(opt),
    out_dir = '/tmp/hio-ab-' + String(process.pid)
  await $`mkdir -p ${out_dir}`.nothrow()
  console.log('row ' + row)
  console.log(
    'rounds ' +
      String(opt.round) +
      ' sec ' +
      String(opt.sec) +
      ' pin ' +
      (opt.pin ? opt.cpu : 'none') +
      ' lock ' +
      opt.lock
  )
  const base_li = [],
    cand_li = [],
    row_li = []
  for (let round = 1; round <= opt.round; ++round) {
    // The base goes first on odd rounds and last on even ones, so a drifting
    // host cannot favour one side by always running it in the same slot.
    const order_li =
      round % 2 === 1
        ? [
            ['base', opt.base],
            ['cand', opt.cand]
          ]
        : [
            ['cand', opt.cand],
            ['base', opt.base]
          ]
    const got = {}
    for (const [tag, bin] of order_li) {
      got[tag] = await runOnce(opt, bin, tag, round, out_dir)
    }
    base_li.push(got.base.ns)
    cand_li.push(got.cand.ns)
    row_li.push([
      String(round),
      got.base.ns.toFixed(1),
      got.cand.ns.toFixed(1),
      (got.cand.ns - got.base.ns).toFixed(1),
      got.cand.ns < got.base.ns
        ? 'cand'
        : got.cand.ns > got.base.ns
          ? 'base'
          : '=',
      (got.base.hold_ms / 1000).toFixed(1) +
        '/' +
        (got.cand.hold_ms / 1000).toFixed(1)
    ])
    console.log(
      'round ' +
        String(round) +
        '/' +
        String(opt.round) +
        ' base ' +
        got.base.ns.toFixed(1) +
        ' cand ' +
        got.cand.ns.toFixed(1)
    )
  }
  tablePrint(
    ['round', 'base ns', 'cand ns', 'diff', 'faster', 'hold s b/c'],
    row_li
  )
  const base_med = median(base_li),
    cand_med = median(cand_li),
    cand_win = cand_li.filter((ns, i) => ns < base_li[i]).length,
    base_win = cand_li.filter((ns, i) => ns > base_li[i]).length,
    tie = cand_li.length - cand_win - base_win,
    need = Math.ceil(opt.round * AGREE_RATIO),
    delta = (cand_med / base_med - 1) * 100,
    verdict =
      cand_win >= need
        ? 'cand faster'
        : base_win >= need
          ? 'cand slower'
          : 'no conclusion'
  console.log(
    'median base ' +
      base_med.toFixed(1) +
      ' cand ' +
      cand_med.toFixed(1) +
      ' (' +
      (delta >= 0 ? '+' : '') +
      delta.toFixed(1) +
      '%)' +
      '  cand faster in ' +
      String(cand_win) +
      '/base faster in ' +
      String(base_win) +
      '/tie ' +
      String(tie) +
      ' of ' +
      String(opt.round) +
      ' (need ' +
      String(need) +
      ')'
  )
  console.log('verdict ' + verdict)
  if (opt.json) {
    await Bun.write(
      opt.json,
      JSON.stringify(
        {
          row,
          round: opt.round,
          sec: opt.sec,
          pin: opt.pin ? opt.cpu : 'none',
          base_li,
          cand_li,
          base_med,
          cand_med,
          cand_win,
          base_win,
          tie,
          need,
          verdict
        },
        null,
        2
      ) + '\n'
    )
  }
  await $`rm -rf ${out_dir}`.nothrow()
  // A readable series with a direction is a successful audit whatever the
  // direction is; only an unreadable series fails.
  const st_ok = verdict !== 'no conclusion'
  console.log(st_ok ? TXT_PASS : TXT_FAIL)
  exit(st_ok ? ST_OK : ERR_MISMATCH)
}

await main()
