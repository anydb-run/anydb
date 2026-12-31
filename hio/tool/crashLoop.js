#!/usr/bin/env -S bun
// Crash loop: run one test target until a round exits non-zero, then keep the
// evidence. A SIGSEGV shows up as an exit status without libtest output, so the
// full stdout, stderr and a replay under the debugger are written next to a
// JSON summary of the failing round.
//
// The build happens once. Every later round launches the produced binary
// directly, which is what makes a one-in-fifteen race reproducible: a test
// runner that rebuilds or re-lists cases adds enough time to hide the window.
//
// ```sh
// ./tool/crashLoop.js --round 100 -- --ignored --nocapture
// ./tool/crashLoop.js --exe target/release/examples/bench --round 50 -- \
//   --filter chan/mpmc8_unbounded --imp hio --sec 0.2
// ```

import { mkdir, writeFile } from 'node:fs/promises'
import { hostname } from 'node:os'
import { join } from 'node:path'
import { exit, stderr } from 'node:process'
import { $, which } from 'zx'
import {
  ERR_EXEC,
  ERR_USAGE,
  ROOT,
  ST_OK,
  TXT_FAIL,
  TXT_PASS
} from './lib/base/const.js'
import { fileSize, pathExist } from './lib/base/fs.js'
import { runIdNew } from './lib/base/id.js'
import { artifactParse, diagPrint } from './lib/build/cargo.js'
import { cliPass, usageFail } from './lib/cli/arg.js'
import { cleanAll } from './lib/proc/clean.js'
import { jsonLog } from './lib/proc/log.js'
import { procRun } from './lib/proc/run.js'
import { sigTrap } from './lib/proc/signal.js'

$.verbose = 1

const USAGE =
    'usage: $0 [option...] [cargo arg...] [-- test arg...]\n\n' +
    'Build a test target once, then run it repeatedly until a round fails.\n' +
    'A failure keeps the round logs and a JSON summary under target/crash/.\n\n' +
    'Cargo arguments before the first -- reach `cargo test --no-run`; every\n' +
    'argument after it is appended to each test binary run. `--round 0` loops\n' +
    'until a failure or a stop signal.',
  ROUND_DEFAULT = 20,
  TIMEOUT_DEFAULT = 300,
  TAIL_LINE_CNT = 40,
  // A timeout kill arrives as SIGTERM too, so elapsed time is the only way to
  // tell a wedged round from an externally delivered signal.
  TIMEOUT_SLACK_MS = 1000

const [argv, build_li, run_li] = cliPass('tool/crashLoop.js', USAGE, (cli) =>
  cli
    .option('package', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: 'hio_queue',
      describe: 'crate that owns the test target'
    })
    .option('test', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: 'seg_reclaim',
      describe: '--test target, empty to accept the single built one'
    })
    .option('exe', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'run this binary instead of building a test target'
    })
    .option('round', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: ROUND_DEFAULT,
      describe: 'rounds to run; zero loops until a failure or a signal'
    })
    .option('timeout', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: TIMEOUT_DEFAULT,
      describe: 'seconds one round may run before it is killed'
    })
    .option('gdb', {
      type: 'boolean',
      default: false,
      describe: 'replay the failing round under gdb and keep all backtraces'
    })
    .option('log-all', {
      type: 'boolean',
      default: false,
      describe: 'keep the logs of passing rounds as well'
    })
    .option('out', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'evidence directory, default target/crash/<run_id>'
    })
)

// `parse-numbers` is off in `cliPass` so forwarded arguments survive verbatim,
// which also leaves the typed options as strings.
const round_cnt = Number(argv.round),
  timeout_s = Number(argv.timeout)
if (
  !Number.isInteger(round_cnt) ||
  round_cnt < 0 ||
  !Number.isFinite(timeout_s) ||
  timeout_s <= 0
) {
  usageFail('--round must be a non-negative integer and --timeout positive')
}

const out_dir =
    argv.out === '' ? join(ROOT, 'target', 'crash', runIdNew()) : argv.out,
  sigStopping = sigTrap(cleanAll)

/** Builds the test target once and returns the executable to loop. */
const exeBuild = async () => {
  console.log('==> build test target ' + argv.package + '/' + argv.test)
  const test_li = argv.test === '' ? [] : ['--test', argv.test],
    out = await procRun(
      $({
        cwd: ROOT,
        log: jsonLog
      })`cargo test --no-run --message-format=json ${build_li} -p ${argv.package} ${test_li}`.nothrow()
    ),
    code = out.exitCode ?? ERR_EXEC,
    { exe_li, diag_li } = artifactParse(out.stdout, 'test', '', argv.test)
  diagPrint(diag_li)
  if (code !== ST_OK) exit(code)
  if (exe_li.length === 0) {
    stderr.write('error: cargo produced no test executable\n')
    exit(ERR_EXEC)
  }
  if (exe_li.length > 1) {
    stderr.write(
      'error: several test executables matched (' +
        exe_li.length +
        '); pass --test or --exe\n'
    )
    exit(ERR_USAGE)
  }
  return exe_li[0]
}

const exe = argv.exe === '' ? await exeBuild() : argv.exe
if (!(await pathExist(exe))) {
  stderr.write('error: executable not found: ' + exe + '\n')
  exit(ERR_EXEC)
}

/** Result of one direct binary run, with its captured streams kept in memory. */
const roundRun = async (bin, arg_li, timeout_s) => {
  const started = Date.now(),
    out = await procRun(
      $({
        cwd: ROOT,
        nothrow: true,
        quiet: true,
        timeout: `${timeout_s}s`
      })`${bin} ${arg_li}`.nothrow()
    )
  return {
    code: out.exitCode,
    signal: out.signal,
    elapsed_ms: Date.now() - started,
    stdout: out.stdout,
    stderr: out.stderr
  }
}

/** True when the round left cleanly; every other shape is a finding. */
const roundOk = (res) => res.code === 0 && res.signal === null

/** Classifies a failure into one of the shapes worth reporting. */
const failKind = (res, timeout_s) => {
  if (res.signal !== null) {
    return res.elapsed_ms >= timeout_s * 1000 - TIMEOUT_SLACK_MS
      ? 'timeout'
      : 'signal ' + res.signal
  }
  return res.code === 101 ? 'panic' : 'exit ' + res.code
}

const dirMake = async () => {
  await mkdir(out_dir, { recursive: true })
}

const tailText = (text) => {
  const line_li = text.split('\n').filter((line) => line !== '')
  return line_li.slice(-TAIL_LINE_CNT).join('\n')
}

/** Runs the debugger replay and returns its log text, empty when unavailable. */
const gdbLog = async (bin, arg_li, timeout_s) => {
  const gdb = await which('gdb', { nothrow: true })
  if (!gdb) {
    stderr.write('warning: --gdb requested but gdb is not installed\n')
    return ''
  }
  console.log('==> replay under gdb')
  const out = await procRun(
    $({
      cwd: ROOT,
      nothrow: true,
      quiet: true,
      timeout: `${timeout_s * 2}s`
    })`${gdb} -batch -nx ${[
      '-ex',
      'set pagination off',
      '-ex',
      'set confirm off',
      '-ex',
      'run',
      '-ex',
      'thread apply all bt',
      '--args',
      bin,
      ...arg_li
    ]}`.nothrow()
  )
  return out.stdout + (out.stderr === '' ? '' : '\n== stderr ==\n' + out.stderr)
}

/** Persists one round and returns its summary. */
const roundSave = async (idx, res, kind, replay) => {
  await dirMake()
  const stem = join(out_dir, 'round-' + String(idx)),
    stdout_path = stem + '.stdout.log',
    stderr_path = stem + '.stderr.log',
    summary_path = stem + '.json'
  await Promise.all([
    writeFile(stdout_path, res.stdout),
    writeFile(stderr_path, res.stderr)
  ])
  const replay_path = replay === '' ? '' : stem + '.gdb.log'
  if (replay_path !== '') await writeFile(replay_path, replay)
  const summary = {
    round: idx,
    kind,
    exe,
    arg_li: run_li,
    code: res.code,
    signal: res.signal,
    elapsed_ms: res.elapsed_ms,
    host: hostname(),
    stdout_byte: await fileSize(stdout_path),
    stderr_byte: await fileSize(stderr_path),
    gdb_log: replay_path
  }
  await writeFile(summary_path, JSON.stringify(summary, null, 2) + '\n')
  return summary
}

const loopStart = Date.now()
let idx = 0
for (;;) {
  if (sigStopping()) exit(ERR_EXEC)
  if (round_cnt !== 0 && idx >= round_cnt) break
  ++idx
  const res = await roundRun(exe, run_li, timeout_s)
  if (roundOk(res)) {
    if (argv['log-all']) await roundSave(idx, res, 'pass', '')
    stderr.write(
      'round ' +
        idx +
        (round_cnt === 0 ? '' : '/' + round_cnt) +
        ' pass ' +
        res.elapsed_ms +
        ' ms\n'
    )
    continue
  }
  const kind = failKind(res, timeout_s),
    replay = argv.gdb ? await gdbLog(exe, run_li, timeout_s) : '',
    summary = await roundSave(idx, res, kind, replay),
    sec = (Date.now() - loopStart) / 1000
  stderr.write(
    '\n' +
      TXT_FAIL +
      ' round ' +
      idx +
      ': ' +
      kind +
      ' after ' +
      res.elapsed_ms +
      ' ms (total ' +
      sec.toFixed(1) +
      ' s)\n==> ' +
      out_dir +
      '\n'
  )
  const out_tail = tailText(res.stdout),
    err_tail = tailText(res.stderr)
  if (out_tail !== '') stderr.write('--- stdout tail ---\n' + out_tail + '\n')
  if (err_tail !== '') stderr.write('--- stderr tail ---\n' + err_tail + '\n')
  console.log(JSON.stringify(summary))
  exit(ERR_EXEC)
}

stderr.write(
  TXT_PASS +
    ' ' +
    idx +
    ' round' +
    (idx === 1 ? '' : 's') +
    ' clean in ' +
    ((Date.now() - loopStart) / 1000).toFixed(1) +
    ' s\n'
)
exit(ST_OK)
