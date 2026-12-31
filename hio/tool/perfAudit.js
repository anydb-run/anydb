#!/usr/bin/env -S bun
// Process level performance audit: cold start latency, machine code, static
// instruction scheduling and system call profile of the hio benchmark suite.
//
// The tool always compiles and measures on the current machine: a cross built
// artifact cannot answer a performance question. There is no shared remote
// route yet, so a remote host runs this script natively over SSH; the tool run
// wrappers (`tool/testRun.js`) do not dispatch it today.
//
// Results land in `target/perf/<run_id>/<host>/`; intermediate files use a
// scratch directory that is removed on normal exit and on a signal.

import read from '@1-/read'
import { mkdir, writeFile } from 'node:fs/promises'
import { hostname } from 'node:os'
import { join } from 'node:path'
import { exit, stderr } from 'node:process'
import { $, quote } from 'zx'
import {
  ERR_EXEC,
  ROOT,
  ST_OK,
  TRIPLE_LOCAL,
  TXT_PASS
} from './lib/base/const.js'
import { dirRm, pathName, tmpDirNew } from './lib/base/fs.js'
import { runIdNew } from './lib/base/id.js'
import { benchExeBuild } from './lib/build/benchExe.js'
import { artifactBuild } from './lib/build/cargo.js'
import { symbolTextMap } from './lib/build/disasm.js'
import { cliPass, usageFail } from './lib/cli/arg.js'
import { tablePrint } from './lib/cli/table.js'
import { cleanAdd, cleanAll } from './lib/proc/clean.js'
import { binCheck, procRun } from './lib/proc/run.js'
import { sigTrap } from './lib/proc/signal.js'

$.verbose = 1

const USAGE =
    'usage: $0 <hyperfine|asm|mca|strace> [option...]\n\n' +
    'Profile the hio benchmark suite on this machine. Results are written to\n' +
    'target/perf/<run_id>/<host>/. Run it natively on a remote host over SSH so\n' +
    'the build stays native to that machine; no shared remote route is wired.\n\n' +
    '  hyperfine  cold start latency of net/tcp_conn_rate and fs/open_close\n' +
    '  asm        objdump extraction of one or more symbols\n' +
    '  mca        llvm-mca bottleneck report of one or more symbols\n' +
    '  strace     system call counts of one scene and implementation',
  SUB_LI = ['hyperfine', 'asm', 'mca', 'strace'],
  // Cold start scenes: connection churn and open-close pay process and runtime
  // start up rather than steady state throughput.
  SCENE_LI = ['net/tcp_conn_rate', 'fs/open_close'],
  IMP_LI = ['hio', 'std', 'compio', 'monoio'],
  SYMBOL_DEFAULT =
    'hot_spawn_local_poll,hot_timer_arm_cancel,hot_tcp_managed_read,hot_local_buf_slice,hot_req_pool_borrow_return,hot_tls_in_place_decrypt,hot_chan_same_core_wake',
  STRACE_EVENT =
    'epoll_wait,epoll_pwait2,io_uring_enter,io_uring_setup,read,write,recvfrom,sendto,futex,membarrier',
  // The drop_caches prepare step needs root; the probe below degrades to a
  // longer warmup when the kernel refuses it.
  PREP = 'sync; echo 3 > /proc/sys/vm/drop_caches',
  RUNS_DEFAULT = 20,
  WARMUP_DEFAULT = 3,
  WARMUP_FALLBACK = 5,
  RUN_SEC = '0.001',
  STRACE_SEC = '0.05',
  STRACE_LIMIT = '10s',
  HOST = hostname(),
  ERR_SKIP = 5,
  // Assembly input of llvm-mca and the hyperfine export both stay inside the
  // scratch directory until the report is complete.
  SAFE_RE = /[^0-9A-Za-z_-]/g

const [argv, arg_li] = cliPass('tool/perfAudit.js', USAGE, (cli) =>
  cli
    .option('package', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: 'hio',
      describe: 'crate that owns the benchmark artifact'
    })
    .option('bench', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: 'audit_atomic',
      describe: '[[bench]] target of --package'
    })
    .option('example', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: '',
      describe: 'example target instead of --bench'
    })
    .option('profile', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: 'bench',
      describe: 'cargo profile of the assembly artifact'
    })
    .option('features', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: 'full',
      describe: 'cargo --features of the built artifact (empty to omit)'
    })
    .option('symbol', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: SYMBOL_DEFAULT,
      describe: 'comma separated symbols for asm and mca'
    })
    .option('cpu', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: 'native',
      describe: 'llvm-mca -mcpu value'
    })
    .option('scene', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: SCENE_LI[0],
      describe: 'scene of the strace subcommand'
    })
    .option('imp', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: 'hio',
      describe: 'implementation of the strace subcommand'
    })
    .option('runs', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: RUNS_DEFAULT,
      describe: 'hyperfine timed runs'
    })
    .option('warmup', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: WARMUP_DEFAULT,
      describe: 'hyperfine warmup runs'
    })
)

if (arg_li.length !== 1 || !SUB_LI.includes(arg_li[0])) {
  usageFail('expected exactly one subcommand: ' + SUB_LI.join('|'))
}
const SUB = arg_li[0]
if (TRIPLE_LOCAL === '') {
  stderr.write('error: cannot derive the native target triple of this host\n')
  exit(ERR_EXEC)
}

const symbol_li = argv.symbol
  .split(',')
  .map((symbol) => symbol.trim())
  .filter((symbol) => symbol !== '')
if (!Number.isInteger(argv.runs) || argv.runs < 1)
  usageFail('--runs must be a positive integer')
if (!Number.isInteger(argv.warmup) || argv.warmup < 0)
  usageFail('--warmup must be a non-negative integer')
if (symbol_li.length === 0) usageFail('--symbol must name at least one symbol')

const symbolSafe = (symbol) => symbol.replace(SAFE_RE, '_'),
  run_id = runIdNew(),
  out_dir = join(ROOT, 'target', 'perf', run_id, HOST),
  sigStopping = sigTrap(cleanAll),
  work_dir = await tmpDirNew('hio_perf_')

// Scratch files live outside the report directory and never outlive the run.
cleanAdd(() => dirRm(work_dir))

let fail_code = ST_OK
const runLocal = (exe, cmd_arg_li) =>
    procRun($({ cwd: ROOT })`${exe} ${cmd_arg_li}`.nothrow()),
  runLocalText = (cmd_text) =>
    procRun($({ cwd: ROOT })`sh -c ${cmd_text}`.nothrow()),
  // One bench example binary serves hyperfine and strace; building it lazily
  // keeps a single subcommand from paying for an unused compile.
  benchEnsure = (() => {
    let promise
    return () => {
      promise ??= benchExeBuild([], ['--all-features'])
      return promise
    }
  })(),
  // Assembly artifact of one symbol, shared by `asm` and `mca`.
  //
  // `cargo asm` only builds the lib target, and every hot symbol lives in the
  // `[[bench]]` target, so the artifact is built with cargo and the symbols are
  // extracted from one `objdump -d --no-show-raw-insn` pass whose instruction
  // lines already parse as bare assembly.
  benchTextEnsure = (() => {
    let promise
    return () => {
      promise ??= (async () => {
        const kind_arg = argv.example === '' ? '--bench' : '--example',
          kind_name = argv.example === '' ? argv.bench : argv.example,
          feature_li = argv.features === '' ? [] : ['--features', argv.features]
        console.log(`==> build ${argv.package} ${kind_name}`)
        // The argument list reaches cargo as an argv array, so the `--config`
        // value keeps its inner quotes without shell mangling.
        const { code, exe } = await artifactBuild(
          TRIPLE_LOCAL,
          [
            '-p',
            argv.package,
            kind_arg,
            kind_name,
            ...feature_li,
            '--config',
            `profile.${argv.profile}.strip="none"`
          ],
          argv.example === '' ? 'bench' : 'example',
          kind_name,
          argv.profile
        )
        if (code !== ST_OK || exe === '') {
          return { code, text_map: new Map() }
        }
        const { code: disasm_code, text_map, err } = await symbolTextMap(exe)
        if (disasm_code !== ST_OK) {
          stderr.write(`error: objdump failed for ${exe}\n${err}`)
          return { code: disasm_code, text_map }
        }
        return { code: ST_OK, text_map }
      })()
      return promise
    }
  })(),
  asmText = async (symbol) => {
    const { code, text_map } = await benchTextEnsure()
    if (code !== ST_OK) return { code, text: '', err: '' }
    const matched_li = [...text_map.keys()].filter((label) =>
      label.includes(symbol)
    )
    if (matched_li.length === 0) {
      return {
        code: ERR_EXEC,
        text: '',
        err: `symbol not found in the disassembly of ${argv.package}`
      }
    }
    // llvm-mca parses AT&T on x86; llvm-objdump prints AT&T there by default,
    // and the aarch64 listing is the GNU syntax llvm-mca accepts as is.
    return { code: ST_OK, text: text_map.get(matched_li[0]), err: '' }
  },
  // Registry dump of every `(scene, imp)` this binary knows, with the reason
  // the host cannot measure it. `opt::run` panics when the filter selects no
  // measurable case, so availability cannot be probed by running a row.
  listMap = async (exe) => {
    const out = await runLocal(exe, ['--list', '--json']),
      code = out.exitCode ?? ERR_EXEC
    if (code !== ST_OK) return { code, map: new Map() }
    let row_li
    try {
      row_li = JSON.parse(out.stdout)
    } catch {
      return { code: ERR_EXEC, map: new Map() }
    }
    return {
      code: ST_OK,
      map: new Map(row_li.map((row) => [row.scene + '/' + row.imp, row]))
    }
  },
  // Skip reason of one row resolved from that table; `''` when measurable.
  probeSkip = (map, scene, imp) => {
    const entry = map.get(scene + '/' + imp)
    if (entry === undefined) return 'not registered'
    return entry.available ? '' : entry.skip_reason || 'unavailable'
  },
  prepOk = async () => {
    const out = await runLocalText(PREP)
    return out.exitCode === ST_OK
  },
  hyperfineRun = async () => {
    const { code, exe } = await benchEnsure()
    if (code !== ST_OK) {
      fail_code = code
      return
    }
    const has_prep = await prepOk(),
      warmup = has_prep ? Number(argv.warmup) : WARMUP_FALLBACK,
      cmd_li = [],
      { code: list_code, map } = await listMap(exe)
    if (list_code !== ST_OK) {
      stderr.write(`error: bench --list failed (exit ${list_code})\n`)
      fail_code = list_code
      return
    }
    for (const scene of SCENE_LI) {
      for (const imp of IMP_LI) {
        const reason = probeSkip(map, scene, imp)
        if (reason !== '') {
          console.log(`skip hyperfine ${scene} ${imp}: ${reason}`)
          continue
        }
        cmd_li.push([
          scene,
          imp,
          `${quote(exe)} --json --filter ${quote(scene)} --imp ${quote(imp)} --exact --sec ${RUN_SEC}`
        ])
      }
    }
    if (cmd_li.length === 0) {
      stderr.write('error: no hyperfine row is measurable on this host\n')
      fail_code = ERR_EXEC
      return
    }
    const json_path = join(out_dir, 'hyperfine.json'),
      run_arg_li = [
        '--warmup',
        String(warmup),
        '--runs',
        String(argv.runs),
        '--export-json',
        json_path
      ]
    if (has_prep) run_arg_li.push('--prepare', PREP)
    run_arg_li.push(...cmd_li.map(([, , cmd]) => cmd))
    console.log(
      `==> hyperfine ${cmd_li.length} command(s), warmup ${warmup}${has_prep ? ', drop_caches' : ''}`
    )
    const out = await procRun(
      $({ cwd: ROOT })`hyperfine ${run_arg_li}`.nothrow()
    )
    if (out.exitCode !== ST_OK) {
      fail_code = out.exitCode ?? ERR_EXEC
      return
    }
    const result_li = JSON.parse(await read(json_path)).results,
      // Hyperfine 1.19 moved the statistics under `summary`; older exports put
      // the median directly on the result.
      medianSec = (result) =>
        result.summary?.time_wall_clock?.median ?? result.median ?? NaN,
      row_li = result_li.map((result, idx) => [
        cmd_li[idx][0],
        cmd_li[idx][1],
        (medianSec(result) * 1000).toFixed(1) + ' ms',
        TXT_PASS
      ])
    console.log('')
    tablePrint(['scene', 'impl', 'median', 'result'], row_li)
  },
  asmRun = async () => {
    await mkdir(join(out_dir, 'asm'), { recursive: true })
    for (const symbol of symbol_li) {
      console.log('==> asm ' + symbol)
      const { code, text, err } = await asmText(symbol)
      if (code !== ST_OK || text.trim() === '') {
        stderr.write(
          `error: asm extraction failed for ${symbol} (exit ${code})\n${err}`
        )
        fail_code = code === ST_OK ? ERR_EXEC : code
        continue
      }
      await writeFile(join(out_dir, 'asm', symbolSafe(symbol) + '.s'), text)
    }
  },
  mcaRun = async () => {
    await mkdir(join(out_dir, 'mca'), { recursive: true })
    for (const symbol of symbol_li) {
      console.log('==> mca ' + symbol)
      const { code, text, err } = await asmText(symbol)
      if (code !== ST_OK || text.trim() === '') {
        stderr.write(
          `error: asm extraction failed for ${symbol} (exit ${code})\n${err}`
        )
        fail_code = code === ST_OK ? ERR_EXEC : code
        continue
      }
      const asm_path = join(work_dir, symbolSafe(symbol) + '.s')
      await writeFile(asm_path, text)
      // Symbol names and directives are not instructions; skipping the lines
      // llvm-mca cannot parse keeps the schedulable body analyzable.
      const base_li = [
          '--iterations=100',
          '--skip-unsupported-instructions=parse-failure',
          asm_path
        ],
        cpu_li = ['--mcpu=' + argv.cpu]
      let out = await procRun(
        $({ cwd: ROOT })`llvm-mca ${cpu_li} ${base_li}`.nothrow()
      )
      if (out.exitCode !== ST_OK && argv.cpu === 'native') {
        // Some LLVM builds reject `-mcpu`, so the generic schedule is the
        // fallback rather than a failed audit.
        out = await procRun($({ cwd: ROOT })`llvm-mca ${base_li}`.nothrow())
      }
      if (out.exitCode !== ST_OK) {
        stderr.write(
          `error: llvm-mca failed for ${symbol} (exit ${out.exitCode ?? ERR_EXEC})\n${out.stderr}`
        )
        fail_code = out.exitCode ?? ERR_EXEC
        continue
      }
      await writeFile(
        join(out_dir, 'mca', symbolSafe(symbol) + '.txt'),
        out.stdout
      )
    }
  },
  straceRun = async () => {
    const { code, exe } = await benchEnsure()
    if (code !== ST_OK) {
      fail_code = code
      return
    }
    const { scene, imp } = argv,
      { code: list_code, map } = await listMap(exe)
    if (list_code !== ST_OK) {
      stderr.write(`error: bench --list failed (exit ${list_code})\n`)
      fail_code = list_code
      return
    }
    const reason = probeSkip(map, scene, imp)
    if (reason !== '') {
      stderr.write(`error: ${scene} ${imp} is not measurable: ${reason}\n`)
      fail_code = ERR_SKIP
      return
    }
    await mkdir(join(out_dir, 'strace'), { recursive: true })
    console.log(`==> strace ${scene} ${imp}`)
    const out = await runLocal('strace', [
      '-c',
      '-f',
      '-e',
      'trace=' + STRACE_EVENT,
      'timeout',
      STRACE_LIMIT,
      exe,
      '--json',
      '--filter',
      scene,
      '--imp',
      imp,
      '--exact',
      '--sec',
      STRACE_SEC
    ])
    await writeFile(
      join(out_dir, 'strace', symbolSafe(scene + '_' + imp) + '.txt'),
      out.stderr + out.stdout
    )
    // `timeout` reports 124 when it stops a still running trace, which is a
    // valid steady state window rather than an audit failure.
    if (out.exitCode !== ST_OK && out.exitCode !== 124) {
      fail_code = out.exitCode ?? ERR_EXEC
    }
  }

try {
  // Only the report root is created up front; each subcommand makes its own
  // output directory when it actually writes there.
  await mkdir(out_dir, { recursive: true })
  await writeFile(
    join(out_dir, 'meta.json'),
    JSON.stringify(
      {
        run_id,
        host: HOST,
        target: TRIPLE_LOCAL,
        sub: SUB,
        package: argv.package,
        bench: argv.bench,
        example: argv.example,
        profile: argv.profile,
        cpu: argv.cpu,
        symbol_li,
        scene: argv.scene,
        imp: argv.imp
      },
      null,
      2
    )
  )
  await binCheck(
    SUB === 'hyperfine'
      ? ['cargo', 'hyperfine']
      : SUB === 'strace'
        ? ['cargo', 'strace', 'timeout']
        : SUB === 'mca'
          ? ['cargo', 'llvm-mca']
          : ['cargo']
  )
  if (SUB === 'hyperfine') await hyperfineRun()
  else if (SUB === 'asm') await asmRun()
  else if (SUB === 'mca') await mcaRun()
  else await straceRun()
} finally {
  if (!sigStopping()) await cleanAll()
}

if (sigStopping()) await new Promise(() => {})

console.log('\n==> perf audit output: ' + out_dir)
if (fail_code !== ST_OK) {
  stderr.write('\nerror: perf audit failed\n')
  exit(fail_code)
}
console.log('==> perf audit passed: ' + SUB + ' ' + pathName(out_dir))
