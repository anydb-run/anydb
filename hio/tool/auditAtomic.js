#!/usr/bin/env -S bun
// Disassemble the release machine code of every hot path symbol and fail on any
// atomic instruction. Optional `--perf` samples the same binary on the Linux
// hosts with hardware performance counters.
//
// The bench target `hio/benches/audit_atomic.rs` hosts one `#[inline(never)]`
// symbol per hot path, so the symbol survives fat LTO and keeps its own
// instruction range. The release strip is disabled for this audit only.

import { join } from 'node:path'
import { exit, stderr } from 'node:process'
import { SCENE_BENCH } from '@i18n.site/rs.action/const.js'
import { $, quote } from 'zx'
import {
  ERR_EXEC,
  OS_LINUX,
  ROOT,
  ST_OK,
  TXT_FAIL,
  TXT_PASS
} from './lib/base/const.js'
import { linkOrCopy, pathExist, pathName } from './lib/base/fs.js'
import { runIdNew } from './lib/base/id.js'
import { artifactBuild } from './lib/build/cargo.js'
import {
  atomicScan,
  blockParse,
  disasmRun,
  objdumpFind
} from './lib/build/disasm.js'
import { cliPass, usageFail } from './lib/cli/arg.js'
import { tablePrint } from './lib/cli/table.js'
import { hostLoad } from './lib/host/host.js'
import { remotePut, remoteSh, remoteStageNew } from './lib/net/remote.js'
import { cleanAll } from './lib/proc/clean.js'
import { hostLog } from './lib/proc/log.js'
import { binCheck, procRun } from './lib/proc/run.js'
import { sigTrap } from './lib/proc/signal.js'

$.verbose = 1

const USAGE =
    'usage: $0 [option...] [-- audit arg...]\n\n' +
    'Disassemble every hot path symbol of the release bench artifact and fail\n' +
    'on any atomic instruction. With --perf, sample the same binary on the\n' +
    'Linux hosts.\n\n' +
    'Every argument after the first -- reaches the audit harness.',
  BENCH = 'audit_atomic',
  BENCH_PATH = ROOT + '/hio/benches/' + BENCH + '.rs',
  KIND_BENCH = 'bench',
  SYMBOL_DEFAULT =
    'hot_spawn_local_poll,hot_timer_arm_cancel,hot_tcp_managed_read,hot_local_buf_slice,hot_req_pool_borrow_return,hot_tls_in_place_decrypt,hot_chan_same_core_wake',
  TARGET_DEFAULT =
    'x86_64-unknown-linux-musl,aarch64-unknown-linux-musl,aarch64-apple-darwin',
  PERF_EVENT =
    'cycles,instructions,cache-misses,branches,branch-misses,context-switches',
  DEPTH_DEFAULT = 2,
  benchArg = () => [
    '-p',
    'hio',
    '--bench',
    BENCH,
    '--features',
    'full',
    // The release profile strips symbols; the audit needs the symbol table.
    '--config',
    'profile.release.strip="none"'
  ],
  archOf = (target) => (target.startsWith('x86_64') ? 'x86_64' : 'aarch64'),
  perfArg = (exe, arg_li) => [
    'perf',
    'stat',
    '-e',
    PERF_EVENT,
    '--',
    exe,
    ...arg_li
  ]

const [argv, build_li, run_li] = cliPass('tool/auditAtomic.js', USAGE, (cli) =>
  cli
    .option('target', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: TARGET_DEFAULT,
      describe: 'comma separated target triples to disassemble'
    })
    .option('symbol', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: SYMBOL_DEFAULT,
      describe: 'comma separated hot path symbols'
    })
    .option('depth', {
      type: 'number',
      requiresArg: true,
      nargs: 1,
      default: DEPTH_DEFAULT,
      describe: 'direct-call follow depth from every hot path symbol'
    })
    .option('perf', {
      type: 'boolean',
      default: false,
      describe: 'sample the Linux hosts with perf stat'
    })
    .option('host', {
      alias: 'H',
      type: 'string',
      requiresArg: true,
      nargs: 1,
      describe: 'comma separated host names for --perf'
    })
    .check((parsed) => {
      if (parsed.target === '') throw new Error('missing value for --target')
      if (parsed.symbol === '') throw new Error('missing value for --symbol')
      if (parsed.perf && parsed.host === '')
        throw new Error('missing value for --host')
      return true
    })
)

if (build_li.length !== 0) usageFail('unexpected argument: ' + build_li[0])

if (!(await pathExist(BENCH_PATH))) {
  stderr.write('error: missing ' + BENCH_PATH + ' (task 076)\n')
  exit(ERR_EXEC)
}

const target_li = argv.target
    .split(',')
    .map((target) => target.trim())
    .filter((target) => target !== ''),
  symbol_li = argv.symbol
    .split(',')
    .map((symbol) => symbol.trim())
    .filter((symbol) => symbol !== ''),
  depth = Number(argv.depth)

if (target_li.length === 0) usageFail('no target selected')
if (symbol_li.length === 0) usageFail('no symbol selected')
if (!Number.isInteger(depth) || depth < 0)
  usageFail('depth must be a non-negative integer')

await binCheck(['cargo'])
const objdump = await objdumpFind()
if (objdump === '') {
  stderr.write(
    'error: no llvm-objdump/objdump found (install the rustup llvm-tools component)\n'
  )
  exit(ERR_EXEC)
}
console.log('==> objdump: ' + objdump)

const host_li = argv.perf ? await hostLoad(SCENE_BENCH, argv.host ?? null) : [],
  linux_li = argv.perf ? host_li.filter((host) => host.os === OS_LINUX) : [],
  run_id = runIdNew(),
  sigStopping = sigTrap(cleanAll)

let fail_code = ST_OK
const exe_promise_map = new Map(),
  exeEnsure = (target) => {
    let promise = exe_promise_map.get(target)
    if (!promise) {
      promise = (async () => {
        console.log('==> build ' + target)
        const { code, exe } = await artifactBuild(
          target,
          benchArg(),
          KIND_BENCH,
          BENCH
        )
        if (code !== ST_OK) fail_code = code
        return exe
      })()
      exe_promise_map.set(target, promise)
    }
    return promise
  }

try {
  const row_li = []
  for (const target of target_li) {
    const exe = await exeEnsure(target)
    if (exe === '') {
      row_li.push([target, '-', '-', '-', TXT_FAIL])
      continue
    }
    console.log('==> disassemble ' + target)
    const disasm_res = await disasmRun(objdump, exe)
    if (disasm_res.code !== ST_OK) {
      stderr.write(
        'error: objdump failed for ' +
          target +
          ' (exit ' +
          (disasm_res.code ?? ERR_EXEC) +
          ')\n'
      )
      fail_code = disasm_res.code ?? ERR_EXEC
      row_li.push([target, '-', '-', '-', TXT_FAIL])
      continue
    }
    const { visited_li, hit_li, missing_li } = atomicScan(
        blockParse(disasm_res.text),
        symbol_li,
        archOf(target),
        depth
      ),
      ok = hit_li.length === 0 && missing_li.length === 0
    if (!ok) fail_code = ERR_EXEC
    for (const hit of hit_li) {
      stderr.write(
        'atomic: ' + target + ' ' + hit.symbol + ': ' + hit.insn + '\n'
      )
    }
    for (const symbol of missing_li) {
      stderr.write(
        'missing: ' + target + ' ' + symbol + ' (not in the disassembly)\n'
      )
    }
    row_li.push([
      target,
      String(visited_li.length),
      String(hit_li.length),
      String(missing_li.length),
      ok ? TXT_PASS : TXT_FAIL
    ])
  }
  console.log('')
  tablePrint(['target', 'symbol', 'atomic', 'missing', 'result'], row_li)

  if (argv.perf) {
    if (linux_li.length === 0) {
      stderr.write('error: --perf needs at least one Linux host\n')
      fail_code = ERR_EXEC
    } else {
      await Promise.all(
        linux_li.map(async (host) => {
          const exe = await exeEnsure(host.target)
          if (exe === '') return
          const out_log = hostLog(host.name)
          if (host.ssh === undefined) {
            console.log('==> perf ' + host.name)
            const out = await procRun(
              $({ cwd: ROOT, log: out_log })`${perfArg(exe, run_li)}`.nothrow()
            )
            if (out.exitCode !== ST_OK) fail_code = out.exitCode ?? ERR_EXEC
            return
          }
          const stage = await remoteStageNew(
            host,
            run_id + '_perf_' + host.name,
            out_log,
            sigStopping
          )
          try {
            if (stage.mk_code !== ST_OK) {
              fail_code = stage.mk_code
              return
            }
            const name = pathName(exe)
            await linkOrCopy(exe, join(stage.stage_dir, name))
            const upload_res = await remotePut(
              host,
              stage.stage_dir,
              stage.remote_dir,
              out_log
            )
            if (upload_res.exitCode !== ST_OK) {
              fail_code = upload_res.exitCode ?? ERR_EXEC
              return
            }
            const cmd_text =
              'cd ' +
              quote(stage.remote_dir) +
              ' && perf stat -e ' +
              PERF_EVENT +
              ' -- ' +
              quote('./' + name) +
              run_li.map((arg) => ' ' + quote(arg)).join('') +
              ' </dev/null'
            const run = await remoteSh(host, cmd_text, out_log)
            if (run.exitCode !== ST_OK) fail_code = run.exitCode ?? ERR_EXEC
          } finally {
            await stage.close()
          }
        })
      )
    }
  }
} finally {
  if (!sigStopping()) await cleanAll()
}

if (sigStopping()) await new Promise(() => {})

if (fail_code !== ST_OK) {
  stderr.write('\nerror: atomic audit failed\n')
  exit(fail_code)
}
console.log('\n==> zero atomic instructions on every hot path')
