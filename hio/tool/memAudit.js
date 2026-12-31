#!/usr/bin/env -S bun
// Quantify the memory budget of the runtime: build the stripped release bench
// artifact for every capability slice, compare their sizes, and run the same
// harness on every Linux host to read real physical RSS from /proc.
//
// The bench target `hio/benches/mem_audit.rs` prints the five budget metrics and
// exits non-zero when one of them is violated; this script owns the artifact
// sizes, the remote distribution and the cleanup.
//
// A Linux host selected as `local` runs directly on this machine.

import { exit, stderr } from 'node:process'
import { SCENE_BENCH } from '@i18n.site/rs.action/const.js'
import { $ } from 'zx'
import {
  ERR_EXEC,
  OS_LINUX,
  ROOT,
  ST_OK,
  TRIPLE_LOCAL,
  TXT_FAIL,
  TXT_PASS
} from './lib/base/const.js'
import { byteText, fileSize, pathExist, pathName } from './lib/base/fs.js'
import { runIdNew } from './lib/base/id.js'
import { artifactBuild } from './lib/build/cargo.js'
import { cliPass, usageFail } from './lib/cli/arg.js'
import { tablePrint } from './lib/cli/table.js'
import { hostList, hostLoad } from './lib/host/host.js'
import { remoteBinRun } from './lib/net/remote.js'
import { cleanAll } from './lib/proc/clean.js'
import { hostLog } from './lib/proc/log.js'
import { binCheck, procRun } from './lib/proc/run.js'
import { sigTrap } from './lib/proc/signal.js'

$.verbose = 1

const USAGE =
    'usage: $0 [option...] [-- audit arg...]\n\n' +
    'Build the memory audit bench of every capability slice, compare the\n' +
    'stripped release sizes and run it on the Linux hosts.\n\n' +
    'Every argument after the first -- reaches the audit harness.',
  BENCH = 'mem_audit',
  BENCH_PATH = ROOT + '/hio/benches/' + BENCH + '.rs',
  KIND_BENCH = 'bench',
  RUN_FEATURE = 'full',
  SLICE_DEFAULT = 'tcp,fs,udp,full',
  // A failed size build has no byte count; the table prints a dash for it.
  SIZE_FAIL = -1,
  // Linux needs an event loop besides the capability slice; `epoll` keeps the
  // size comparison on a single backend.
  benchArg = (slice, target) => [
    '-p',
    'hio',
    '--bench',
    BENCH,
    '--no-default-features',
    '--features',
    target.includes('linux') ? slice + ',epoll' : slice
  ],
  localBinRun = async (res, exe, arg_li) => {
    const start = Date.now()
    try {
      console.log('==> ' + res.host.name + ': ' + pathName(exe))
      const out = await procRun(
        $({
          cwd: ROOT,
          log: hostLog(res.host.name)
        })`${exe} ${arg_li}`.nothrow()
      )
      res.code = out.exitCode ?? ERR_EXEC
    } finally {
      res.elapsed = Date.now() - start
    }
  }

const [argv, build_li, run_li] = cliPass('tool/memAudit.js', USAGE, (cli) =>
  cli
    .option('list', {
      alias: 'l',
      type: 'boolean',
      default: false,
      describe: 'list every host of the config and exit'
    })
    .option('host', {
      alias: 'H',
      type: 'string',
      requiresArg: true,
      nargs: 1,
      describe: 'comma separated host names'
    })
    .option('slice', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      default: SLICE_DEFAULT,
      describe: 'comma separated facade feature slices for the size audit'
    })
    .option('target', {
      type: 'string',
      requiresArg: true,
      nargs: 1,
      describe: 'comma separated target triples (default: selected Linux hosts)'
    })
    .option('no-size', {
      type: 'boolean',
      default: false,
      describe: 'skip the stripped artifact size table'
    })
    .option('no-run', {
      type: 'boolean',
      default: false,
      describe: 'skip the remote RSS audit'
    })
    .check((parsed) => {
      if (parsed.host === '') throw new Error('missing value for --host')
      if (parsed.slice === '') throw new Error('missing value for --slice')
      if (parsed.target === '') throw new Error('missing value for --target')
      return true
    })
)

if (build_li.length !== 0) usageFail('unexpected argument: ' + build_li[0])

if (argv.list) {
  hostList(await hostLoad(SCENE_BENCH, null, true))
  exit(ST_OK)
}

if (!(await pathExist(BENCH_PATH))) {
  stderr.write('error: missing ' + BENCH_PATH + ' (task 075)\n')
  exit(ERR_EXEC)
}

const picked_li = await hostLoad(SCENE_BENCH, argv.host ?? null)

const slice_li = argv.slice
    .split(',')
    .map((slice) => slice.trim())
    .filter((slice) => slice !== ''),
  linux_li = picked_li.filter((host) => host.os === OS_LINUX)

if (slice_li.length === 0) usageFail('no slice selected')

const target_li =
  argv.target
    ?.split(',')
    .map((target) => target.trim())
    .filter((target) => target !== '') ??
  (linux_li.length === 0
    ? [TRIPLE_LOCAL]
    : [...new Set(linux_li.map((host) => host.target))])

if (target_li.length === 0) usageFail('no target selected')
if (target_li.some((target) => target === ''))
  usageFail('cannot derive the local target triple')

await binCheck(['cargo'])
// Skipping the RSS budget is an explicit choice: an implicit skip when no
// Linux host is selected would report a pass without running any budget.
if (!argv['no-run'] && linux_li.length === 0)
  usageFail(
    'no Linux host selected for the RSS audit; pass --no-run to audit sizes only'
  )
const need_run = !argv['no-run']
if (need_run) {
  const remote_run = linux_li.some((host) => host.ssh !== undefined)
  await binCheck(remote_run ? ['ssh', 'rsync'] : [])
}

const run_id = runIdNew(),
  res_map = new Map(
    linux_li.map((host) => [host.name, { host, code: ERR_EXEC, elapsed: 0 }])
  ),
  sigStopping = sigTrap(cleanAll)

let fail_code = ST_OK
try {
  if (!argv['no-size']) {
    console.log('==> stripped release artifact size')
    const row_li = []
    for (const target of target_li) {
      const size_byte_li = []
      for (const slice of slice_li) {
        console.log('==> ' + target + ' [' + slice + ']')
        const { code, exe } = await artifactBuild(
          target,
          benchArg(slice, target),
          KIND_BENCH,
          BENCH
        )
        if (code !== ST_OK) {
          fail_code = code
          size_byte_li.push(SIZE_FAIL)
          continue
        }
        size_byte_li.push(await fileSize(exe))
      }
      const total = size_byte_li.includes(SIZE_FAIL)
        ? '-'
        : byteText(size_byte_li.reduce((sum, size) => sum + size, 0))
      row_li.push([
        target,
        ...size_byte_li.map((size) =>
          size === SIZE_FAIL ? '-' : byteText(size)
        ),
        total
      ])
    }
    console.log('')
    tablePrint(['target', ...slice_li, 'sum(bytes)'], row_li)
  }

  if (need_run) {
    // One build per distinct triple, then one upload and run per machine.
    const exe_map = new Map()
    for (const target of new Set(linux_li.map((host) => host.target))) {
      console.log('==> RSS audit build ' + target)
      const { code, exe } = await artifactBuild(
        target,
        benchArg(RUN_FEATURE, target),
        KIND_BENCH,
        BENCH
      )
      if (code !== ST_OK) fail_code = code
      exe_map.set(target, exe)
    }
    await Promise.all(
      linux_li.map(async (host) => {
        const exe = exe_map.get(host.target),
          res = res_map.get(host.name)
        if (exe === '') {
          res.code = fail_code === ST_OK ? ERR_EXEC : fail_code
          return
        }
        if (host.ssh === undefined) {
          await localBinRun(res, exe, run_li)
        } else {
          await remoteBinRun(
            res,
            exe,
            run_li,
            run_id + '_' + host.name,
            hostLog(host.name),
            sigStopping
          )
        }
      })
    )
    console.log('')
    tablePrint(
      ['host', 'target', 'time', 'result', 'code'],
      linux_li.map((host) => {
        const res = res_map.get(host.name)
        return [
          host.name,
          host.target,
          (res.elapsed / 1000).toFixed(1) + 's',
          res.code === ST_OK ? TXT_PASS : TXT_FAIL,
          String(res.code)
        ]
      })
    )
    const run_fail = linux_li.find(
      (host) => res_map.get(host.name).code !== ST_OK
    )
    if (run_fail !== undefined) fail_code = res_map.get(run_fail.name).code
  }
} finally {
  if (!sigStopping()) await cleanAll()
}

if (sigStopping()) await new Promise(() => {})

if (fail_code !== ST_OK) {
  stderr.write('\nerror: memory audit failed\n')
  exit(fail_code)
}
console.log('\n==> memory audit passed')
