#!/usr/bin/env -S bun
// Run the workspace test suite natively on every configured host in parallel
// via @i18n.site/rs.action: workspaces are pruned to selected crates, synced
// cleanly (keeping remote target/), and executed natively without cross fallbacks.

import { exit } from 'node:process'
import { SCENE_TEST } from '@i18n.site/rs.action/const.js'
import { cliMain } from '@i18n.site/rs.action/run/lib.js'
import { testRun } from '@i18n.site/rs.action/run/test.js'
import { ROOT, ST_OK } from './lib/base/const.js'
import { pkgArgExtract } from './lib/build/pkgArg.js'
import { cliPass, usageFail } from './lib/cli/arg.js'
import { hostList, hostLoad } from './lib/host/host.js'

const USAGE =
    'usage: $0 [option...] [cargo arg...] [-- test arg...]\n\n' +
    'Run the workspace tests natively on selected hosts.\n\n' +
    'Cargo arguments before the first -- reach `cargo +nightly test`; every\n' +
    'argument after it is appended to each test binary. RUST_LOG is forwarded\n' +
    'to the test runner.',
  [argv, raw_build_li, run_li] = cliPass('tool/testRun.js', USAGE, (cli) =>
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
      .option('git-head', {
        type: 'boolean',
        default: false,
        describe:
          'pack committed HEAD sources only (default includes dirty workspace files)'
      })
      .option('no-cache-clean', {
        type: 'boolean',
        default: false,
        describe:
          'skip remote cargo-sweep and cargo-cache cleanup after testing'
      })
      // `--host=` parses as an empty string instead of failing.
      .check((parsed) => {
        if (parsed.host === '') throw new Error('missing value for --host')
        return true
      })
  )

if (argv.list) {
  hostList(await hostLoad(SCENE_TEST, null, true))
  exit(ST_OK)
}

const picked_li = await hostLoad(SCENE_TEST, argv.host ?? null)

if (picked_li.some((host) => host.ssh !== undefined)) {
  for (const arg of raw_build_li) {
    if (arg === '--target' || arg.startsWith('--target=')) {
      usageFail('cannot pass ' + arg + ' when a remote host is selected')
    }
  }
}

const [pkg_li, build_arg_li] = pkgArgExtract(raw_build_li)

await cliMain(() =>
  testRun({
    cwd: ROOT,
    host_li: picked_li.map(({ name }) => name),
    pkg_li,
    build_arg_li,
    run_arg_li: run_li,
    git_head: argv['git-head'] ? true : undefined,
    cache_clean: argv['no-cache-clean'] ? false : undefined
  })
)
