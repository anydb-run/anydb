#!/usr/bin/env -S bun
// Clippy the Windows backend and the assembly facade for every Windows triple
// of the inventory, so Windows-only code cannot rot while the day-to-day
// development host is macOS.

import { exit } from 'node:process'
import { $ } from 'zx'
import { ERR_EXEC, OS_WIN, ROOT, ST_OK } from './lib/base/const.js'
import { cliEmpty } from './lib/cli/arg.js'
import { hostLoad } from './lib/host/host.js'
import { binCheck } from './lib/proc/run.js'

$.verbose = 1

cliEmpty(
  'tool/winCheck.js',
  'Clippy the Windows backend and the assembly facade for every Windows\ntriple of the inventory.'
)

// The reference triple of the Windows backend; the inventory contributes any
// further triple such as x86_64-pc-windows-msvc.
const TRIPLE_MSVC = 'aarch64-pc-windows-msvc'

await binCheck(['cargo'])

// The facade capabilities come from the resolved manifest, so a feature added
// to `hio` is covered here without editing this file. The Linux-only, bare-metal
// and aggregate features cannot compile for a Windows target and are skipped.
// The facade check stays `--lib` so it covers the facade library alone rather
// than its integration tests, whose dev-dependencies the target does not carry.
const SKIP_FEATURE = new Set(['epoll', 'uring', 'ktls', 'bare', 'full']),
  metadata = JSON.parse(
    await $({
      cwd: ROOT
    })`cargo metadata --offline --no-deps --format-version 1`.text()
  ),
  facade = metadata.packages.find((entry) => entry.name === 'hio'),
  HIO_FEATURE = Object.keys(facade.features)
    .filter((feat) => feat !== 'default' && !SKIP_FEATURE.has(feat))
    .sort()
    .join(',')

const host_li = await hostLoad(null, null, true),
  triple_li = [
    ...new Set([
      TRIPLE_MSVC,
      ...host_li.filter((host) => host.os === OS_WIN).map((host) => host.target)
    ])
  ]

for (const triple of triple_li) {
  console.log('==> hio_win (' + triple + ')')
  // `--all-targets` covers the unit tests, the integration tests and the
  // example, so a Windows-only regression fails here instead of on a real
  // host. A failure keeps its exact exit status: the rustc diagnostics stay on
  // stderr untouched and nothing is retried or swallowed.
  const win = await $({
    cwd: ROOT
  })`cargo +nightly clippy --locked -p hio_win --all-features --all-targets --target ${triple} -- -D warnings -W clippy::absolute_paths`.nothrow()
  if (win.exitCode !== ST_OK) exit(win.exitCode ?? ERR_EXEC)

  console.log('==> hio_compress (' + triple + ')')
  // The content-coding contract must stay target-neutral even though the
  // compression backends are compiled per platform. A library build avoids the
  // integration tests, whose fixtures are host-only.
  const compress = await $({
    cwd: ROOT
  })`cargo +nightly clippy --locked -p hio_compress --all-features --lib --target ${triple} -- -D warnings -W clippy::absolute_paths`.nothrow()
  if (compress.exitCode !== ST_OK) exit(compress.exitCode ?? ERR_EXEC)

  console.log('==> hio (' + triple + ')')
  // The facade stays library-only for the reason above: only a library build
  // avoids the test dev-dependencies. The slice still wires every capability
  // the Windows backend serves.
  const facade_build = await $({
    cwd: ROOT
  })`cargo +nightly clippy --locked -p hio --no-default-features --features ${HIO_FEATURE} --lib --target ${triple} -- -D warnings -W clippy::absolute_paths`.nothrow()
  if (facade_build.exitCode !== ST_OK) exit(facade_build.exitCode ?? ERR_EXEC)
}

console.log('==> windows check passed')
