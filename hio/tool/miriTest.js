#!/usr/bin/env -S bun
// Run every memory-only package under Miri with Tree Borrows and strict
// provenance.
//
// No argument walks CORE_PKG_LI and runs each package separately. A caller that
// names a package or the workspace gets one invocation; any other flag is
// appended to every package, so a bare `-- --nocapture` never falls back to a
// workspace-wide run over crates Miri cannot support. `hio_bare` takes one
// invocation per integration test target, discovered from `cargo metadata`,
// because `bare_sim` needs permissive provenance; a package list that mixes it
// with others runs the ordinary packages first and the bare matrix afterwards,
// and the caller's other build flags plus the test-binary flags after `--`
// reach every invocation.

import { join } from 'node:path'
import process, { exit, stderr } from 'node:process'
import { $ } from 'zx'
import {
  CORE_PKG_LI,
  ERR_EXEC,
  ERR_USAGE,
  ROOT,
  ST_OK
} from './lib/base/const.js'
import { dirRm, tmpDirNew } from './lib/base/fs.js'
import { pkgArgExtract } from './lib/build/pkgArg.js'
import { cliPass } from './lib/cli/arg.js'
import { cleanTry } from './lib/proc/clean.js'
import { procRun } from './lib/proc/run.js'
import { sigTrap } from './lib/proc/signal.js'

$.verbose = 1

const USAGE =
    'usage: $0 [cargo arg...] [-- test arg...]\n\n' +
    'Run every memory-only package under Miri with Tree Borrows and strict\n' +
    'provenance; only the bare DMA simulation needs exposed provenance.',
  // Tree Borrows models the aliasing of the intrusive lists and pointer
  // projections; strict provenance rejects pointers laundered through integers.
  // Caller flags are appended.
  MIRI_FLAG = '-Zmiri-tree-borrows -Zmiri-strict-provenance',
  // The bare targets disagree on provenance: `bare_sim` rebuilds the DMA
  // addresses a device reports as `u64` through `with_exposed_provenance`,
  // which only the permissive mode accepts, while every other target, including
  // `bare_ext_sim`, passes under the strict mode. Both keep Tree Borrows, and
  // each test target gets its own invocation.
  BARE_PKG = 'hio_bare',
  BARE_FLAG = '-Zmiri-tree-borrows -Zmiri-permissive-provenance',
  // One provenance mode per target; an unknown name keeps the strict default.
  bareFlag = (test) => (test === 'bare_sim' ? BARE_FLAG : MIRI_FLAG),
  // Discover every integration test target of the bare package, sorted so the
  // invocation order never drifts. A metadata failure or an empty list is a
  // hard error: a smaller matrix would silently drop tests from the gate.
  bareTargetLi = async (manifest) => {
    const probe = await $({
        cwd: ROOT,
        quiet: true
      })`cargo metadata --no-deps --format-version 1 --manifest-path ${manifest}`.nothrow(),
      code = probe.exitCode ?? ERR_EXEC
    if (code !== ST_OK) {
      stderr.write('error: cargo metadata failed for the bare target matrix\n')
      exit(ERR_EXEC)
    }
    let meta
    try {
      meta = JSON.parse(probe.stdout)
    } catch {
      stderr.write('error: cargo metadata returned invalid JSON\n')
      exit(ERR_EXEC)
    }
    const test_li = (meta.packages ?? [])
      .filter(({ name }) => name === BARE_PKG)
      .flatMap(({ targets }) => targets ?? [])
      .filter(({ kind }) => kind.includes('test'))
      .map(({ name }) => name)
      .sort()
    if (test_li.length === 0) {
      stderr.write(
        'error: cargo metadata reported no test targets for ' + BARE_PKG + '\n'
      )
      exit(ERR_EXEC)
    }
    return test_li
  },
  // Packages a host architecture cannot run under Miri because a dependency
  // executes inline assembly: `hio_req` and the HTTP/2 header encoder hash
  // through `ihash`, whose aarch64 backend folds with `aese`/`aesmc` that Miri
  // rejects, and `hio_srv` reaches it through `hio_h2`'s hpack table.
  SKIP_ARCH_MAP = { arm64: ['hio_req', 'hio_srv'] },
  [, build_li, run_li] = cliPass('tool/miriTest.js', USAGE),
  // Peel the package selectors out of the forwarded build flags, so the rest of
  // the flags can be re-attached to the rewritten `-p` invocations.
  [pkg_li, rest_build_li] = pkgArgExtract(build_li),
  // Keep the caller's package order while dropping repeats, so each named
  // package is invoked once.
  rest_pkg_li = [...new Set(pkg_li)].filter((pkg) => pkg !== BARE_PKG),
  has_bare = pkg_li.includes(BARE_PKG),
  // `--workspace` is the caller's explicit scope; it is not a package selector,
  // so it stays in the forwarded flags and keeps the caller in charge.
  has_workspace = rest_build_li.includes('--workspace'),
  // Rebuild the exact argument list, keeping the `--` boundary that separates
  // cargo flags from test-binary flags.
  fwdArg = (build_arg_li, tail_li) =>
    tail_li.length === 0
      ? [...build_arg_li]
      : [...build_arg_li, '--', ...tail_li],
  // A build cache exports `CARGO_TARGET_<TRIPLE>_RUNNER` so cargo runs every
  // native test binary through it. Miri interprets the binary itself, and the
  // runner also captures build-script artifacts, which fails with `Permission
  // denied`; every runner variable is therefore dropped for these invocations.
  runnerEnvClean = (env) => {
    const kept = {}
    for (const [key, val] of Object.entries(env)) {
      if (!/^CARGO_TARGET_.+_RUNNER$/.test(key)) kept[key] = val
    }
    return kept
  },
  miriRun = async (scratch, manifest, flag, fwd_li) => {
    const { exitCode } = await procRun(
      $({
        cwd: scratch,
        env: {
          ...runnerEnvClean(process.env),
          MIRIFLAGS: process.env.MIRIFLAGS
            ? flag + ' ' + process.env.MIRIFLAGS
            : flag
        }
      })`cargo +nightly miri test --manifest-path ${manifest} ${fwd_li}`.nothrow()
    )
    return exitCode ?? ERR_EXEC
  },
  // Every capability must be compiled, or a test gated by
  // `#![cfg(feature = "...")]` is silently absent from the Miri run; `rt_spec`
  // of `hio_chan` is such a test. A caller who chose a feature set owns it,
  // because cargo rejects `--features` next to `--all-features`.
  featArg = (base_li) =>
    base_li.some(
      (arg) =>
        arg === '--features' ||
        arg.startsWith('--features=') ||
        arg === '--all-features' ||
        arg === '--no-default-features'
    )
      ? []
      : ['--all-features'],
  // One invocation per bare test target, each with the mode it needs. The
  // caller's non-package build flags ride along, but a caller-selected target
  // or feature set replaces the matrix's own choice so cargo never receives two
  // conflicting selectors.
  bareRun = async (scratch, manifest, run_li, rest_build_li = []) => {
    const test_li = [],
      base_li = []
    let has_lib = false
    for (let i = 0; i < rest_build_li.length; ++i) {
      const arg = rest_build_li[i]
      if (arg === '--test') {
        if (i + 1 >= rest_build_li.length) {
          stderr.write('error: --test requires a target name\n')
          exit(ERR_USAGE)
        }
        test_li.push(rest_build_li[++i])
      } else if (arg.startsWith('--test=')) {
        test_li.push(arg.slice('--test='.length))
      } else if (arg === '--lib') {
        has_lib = true
      } else {
        base_li.push(arg)
      }
    }
    // An explicit `--test` wins over `--lib`, so the caller's target list can
    // replace the matrix without also passing the conflicting library selector.
    if (test_li.length !== 0) has_lib = false
    // The bare targets need every capability; the helper below keeps a caller
    // feature set in charge instead.
    const feat_li = featArg(base_li)
    let target_li_li
    if (test_li.length !== 0) {
      // Keep only the provenance each requested target actually needs; a target
      // outside the matrix keeps the strict default.
      target_li_li = test_li.map((test) => [test, bareFlag(test)])
    } else if (has_lib) {
      // `--lib` selects the library unit tests, which the integration targets
      // cannot reach; one strict invocation covers them.
      target_li_li = [[null, MIRI_FLAG]]
    } else {
      // No explicit target: run every integration target `cargo metadata`
      // reports, so a target added later cannot fall out of the default matrix.
      target_li_li = (await bareTargetLi(manifest)).map((test) => [
        test,
        bareFlag(test)
      ])
    }
    for (const [test, flag] of target_li_li) {
      const target_li = test === null ? ['--lib'] : ['--test', test],
        fwd_li = fwdArg(
          ['-p', BARE_PKG, ...feat_li, ...base_li, ...target_li],
          run_li
        )
      console.log('==> miri ' + fwd_li.join(' '))
      const code = await miriRun(scratch, manifest, flag, fwd_li)
      if (code !== ST_OK) return code
    }
    return ST_OK
  }

// The scratch-directory manifest is this tool's own contract; a caller value
// would point Miri at a different workspace and defeat the isolation.
for (const arg of build_li) {
  if (arg === '--manifest-path' || arg.startsWith('--manifest-path=')) {
    stderr.write('error: --manifest-path is managed by this tool\n')
    exit(ERR_USAGE)
  }
}

// Fail before building anything, so a missing component is one clear error
// instead of a mid-run cargo failure.
const probe = await $({
  cwd: ROOT,
  quiet: true
})`cargo +nightly miri --version`.nothrow()
if (probe.exitCode !== ST_OK) {
  stderr.write('error: cargo +nightly miri is unavailable\n')
  exit(ERR_EXEC)
}

// Miri builds its own sysroot and ignores the repository's `[target]` rustflags,
// but Cargo still discovers `.cargo/config.toml` from the working directory.
// Running inside a scratch directory outside the repository and selecting the
// workspace through `--manifest-path` keeps the host's `+aes,+neon` feature
// contract out of the Miri build, which cannot honour hardware instructions,
// and leaves the repository config untouched without overriding `--config`.
const scratch = await tmpDirNew('hio_miri_'),
  manifest = join(ROOT, 'Cargo.toml')

// Stopping Miri on a signal must also remove its scratch directory.
const sigStopping = sigTrap(() => dirRm(scratch))

let code = ST_OK
try {
  if (has_workspace) {
    // `--workspace` is the caller's explicit scope, so run it verbatim.
    console.log('==> miri ' + fwdArg(build_li, run_li).join(' '))
    code = await miriRun(scratch, manifest, MIRI_FLAG, fwdArg(build_li, run_li))
  } else if (pkg_li.length === 0) {
    // No scope: walk the memory-only packages one at a time.
    for (const pkg of CORE_PKG_LI) {
      if (SKIP_ARCH_MAP[process.arch]?.includes(pkg)) {
        // `ihash` folds through aarch64 inline AES assembly, which Miri cannot
        // interpret, so the whole package aborts on its first hash lookup. The
        // crate still runs under the native test gate on this host.
        console.log(
          `==> miri ${pkg} skipped on ${process.arch}: ihash AES assembly`
        )
        continue
      }
      if (pkg === BARE_PKG) {
        code = await bareRun(scratch, manifest, run_li, rest_build_li)
      } else {
        console.log('==> miri ' + pkg)
        code = await miriRun(
          scratch,
          manifest,
          MIRI_FLAG,
          fwdArg(
            [...featArg(rest_build_li), '-p', pkg, ...rest_build_li],
            run_li
          )
        )
      }
      if (code !== ST_OK) break
    }
  } else if (has_bare) {
    // The bare simulations need their own per-target provenance modes, so a
    // scope that mixes them with ordinary packages cannot take one Miri
    // invocation. Run the ordinary packages first, then the bare matrix.
    if (rest_pkg_li.length !== 0) {
      const fwd_li = fwdArg(
        [
          ...featArg(rest_build_li),
          ...rest_pkg_li.flatMap((pkg) => ['-p', pkg]),
          ...rest_build_li
        ],
        run_li
      )
      console.log('==> miri ' + fwd_li.join(' '))
      code = await miriRun(scratch, manifest, MIRI_FLAG, fwd_li)
    }
    if (code === ST_OK) {
      code = await bareRun(scratch, manifest, run_li, rest_build_li)
    }
  } else {
    // Named packages without the bare driver: one invocation keeps the caller
    // in charge of what runs, while the feature helper still compiles every
    // gated test of those packages. A package this host cannot interpret is
    // dropped instead of aborting the whole run, and the caller's order is
    // preserved for the rest.
    const skip_li = SKIP_ARCH_MAP[process.arch] ?? [],
      run_pkg_li = rest_pkg_li.filter((pkg) => !skip_li.includes(pkg))
    for (const pkg of rest_pkg_li) {
      if (skip_li.includes(pkg)) {
        console.log(
          `==> miri ${pkg} skipped on ${process.arch}: ihash AES assembly`
        )
      }
    }
    if (run_pkg_li.length !== 0) {
      const fwd_li = fwdArg(
        [
          ...featArg(rest_build_li),
          ...run_pkg_li.flatMap((pkg) => ['-p', pkg]),
          ...rest_build_li
        ],
        run_li
      )
      console.log('==> miri ' + fwd_li.join(' '))
      code = await miriRun(scratch, manifest, MIRI_FLAG, fwd_li)
    }
  }
} finally {
  // A signal handler already owns the scratch removal; running it here too
  // would race the handler's cleanup.
  if (!sigStopping()) await cleanTry(() => dirRm(scratch))
}

// The handler owns the cleanup and the signal exit code; exiting here would
// truncate its cleanup and replace the code with a plain failure.
if (sigStopping()) await new Promise(() => {})

if (code !== ST_OK) exit(code)
console.log('==> miri tests passed')
