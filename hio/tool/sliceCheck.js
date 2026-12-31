#!/usr/bin/env -S bun
// Compile every capability slice in isolation and promote dead code and unused
// imports to hard errors.
//
// The gate is passed through `cargo clippy -- <lint>`: Cargo forwards those
// arguments to rustc for the selected package only, so they really reach the
// crate under test while the per-target `rustflags` in `.cargo/config.toml`
// (`+aes,+sse2` / `+aes,+neon`) stay in force. Setting RUSTFLAGS instead would
// override those per-target flags and silently drop the CPU feature contract.

import { exit, platform, stderr } from 'node:process'
import { $ } from 'zx'
import { CORE_PKG_LI, ERR_EXEC, ROOT, ST_OK } from './lib/base/const.js'
import { cliEmpty } from './lib/cli/arg.js'
import { cleanAdd, cleanAll } from './lib/proc/clean.js'
import { crossEnv } from './lib/proc/cross.js'
import { binCheck } from './lib/proc/run.js'
import { sigTrap } from './lib/proc/signal.js'

$.verbose = 1

cliEmpty(
  'tool/sliceCheck.js',
  'Compile every capability slice in isolation and promote dead code and unused\nimports to hard errors.'
)

// The cross-build wrapper directory is removed by an exit listener inside
// `crossEnv`, which a signal termination skips. Registering the same cleanup
// with the shared registry lets the signal handler drain it, and the set keeps
// the repeated lookups of one triple from queueing it again.
const sigStopping = sigTrap(cleanAll),
  clean_seen = new Set(),
  envOf = async (triple) => {
    const { env, cleanup } = await crossEnv(triple)
    if (!clean_seen.has(cleanup)) {
      clean_seen.add(cleanup)
      cleanAdd(cleanup)
    }
    return env
  }

// Platform-neutral layer packages plus the proc-macro crate. `hio` itself is
// covered by the feature-slice matrix below.
const PKG_LI = [
    ...CORE_PKG_LI,
    'hio_macro',
    'hio_posix',
    'hio_linux_sys',
    'hio_fsblock',
    'hio_reactor',
    'hio_epoll',
    'hio_uring',
    // The QUIC transport and HTTP/3 build on the platform-neutral facade only.
    // `hio_quic` is covered by its own base plus `test-support` slices below.
    'hio_h3',
    // The single-core certificate cache stays platform-neutral.
    'hio_cert'
  ],
  // Feature lists come from the resolved manifest instead of a hand-written
  // table, so a feature added to a package is covered by the gate without
  // editing this file. One `cargo metadata` call feeds this matrix and
  // `tool/winCheck.js`.
  metadata = JSON.parse(
    await $({
      cwd: ROOT
    })`cargo metadata --offline --no-deps --format-version 1`.text()
  ),
  featureLi = (pkg) => {
    const found = metadata.packages.find((entry) => entry.name === pkg)
    if (found === undefined) throw new Error('unknown package: ' + pkg)
    return Object.keys(found.features)
      .filter((feat) => feat !== 'default')
      .sort()
  },
  // Every single feature slice of the `hio` assembly facade.
  SLICE_LI = [
    'macro',
    'mock',
    'ctrl',
    'cache',
    'sync',
    'mesh',
    'chan',
    'net',
    'tcp',
    'udp',
    'uds',
    'shm',
    'watch',
    'ext',
    'bare',
    'proc',
    'tty',
    'signal',
    'idle',
    'http1',
    'http2',
    'http',
    'srv',
    'srv-mw',
    'srv-tls',
    'srv-h2',
    'srv-h3',
    'srv-cert',
    'compress',
    'compress-zstd',
    'compress-br',
    'compress-gzip',
    'dns',
    'fs',
    'tls',
    'cert',
    'ktls',
    'req',
    'req-json',
    'restart',
    'conn',
    'full'
  ],
  // Slices shared by each platform backend and by the facade on that target.
  CORE_SLICE_LI = ['net', 'tcp', 'udp', 'uds', 'fs'],
  // Host feature slices of the HTTP server facade. Compression is compiled
  // alone and beside both multiplexed protocols, so the response and
  // request-body paths stay buildable with and without it.
  SRV_SLICE_LI = [
    'base',
    'compress',
    'compress,h2',
    'compress,h3',
    'h2',
    'mw',
    'tls',
    'tls,h2',
    'h3',
    'h2,h3'
  ],
  // Capability slices of the Linux completion backend, including the kernel
  // TLS promise and the two-sided combine that `SendFileDriver` adds on top of
  // the file and TCP slices.
  URING_SLICE_LI = [
    'net',
    'tcp',
    'udp',
    'uds',
    'fs',
    'watch',
    'shm',
    'proc',
    'tty',
    'signal',
    'ktls',
    'fs,tcp',
    'fs,net',
    'fs,udp',
    'fs,uds',
    'tcp,ktls'
  ],
  // Capability slices of the Linux readiness backend, including the kernel TLS
  // promise and the two-sided file + TCP combine that `SendFileDriver` adds on
  // top of the file and TCP slices.
  EPOLL_SLICE_LI = [
    'net',
    'tcp',
    'udp',
    'uds',
    'fs',
    'watch',
    'shm',
    'proc',
    'tty',
    'signal',
    'ktls',
    'fs,tcp',
    'tcp,ktls'
  ],
  // macOS exposes native directory/process/raw-fd watching, POSIX SHM,
  // posix_spawn, TTY, signals and the idle-connection keeper, plus the
  // two-sided file + TCP combine that `SendFileDriver` adds.
  MAC_SLICE_LI = [
    ...CORE_SLICE_LI,
    'watch',
    'shm',
    'proc',
    'tty',
    'signal',
    'idle',
    'fs,tcp'
  ],
  // The selector crate refuses a build with neither event loop, so every
  // direct slice names at least one backend. The dual slice proves the
  // cross-backend forwarding arms compile.
  LINUX_BACKEND_LI = ['uring', 'poll', 'uring,poll'],
  LINUX_SLICE_LI = [
    ...LINUX_BACKEND_LI,
    // Every capability the selector can carry, compiled on top of both loops so
    // the forwarding arms of each are exercised together.
    ...featureLi('hio_linux')
      .filter((feat) => !LINUX_BACKEND_LI.includes(feat))
      .map((feat) => 'uring,poll,' + feat),
    // The two-sided file + TCP combine that `SendFileDriver` adds on top of
    // both loops.
    'uring,poll,fs,tcp',
    'poll,net,tcp,udp,uds,fs,watch,shm,proc,tty,idle,ktls,signal',
    'uring,net,tcp,udp,uds,fs,watch,shm,proc,tty,idle,ktls,signal'
  ],
  // One representative slice per backend on the ARM cross-check.
  ARM_LINUX_SLICE_LI = [
    'uring,poll',
    'uring,poll,net',
    'uring,poll,fs',
    'poll,net,fs'
  ],
  LINUX_HIO_SLICE_LI = [
    ...CORE_SLICE_LI,
    'watch',
    'shm',
    'proc',
    'tty',
    'tls',
    'signal',
    'idle',
    'ktls'
  ],
  // The Linux loop whose socket type owns an `AsKtlsFd` impl, paired with the
  // crates that must observe the gate in the resolved graph. A slice compile
  // cannot see this: a backend without `ktls` still builds and silently reports
  // `ktls_supported() == false` while `Cap` advertises the offload.
  KTLS_TREE_LI = [
    ['uring', ['hio_linux', 'hio_uring']],
    ['epoll', ['hio_linux', 'hio_epoll']]
  ],
  // rustc lints promoted to errors for the crate under test.
  LINT_LI = ['-D', 'dead_code', '-D', 'unused_imports'],
  TRIPLE_LINUX = 'x86_64-unknown-linux-musl',
  // The ARM Linux triple is part of the development host's installed target
  // set, so the cross-check below needs no extra toolchain.
  TRIPLE_LINUX_ARM = 'aarch64-unknown-linux-musl',
  TRIPLE_MACOS = 'aarch64-apple-darwin',
  TRIPLE_WIN = 'aarch64-pc-windows-msvc',
  // Bare-metal triples carry no operating system and no standard library, so
  // they compile the driver against `core` and `alloc` only.
  TRIPLE_BARE_ARM = 'aarch64-unknown-none',
  TRIPLE_BARE_X64 = 'x86_64-unknown-none',
  // The no-feature slice of every package.
  SLICE_BASE = 'base',
  // The watch combinations that pair the hook layers with each other, and the
  // combined image that enables every layer at once. Each single layer is
  // covered by the manifest-driven list at the call sites.
  BARE_COMBO_LI = [
    'watch,signal',
    'watch,proc',
    'fs,net,watch',
    'fs,net,watch,shm,proc,tty,signal'
  ],
  // The ARM cross-check compiles one representative slice per layer: the bare
  // base plus the filesystem and network capabilities shared by every Linux
  // backend. The full matrix stays on the x86_64 triple.
  ARM_SLICE_LI = [SLICE_BASE, 'net', 'fs'],
  // Compile one package slice with every default feature disabled.
  sliceCheck = async (pkg, triple, slice) => {
    const env = await envOf(triple),
      cmd_li = [
        'cargo',
        'clippy',
        '--quiet',
        '-p',
        pkg,
        '--no-default-features',
        '--lib'
      ]
    if (slice !== SLICE_BASE) cmd_li.push('--features', slice)
    if (triple !== '') cmd_li.push('--target', triple)
    cmd_li.push('--', ...LINT_LI)
    console.log(
      '==> ' + pkg + (triple === '' ? '' : ' @ ' + triple) + ' [' + slice + ']'
    )
    const { exitCode } = await $({ cwd: ROOT, env })`${cmd_li}`.nothrow()
    if (exitCode !== ST_OK) {
      stderr.write(
        'error: ' +
          pkg +
          ' slice "' +
          slice +
          '" failed (exit ' +
          (exitCode ?? ERR_EXEC) +
          ')\n'
      )
      exit(exitCode ?? ERR_EXEC)
    }
  },
  sliceEach = async (pkg, triple, slice_li) => {
    for (const slice of slice_li) {
      await sliceCheck(pkg, triple, slice)
    }
  },
  // Feature forwarding is invisible to `cfg!` and to a slice compile, so read
  // the resolved graph and require every listed crate to receive `ktls`.
  featureTreeCheck = async (backend, pkg_li) => {
    const feat = 'tcp,' + backend + ',ktls',
      label = 'hio -F ' + feat
    console.log('==> feature graph: ' + label)
    const { stdout, exitCode } = await $({
      cwd: ROOT
    })`cargo tree -p hio --no-default-features --features ${feat} --target ${TRIPLE_LINUX} -e features -f "{p} [{f}]"`.nothrow()
    if (exitCode !== ST_OK) {
      stderr.write('error: ' + label + ' failed (exit ' + exitCode + ')\n')
      exit(exitCode ?? ERR_EXEC)
    }
    for (const pkg of pkg_li) {
      const line = stdout
        .split('\n')
        .find((entry) => entry.includes(pkg + ' v'))
      if (line === undefined || !line.includes('ktls')) {
        stderr.write('error: ' + label + ' does not enable ' + pkg + '/ktls\n')
        exit(ERR_EXEC)
      }
    }
  }

await binCheck(['cargo'])

// The tree resolves for the Linux triple on every host, so the forwarding arms
// stay covered off Linux too instead of relying on the host clippy run.
for (const [backend, pkg_li] of KTLS_TREE_LI) {
  await featureTreeCheck(backend, pkg_li)
}

console.log('==> platform-neutral packages')
for (const pkg of PKG_LI) {
  await sliceCheck(pkg, '', SLICE_BASE)
}
await sliceEach('hio_slab', '', featureLi('hio_slab'))
await sliceEach('hio_buf', '', featureLi('hio_buf'))
await sliceEach('hio_queue', '', featureLi('hio_queue'))
await sliceEach('hio_trait', '', featureLi('hio_trait'))
await sliceEach('hio_chan', '', featureLi('hio_chan'))
await sliceEach('hio_exec', '', featureLi('hio_exec'))
await sliceEach('hio_net', '', featureLi('hio_net'))

console.log('==> hio feature slices')
// On Linux the facade always binds a concrete event loop, so every slice keeps
// one enabled; without a backend the selector's compile_error would mask the
// capability slice under test. macOS and Windows carry a single unconditional
// backend, so their slices stay feature-pure.
const withBackend = (slice_li, backend) =>
  slice_li.map((slice) =>
    slice === SLICE_BASE ? backend : backend + ',' + slice
  )
const host_hio_slice_li = [SLICE_BASE, ...SLICE_LI]
if (platform === 'linux') {
  await sliceEach('hio', '', withBackend(host_hio_slice_li, 'uring'))
  // The facade's `epoll` feature only forwards to `hio_linux/poll`, so probe
  // that backend alone as well instead of relying on `full`.
  await sliceCheck('hio', '', 'epoll')
} else {
  await sliceEach('hio', '', host_hio_slice_li)
}

console.log('==> domain feature slices')
// The domain packages had only their base slice; each capability now compiles
// alone, so an unused item behind one feature fails the gate.
for (const pkg of [
  'hio_sync',
  'hio_signal',
  'hio_tcp',
  'hio_dns',
  'hio_req',
  'hio_tls',
  'hio_fs',
  'hio_mock',
  'hio_compress'
]) {
  await sliceEach(pkg, '', featureLi(pkg))
}

console.log('==> hio_srv feature slices')
// Every slice stays on the host because the server only builds against a host
// driver stack.
await sliceEach('hio_srv', '', SRV_SLICE_LI)

console.log('==> hio_restart slices')
// `base` covers the BPF router, the error type and the `quic_dcid` re-export;
// `test-support` adds the simulated kernel context that no other gate builds
// with dead code denied.
await sliceEach('hio_restart', '', [SLICE_BASE, 'test-support'])

console.log('==> hio_quic slices')
// `base` covers the handshake and transport facade; `test-support` adds the
// simulated peer that no other gate builds with dead code denied.
await sliceEach('hio_quic', '', [SLICE_BASE, 'test-support'])

console.log('==> ' + TRIPLE_LINUX + ' POSIX base slices')
await sliceEach('hio_posix', TRIPLE_LINUX, [
  SLICE_BASE,
  ...featureLi('hio_posix')
])
await sliceCheck('hio_fsblock', TRIPLE_LINUX, SLICE_BASE)
await sliceEach('hio_reactor', TRIPLE_LINUX, [
  SLICE_BASE,
  ...featureLi('hio_reactor')
])

console.log('==> ' + TRIPLE_LINUX + ' Linux OS primitive slices')
await sliceEach('hio_linux_sys', TRIPLE_LINUX, [
  SLICE_BASE,
  ...featureLi('hio_linux_sys')
])

console.log('==> ' + TRIPLE_LINUX + ' backend slices')
await sliceEach('hio_uring', TRIPLE_LINUX, [SLICE_BASE, ...URING_SLICE_LI])
await sliceEach('hio_epoll', TRIPLE_LINUX, [SLICE_BASE, ...EPOLL_SLICE_LI])
await sliceEach('hio_linux', TRIPLE_LINUX, LINUX_SLICE_LI)
await sliceEach(
  'hio',
  TRIPLE_LINUX,
  withBackend([SLICE_BASE, ...LINUX_HIO_SLICE_LI, 'idle,ktls'], 'uring')
)
// The facade slice only lints `hio` itself, so the Linux-only kTLS branch of
// the TLS crate needs its own isolated slice on the Linux target.
await sliceEach('hio_tls', TRIPLE_LINUX, [SLICE_BASE, ...featureLi('hio_tls')])
// The restart kernel, its BPF loader and the sd-bus handoff are gated
// `#[cfg(target_os = "linux")]` and never build on the host otherwise.
await sliceEach('hio_restart', TRIPLE_LINUX, [SLICE_BASE, 'test-support'])

console.log('==> ' + TRIPLE_LINUX_ARM + ' backend slices')
await sliceEach('hio_posix', TRIPLE_LINUX_ARM, ARM_SLICE_LI)
await sliceCheck('hio_fsblock', TRIPLE_LINUX_ARM, SLICE_BASE)
await sliceEach('hio_reactor', TRIPLE_LINUX_ARM, [SLICE_BASE, 'net'])
await sliceEach('hio_linux_sys', TRIPLE_LINUX_ARM, [
  SLICE_BASE,
  ...featureLi('hio_linux_sys')
])
await sliceEach('hio_uring', TRIPLE_LINUX_ARM, ARM_SLICE_LI)
await sliceEach('hio_epoll', TRIPLE_LINUX_ARM, ARM_SLICE_LI)
await sliceEach('hio_linux', TRIPLE_LINUX_ARM, ARM_LINUX_SLICE_LI)

console.log('==> ' + TRIPLE_MACOS + ' backend slices')
await sliceEach('hio_posix', TRIPLE_MACOS, [
  SLICE_BASE,
  ...featureLi('hio_posix')
])
await sliceCheck('hio_fsblock', TRIPLE_MACOS, SLICE_BASE)
await sliceEach('hio_reactor', TRIPLE_MACOS, [
  SLICE_BASE,
  ...featureLi('hio_reactor')
])
await sliceEach('hio_linux_sys', TRIPLE_MACOS, [
  SLICE_BASE,
  ...featureLi('hio_linux_sys')
])
await sliceEach('hio_mac', TRIPLE_MACOS, [SLICE_BASE, ...MAC_SLICE_LI])
await sliceEach('hio', TRIPLE_MACOS, [SLICE_BASE, ...MAC_SLICE_LI])

console.log('==> hio_bare host slices')
// The `base` slice already ran through `PKG_LI`; the bare-metal triples below
// still take the full matrix including it.
await sliceEach('hio_bare', '', featureLi('hio_bare'))

console.log('==> bare-metal low-memory slices')
await sliceCheck('hio_slab', TRIPLE_BARE_ARM, SLICE_BASE)
await sliceCheck('hio_buf', TRIPLE_BARE_ARM, SLICE_BASE)
await sliceEach('hio_queue', TRIPLE_BARE_ARM, [SLICE_BASE, 'shm'])
await sliceCheck('hio_slab', TRIPLE_BARE_X64, SLICE_BASE)
await sliceCheck('hio_buf', TRIPLE_BARE_X64, SLICE_BASE)
await sliceEach('hio_queue', TRIPLE_BARE_X64, [SLICE_BASE, 'shm'])

console.log('==> bare-metal driver slices')
await sliceEach('hio_bare', TRIPLE_BARE_ARM, [
  SLICE_BASE,
  ...featureLi('hio_bare'),
  ...BARE_COMBO_LI
])
await sliceEach('hio_bare', TRIPLE_BARE_X64, [
  SLICE_BASE,
  ...featureLi('hio_bare'),
  ...BARE_COMBO_LI
])

console.log('==> bare-metal facade slices')
// The facade only forks on `target_os`, so the ARM triple already covers the
// bare-metal code path; there is no x64 repeat. `SLICE_BASE` stays out because
// the facade's `compile_error!` requires the `bare` feature on `target_os =
// "none"`.
await sliceEach('hio', TRIPLE_BARE_ARM, [
  'bare',
  'bare,net',
  'bare,fs',
  'bare,watch',
  'bare,proc',
  'bare,tty',
  'bare,shm',
  'bare,net,fs,watch'
])

console.log('==> ' + TRIPLE_WIN + ' backend slices')
// The shared POSIX base keeps only its platform-neutral error type here, which
// proves every capability slice stays free of Unix-only dependencies on a
// non-Unix target.
await sliceEach('hio_posix', TRIPLE_WIN, [
  SLICE_BASE,
  ...featureLi('hio_posix')
])
await sliceCheck('hio_fsblock', TRIPLE_WIN, SLICE_BASE)
await sliceCheck('hio_reactor', TRIPLE_WIN, SLICE_BASE)
await sliceEach('hio_linux_sys', TRIPLE_WIN, [
  SLICE_BASE,
  ...featureLi('hio_linux_sys')
])
await sliceEach('hio_win', TRIPLE_WIN, [SLICE_BASE, ...featureLi('hio_win')])
// The facade's Linux-only and bare-metal features cannot compile for a Windows
// target, and `full` is the aggregate of the rest.
const win_skip = new Set(['epoll', 'uring', 'ktls', 'bare', 'full'])
await sliceEach('hio', TRIPLE_WIN, [
  SLICE_BASE,
  ...featureLi('hio').filter((feat) => !win_skip.has(feat))
])
// Windows-only branches of the resolver, the filesystem and the restart crate
// stay unbuilt on other hosts, so each gets an isolated slice here.
await sliceEach('hio_dns', TRIPLE_WIN, [SLICE_BASE, ...featureLi('hio_dns')])
await sliceEach('hio_fs', TRIPLE_WIN, [SLICE_BASE, ...featureLi('hio_fs')])
await sliceEach('hio_restart', TRIPLE_WIN, [SLICE_BASE, 'test-support'])

// The signal handler owns both the cleanup and the signal exit code; exiting
// here would truncate its cleanup and replace the code with a plain success.
if (sigStopping()) await new Promise(() => {})

console.log('==> slice check passed')
