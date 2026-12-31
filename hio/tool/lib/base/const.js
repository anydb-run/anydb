// Constants shared by every tool script. Paths are derived from this module's
// own location, so the tools behave the same from any working directory.

import process from 'node:process'
import { resolve } from 'node:path'

const PLATFORM_SUFFIX = {
    darwin: 'apple-darwin',
    linux: 'unknown-linux-gnu',
    win32: 'pc-windows-msvc'
  },
  ARCH_PREFIX = { arm64: 'aarch64', x64: 'x86_64' },
  platform_suffix = PLATFORM_SUFFIX[process.platform],
  arch_prefix = ARCH_PREFIX[process.arch]

export const ROOT = resolve(import.meta.dirname, '..', '..', '..'),
  REMOTE_TMP = '/tmp/hio_test',
  // The triple of this machine; a local build omits cross tooling.
  TRIPLE_LOCAL =
    platform_suffix === undefined || arch_prefix === undefined
      ? ''
      : arch_prefix + '-' + platform_suffix,
  // Packages with no interface outside memory, so every one of them is both safe
  // under Miri and free of platform-specific slices.
  CORE_PKG_LI = [
    'hio_trait',
    'hio_slab',
    'hio_buf',
    'hio_queue',
    'hio_mock',
    'hio_bare',
    'hio_exec',
    'hio_sync',
    'hio_ctrl',
    'hio_cache',
    'hio_mesh',
    'hio_chan',
    'hio_signal',
    'hio_net',
    'hio_tcp',
    'hio_udp',
    'hio_uds',
    'hio_fs',
    'hio_dns',
    'hio_tls',
    'hio_h2',
    'hio_http_base',
    'hio_compress',
    'hio_http1',
    'hio_quic_dcid',
    'hio_cert_trait',
    'hio_req',
    'hio_conn'
  ],
  ERR_EXEC = 1,
  ERR_USAGE = 2,
  OS_MAC = 1,
  OS_LINUX = 2,
  OS_WIN = 3,
  ST_OK = 0,
  TXT_PASS = 'PASS',
  TXT_FAIL = 'FAIL',
  SSH_OPT_LI = [
    '-o',
    'ConnectTimeout=15',
    '-o',
    'ServerAliveInterval=15',
    '-o',
    'ServerAliveCountMax=3'
  ]
