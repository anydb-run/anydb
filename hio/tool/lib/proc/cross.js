// Cross-compiler fallback: a musl target with no native C toolchain on the
// host is built through `zig cc`, which ships its own libc headers and linker.
// C crates (for example `ring` via `hio_tls`) otherwise fail at `cc-rs` before
// Rust code is even reached.

import { rmSync } from 'node:fs'
import { chmod, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import process from 'node:process'
import { which } from 'zx'
import { TRIPLE_LOCAL } from '../base/const.js'
import { dirRm, tmpDirNew } from '../base/fs.js'

const TRIPLE_MUSL = 'x86_64-unknown-linux-musl',
  // The keys `cc-rs` probes for this target, with `-` mapped to `_`.
  CC_KEY = 'CC_' + TRIPLE_MUSL.replaceAll('-', '_'),
  AR_KEY = 'AR_' + TRIPLE_MUSL.replaceAll('-', '_'),
  // `cc-rs` passes the Rust triple as `--target=...`, which `zig cc` rejects;
  // the wrapper drops it and delegates a plain musl target. Every argument is
  // moved through the positional parameters so quoting survives verbatim.
  SCRIPT = `#!/bin/sh
# Drop the Rust triple; zig takes the target from \`-target\` instead.
orig=$#
i=0
while [ "$i" -lt "$orig" ]; do
  arg=$1
  shift
  if [ "$arg" != "--target=${TRIPLE_MUSL}" ]; then
    set -- "$@" "$arg"
  fi
  i=$((i + 1))
done
exec zig cc -target x86_64-linux-musl "$@"
`,
  env_cache = new Map(),
  // Nothing to add for a local build or for a host that has its own musl gcc.
  envNative = { env: process.env, cleanup: async () => {} },
  envBuild = async () => {
    const [native, zig] = await Promise.all([
      which('x86_64-linux-musl-gcc', { nothrow: true }),
      which('zig', { nothrow: true })
    ])
    if (native || !zig) return envNative
    const dir = await tmpDirNew('hio_cross_'),
      wrapper = join(dir, 'zig-cc'),
      cleanup = () => dirRm(dir)
    try {
      await writeFile(wrapper, SCRIPT, { mode: 0o755 })
      await chmod(wrapper, 0o755)
    } catch (err) {
      await cleanup()
      throw err
    }
    // `cc-rs` prepends `RUSTC_WRAPPER` to `CC`, which would turn the wrapper
    // path into `kache /tmp/.../zig-cc`; clear both so the shim runs directly.
    const env = {
      ...process.env,
      [CC_KEY]: wrapper,
      [AR_KEY]: 'zig ar',
      CARGO_BUILD_RUSTC_WRAPPER: '',
      RUSTC_WRAPPER: ''
    }
    // Exit listeners must be synchronous, so the async `cleanup` would never
    // finish; remove the wrapper directory synchronously on the way out.
    process.once('exit', () => rmSync(dir, { recursive: true, force: true }))
    return { env, cleanup }
  }

// Resolve the environment for one triple once per process: every slice of the
// same target shares the single wrapper script and its exit cleanup.
export const crossEnv = async (triple) => {
  if (
    triple !== TRIPLE_MUSL ||
    TRIPLE_LOCAL === triple ||
    process.env[CC_KEY]
  ) {
    return envNative
  }
  let promise = env_cache.get(triple)
  if (promise === undefined) {
    promise = envBuild()
    env_cache.set(triple, promise)
  }
  return promise
}
