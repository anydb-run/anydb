#!/usr/bin/env bun
import { envLoad } from '../../ci/tool/lib/env.js'
import { ANYDB_DIR, run } from './lib/gh.js'

const { map: envMap, envFiles } = await envLoad('ci')
const envFileArgs = envFiles.flatMap((file) => ['--env-file', file])
const image = (process.env.SMOKE_IMAGE || 'anydb-builder:smoke').trim()

await run([
  'docker',
  'run',
  '--rm',
  ...envFileArgs,
  '-e',
  'SMOKE_ONLY=1',
  '-e',
  `RUSTUP_TOOLCHAIN=${envMap.RUST_NIGHTLY}`,
  '-v',
  `${ANYDB_DIR}:/src:ro`,
  image
])
