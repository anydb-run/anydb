#!/usr/bin/env bun
import { mkdir } from 'node:fs/promises'
import { homedir } from 'node:os'
import { join } from 'node:path'
import {
  COMPOSE_PATH,
  DIST_DIR,
  composeEnvFor,
  envLoad
} from '../../ci/tool/lib/env.js'
import { ANYDB_DIR, capture, run } from './lib/gh.js'

const loaded = await envLoad('ci')
const builderImage = (
  process.env.BUILDER_IMAGE ||
  loaded.map.BUILDER_IMAGE ||
  ''
).trim()
const target = (process.env.TARGET || '').trim()

if (!builderImage) {
  throw new Error('BUILDER_IMAGE is required')
}
if (!target) {
  throw new Error('TARGET is required')
}

const envFileArgs = loaded.envFiles.flatMap((file) => ['--env-file', file])

const pull = capture(['docker', 'pull', builderImage])
if (pull.code === 0) {
  console.log(`Pulled prebuilt image: ${builderImage}`)
} else {
  console.log(
    'Prebuilt image unavailable; building locally from ci/Dockerfile...'
  )
  await run(
    [
      'docker',
      'compose',
      ...envFileArgs,
      '-f',
      COMPOSE_PATH,
      'build',
      'builder'
    ],
    {
      env: composeEnvFor(loaded)
    }
  )
}

const cacheRoot = join(homedir(), '.cache')
const cargoReg = join(cacheRoot, 'anydb-cargo', 'registry')
const cargoGit = join(cacheRoot, 'anydb-cargo', 'git')
const targetDir = join(cacheRoot, 'anydb-target', target)
const zigCache = join(cacheRoot, 'anydb-zig')

await Promise.all([
  mkdir(DIST_DIR, { recursive: true }),
  mkdir(cargoReg, { recursive: true }),
  mkdir(cargoGit, { recursive: true }),
  mkdir(targetDir, { recursive: true }),
  mkdir(zigCache, { recursive: true })
])

await run([
  'docker',
  'run',
  '--rm',
  ...envFileArgs,
  '-e',
  `TARGET=${target}`,
  '-e',
  'OUT_DIR=/out',
  '-e',
  'SMOKE_ONLY=0',
  '-e',
  `RUSTUP_TOOLCHAIN=${loaded.map.RUST_NIGHTLY}`,
  '-v',
  `${ANYDB_DIR}:/src:ro`,
  '-v',
  `${DIST_DIR}:/out`,
  '-v',
  `${cargoReg}:/usr/local/cargo/registry`,
  '-v',
  `${cargoGit}:/usr/local/cargo/git`,
  '-v',
  `${targetDir}:/target`,
  '-v',
  `${zigCache}:/root/.cache/zig`,
  builderImage
])
