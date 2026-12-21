#!/usr/bin/env bun
import { envLoad } from '../../ci/tool/lib/env.js'
import { ANYDB_DIR, run } from './lib/gh.js'

const { envFiles } = await envLoad('ci')
const envFileArgs = envFiles.flatMap((file) => ['--env-file', file])
const image = (process.env.SMOKE_IMAGE || 'anydb-builder:smoke').trim()

await run([
  'docker',
  'run',
  '--rm',
  ...envFileArgs,
  '-e',
  'SMOKE_ONLY=1',
  '-v',
  `${ANYDB_DIR}:/src:ro`,
  image
])
