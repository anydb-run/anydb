// Content-addressed builder image helper shared by local and CI builds.

import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { BUILD_DIR, CMD_CODE, cmdCapture, cmdRun, dockerCmd } from './cmd.js'

export const builderTag = (kind, dockerfile, runScript, arch, extra = '') => {
  const hash = createHash('sha256')
  hash.update(readFileSync(dockerfile))
  hash.update('\0')
  hash.update(readFileSync(runScript))
  if (extra) {
    hash.update('\0')
    hash.update(extra)
  }
  return (
    'anydb-builder/' + kind + ':' + hash.digest('hex').slice(0, 12) + '-' + arch
  )
}

export const ensureBuilder = async ({
  ctx = '',
  kind,
  dockerfile,
  runScript,
  contextDir = BUILD_DIR,
  platform,
  arch,
  buildArgs = {},
  rebuild = false,
  ghaCacheScope = ''
}) => {
  const extra = Object.entries(buildArgs)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([k, v]) => k + '=' + v)
    .join('\n')
  const tag = builderTag(kind, dockerfile, runScript, arch, extra)

  if (!rebuild && !ghaCacheScope) {
    const res = cmdCapture(
      [...dockerCmd(ctx), 'image', 'inspect', tag],
      contextDir
    )
    if (res[CMD_CODE] === 0) return tag
  }

  const cmd = [
    ...dockerCmd(ctx),
    'buildx',
    'build',
    '--platform',
    platform,
    '--load',
    '-f',
    dockerfile,
    '-t',
    tag
  ]
  for (const [k, v] of Object.entries(buildArgs)) {
    if (v !== undefined && v !== '') {
      cmd.push('--build-arg', k + '=' + v)
    }
  }
  if (ghaCacheScope) {
    cmd.push(
      '--cache-from',
      'type=gha,scope=' + ghaCacheScope,
      '--cache-to',
      'type=gha,scope=' + ghaCacheScope + ',mode=max'
    )
  }
  cmd.push(contextDir)
  await cmdRun(cmd, contextDir, 'buildx builder ' + kind)
  return tag
}
