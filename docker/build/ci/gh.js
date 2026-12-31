// Shared GitHub Actions helpers for AnyDB container and release CI scripts.

import { appendFileSync, existsSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { RELEASE_FILE, releaseCheckout } from '../../../tool/lib/releaseRepo.js'
import { cacheRoot } from '../lib/cache.js'
import { ANYDB_DIR } from '../lib/cmd.js'

export const parseBool = (value) =>
  value === true || value === 'true' || value === '1'

export const ensureWorkerdCheckout = () => {
  const workerdDir = join(ANYDB_DIR, 'worker/workerd')
  if (existsSync(join(workerdDir, '.git'))) return workerdDir
  const pins = JSON.parse(readFileSync(join(ANYDB_DIR, RELEASE_FILE), 'utf8'))
  const remote = process.env.WORKERD_REMOTE || 'https://github.com/anydb-run/'
  releaseCheckout(pins, ANYDB_DIR, undefined, remote)
  return workerdDir
}

export const ghOutputAppend = (
  pairs,
  outputFile = process.env.GITHUB_OUTPUT
) => {
  const text = Object.entries(pairs)
    .map(([key, value]) => key + '=' + value + '\n')
    .join('')
  if (outputFile) appendFileSync(outputFile, text)
  else process.stdout.write(text)
}

export const fixCacheOwnership = (dir = cacheRoot()) => {
  if (!existsSync(dir)) return
  if (
    typeof process.getuid !== 'function' ||
    typeof process.getgid !== 'function'
  ) {
    return
  }
  const owner = process.getuid() + ':' + process.getgid()
  try {
    Bun.spawnSync(['sudo', 'chown', '-R', owner, dir], {
      stdout: 'inherit',
      stderr: 'inherit'
    })
  } catch (error) {
    console.warn(
      'Warning: failed to fix cache ownership for ' + dir + ': ' + error.message
    )
  }
}
