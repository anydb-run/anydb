// Subprocess execution, Docker CLI, and HTTP readiness polling helpers.

import { resolve } from 'node:path'

export const BUILD_DIR = resolve(import.meta.dirname, '..')
export const ANYDB_DIR = resolve(BUILD_DIR, '../..')

export const CMD_CODE = 0
export const CMD_OUT = 1
export const CMD_ERR = 2

export const dockerCmd = (ctx = '') =>
  ctx ? ['docker', '--context', ctx] : ['docker']

export const cmdCapture = (cmd, cwd = BUILD_DIR, env = process.env) => {
  const proc = Bun.spawnSync(cmd, {
    cwd,
    env,
    stdout: 'pipe',
    stderr: 'pipe'
  })
  return [
    proc.exitCode,
    proc.stdout.toString('utf8'),
    proc.stderr.toString('utf8')
  ]
}

export const cmdRun = async (
  cmd,
  cwd = BUILD_DIR,
  label = cmd[0],
  env = process.env
) => {
  console.log('$ ' + cmd.join(' '))
  const proc = Bun.spawn(cmd, {
    cwd,
    env,
    stdout: 'inherit',
    stderr: 'inherit',
    stdin: 'inherit'
  })
  const code = await proc.exited
  if (code !== 0) {
    throw new Error(label + ' failed with exit code ' + code)
  }
}

export const httpWait = async (url, timeoutSec = 120, label = url) => {
  for (let i = 0; i < timeoutSec; i++) {
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(5000) })
      if (res.ok) return res
    } catch {
      // Service is still starting up.
    }
    await Bun.sleep(1000)
  }
  throw new Error(
    label + ' did not respond HTTP 200 within ' + timeoutSec + 's'
  )
}
