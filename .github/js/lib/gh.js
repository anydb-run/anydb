import { appendFileSync } from 'node:fs'
import { resolve } from 'node:path'

export const ANYDB_DIR = resolve(import.meta.dir, '..', '..', '..')

// Appends key=value lines to GITHUB_OUTPUT (or prints them when running locally).
export const ghOutputAppend = (pairs) => {
  const target = process.env.GITHUB_OUTPUT
  const text =
    Object.entries(pairs)
      .map(([k, v]) => `${k}=${v}`)
      .join('\n') + '\n'
  if (target) {
    appendFileSync(target, text, 'utf8')
  } else {
    process.stdout.write(text)
  }
}

// Appends key=value lines to GITHUB_ENV (or prints them when running locally).
export const ghEnvAppend = (pairs) => {
  const target = process.env.GITHUB_ENV
  const text =
    Object.entries(pairs)
      .map(([k, v]) => {
        const val = String(v)
        if (!val.includes('\n')) return `${k}=${val}`
        return `${k}<<__ANYDB_EOF__\n${val}\n__ANYDB_EOF__`
      })
      .join('\n') + '\n'
  if (target) {
    appendFileSync(target, text, 'utf8')
  } else {
    process.stdout.write(text)
  }
}

export const run = async (cmd, { cwd = ANYDB_DIR, env = null } = {}) => {
  console.log(`$ ${cmd.join(' ')}`)
  const proc = Bun.spawn(cmd, {
    cwd,
    stdout: 'inherit',
    stderr: 'inherit',
    stdin: 'inherit',
    env: env ? { ...process.env, ...env } : undefined
  })
  const code = await proc.exited
  if (code !== 0) {
    throw new Error(`Command failed (${code}): ${cmd.join(' ')}`)
  }
}

export const capture = (cmd, { cwd = ANYDB_DIR, env = null } = {}) => {
  const proc = Bun.spawnSync(cmd, {
    cwd,
    stdout: 'pipe',
    stderr: 'pipe',
    env: env ? { ...process.env, ...env } : undefined
  })
  return {
    code: proc.exitCode ?? 1,
    stdout: proc.stdout.toString().trim(),
    stderr: proc.stderr.toString().trim()
  }
}
