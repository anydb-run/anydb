import { ANYDB_DIR } from './env.js'

const CONTEXT_CANDIDATES = ['orbstack', 'default']

export const runCapture = (cmd, cwd = ANYDB_DIR, env = null) => {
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

export const runChecked = async (
  cmd,
  cwd = ANYDB_DIR,
  label = cmd[0],
  env = null
) => {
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
    throw new Error(`${label} failed with exit code ${code}`)
  }
}

export const dockerContextDetect = (
  explicit = process.env.DOCKER_CONTEXT || ''
) => {
  if (explicit) {
    const res = runCapture(['docker', '--context', explicit, 'info'])
    if (res.code !== 0) {
      throw new Error(
        `Docker context "${explicit}" is unreachable: ${res.stderr}`
      )
    }
    return explicit
  }
  if (runCapture(['docker', 'info']).code === 0) {
    const active = runCapture(['docker', 'context', 'show'])
    return active.code === 0 ? active.stdout : ''
  }
  const listRes = runCapture([
    'docker',
    'context',
    'ls',
    '--format',
    '{{.Name}}'
  ])
  const discovered =
    listRes.code === 0
      ? listRes.stdout
          .split('\n')
          .map((s) => s.trim())
          .filter(Boolean)
      : []
  const order = [...new Set([...CONTEXT_CANDIDATES, ...discovered])]
  for (const name of order) {
    if (runCapture(['docker', '--context', name, 'info']).code === 0) {
      return name
    }
  }
  throw new Error(
    'No running Docker daemon found across orbstack/default contexts.'
  )
}

export const dockerPrefixFor = (context) =>
  context ? ['docker', '--context', context] : ['docker']

// Reads a GitHub token from env or local gh CLI to avoid anonymous rate limits.
export const ghTokenRead = () => {
  const fromEnv = (
    process.env.GITHUB_TOKEN ||
    process.env.GH_TOKEN ||
    ''
  ).trim()
  if (fromEnv) return fromEnv
  if (!Bun.which('gh')) return ''
  const res = runCapture(['gh', 'auth', 'token'])
  return res.code === 0 ? res.stdout : ''
}
