#!/usr/bin/env bun
import { chmodSync, mkdirSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { capture, run } from './lib/gh.js'

const sshKey = process.env.CI_BOT_SSH_KEY || ''
if (!sshKey.trim()) {
  console.log('CI_BOT_SSH_KEY is not configured; skipping AtomGit push.')
  process.exit(0)
}

const sshDir = join(homedir(), '.ssh')
const keyPath = join(sshDir, 'id_ed25519')
const knownHosts = join(sshDir, 'known_hosts')

mkdirSync(sshDir, { recursive: true, mode: 0o700 })
chmodSync(sshDir, 0o700)
await Bun.write(keyPath, `${sshKey.trimEnd()}\n`)
chmodSync(keyPath, 0o600)

const scan = capture(['ssh-keyscan', '-t', 'ed25519,rsa', 'atomgit.com'])
if (scan.code !== 0 || !scan.stdout) {
  throw new Error(`ssh-keyscan atomgit.com failed: ${scan.stderr}`)
}
const existing = (await Bun.file(knownHosts).exists())
  ? await Bun.file(knownHosts).text()
  : ''
await Bun.write(knownHosts, `${existing}${scan.stdout}\n`)

await run(['git', 'config', 'user.name', 'anydb-ci-bot'])
await run(['git', 'config', 'user.email', 'ci-bot@anydb.run'])
await run(['git', 'add', 'ci/env/base.env', '.github/workflows/'])
await run([
  'git',
  'commit',
  '-m',
  'ci: bump builder toolchain and workflow actions'
])
await run(['git', 'push', 'git@atomgit.com:anydb/anydb.git', 'HEAD:main'])
