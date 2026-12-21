#!/usr/bin/env bun
import { existsSync } from 'node:fs'
import { join } from 'node:path'
import { ANYDB_DIR } from './lib/env.js'
import { runCapture, runChecked } from './lib/exec.js'

const PG_DIR = join(ANYDB_DIR, 'db', 'pg')
const GITHUB_PG_SSH = 'git@github.com:anydb-run/anydb-pg.git'
const GITHUB_ANYDB_SSH = 'git@github.com:anydb-run/anydb.git'
const TAG_RE = /^pg-v\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/

const USAGE = `Usage: bun ./ci/tool/pushTag.js <pg-vX.Y.Z> [--dry-run] [--skip-origin] [--allow-dirty]

Pushes main + tag over SSH to GitHub in dependency order:
  1. ${GITHUB_PG_SSH}
  2. ${GITHUB_ANYDB_SSH}
Also pushes the tag to origin (AtomGit) unless --skip-origin is set.`

const parseArgs = (argv) => {
  let tag = ''
  let dryRun = false
  let skipOrigin = false
  let allowDirty = false
  for (const arg of argv) {
    if (arg === '-h' || arg === '--help') {
      console.log(USAGE)
      process.exit(0)
    } else if (arg === '--dry-run') {
      dryRun = true
    } else if (arg === '--skip-origin') {
      skipOrigin = true
    } else if (arg === '--allow-dirty') {
      allowDirty = true
    } else if (arg.startsWith('-')) {
      throw new Error(`Unknown argument: ${arg}`)
    } else if (!tag) {
      tag = arg
    } else {
      throw new Error(`Unexpected extra argument: ${arg}`)
    }
  }
  if (!tag) {
    console.log(USAGE)
    process.exit(1)
  }
  if (!TAG_RE.test(tag)) {
    throw new Error(
      `Invalid tag "${tag}". Expected format pg-vX.Y.Z (optional -prerelease).`
    )
  }
  return { tag, dryRun, skipOrigin, allowDirty }
}

const ensureClean = (dir, name) => {
  const status = runCapture(['git', 'status', '--porcelain'], dir)
  if (status.code !== 0)
    throw new Error(`git status failed in ${name}: ${status.stderr}`)
  if (status.stdout.length > 0) {
    throw new Error(
      `Repository ${name} has uncommitted changes. Commit or pass --allow-dirty.`
    )
  }
}

const ensureTag = async (dir, name, tag, dryRun) => {
  const head = runCapture(['git', 'rev-parse', 'HEAD'], dir)
  if (head.code !== 0)
    throw new Error(`git rev-parse HEAD failed in ${name}: ${head.stderr}`)
  const existing = runCapture(['git', 'rev-list', '-n', '1', tag], dir)
  if (existing.code === 0) {
    if (existing.stdout !== head.stdout) {
      throw new Error(
        `Tag ${tag} already exists in ${name} pointing to ${existing.stdout} (HEAD is ${head.stdout})`
      )
    }
    console.log(
      `[${name}] tag ${tag} already points to HEAD (${head.stdout.slice(0, 12)})`
    )
    return
  }
  if (dryRun) {
    console.log(`[dry-run][${name}] git tag -a ${tag} -m "release ${tag}"`)
    return
  }
  await runChecked(
    ['git', 'tag', '-a', tag, '-m', `release ${tag}`],
    dir,
    `git tag (${name})`
  )
}

const pushRepo = async (dir, name, remote, refSpecs, dryRun) => {
  const cmd = ['git', 'push', remote, ...refSpecs]
  if (dryRun) {
    console.log(`[dry-run][${name}] ${cmd.join(' ')}`)
    return
  }
  await runChecked(cmd, dir, `git push (${name} -> ${remote})`)
}

const main = async () => {
  const opts = parseArgs(process.argv.slice(2))
  if (!existsSync(join(PG_DIR, '.git'))) {
    throw new Error(`Missing independent repo at ${PG_DIR}`)
  }
  if (!opts.allowDirty) {
    ensureClean(PG_DIR, 'anydb/db/pg')
    ensureClean(ANYDB_DIR, 'anydb')
  }

  await ensureTag(PG_DIR, 'anydb/db/pg', opts.tag, opts.dryRun)
  await ensureTag(ANYDB_DIR, 'anydb', opts.tag, opts.dryRun)

  if (!opts.skipOrigin) {
    await pushRepo(
      PG_DIR,
      'anydb/db/pg',
      'origin',
      [`refs/tags/${opts.tag}`],
      opts.dryRun
    )
    await pushRepo(
      ANYDB_DIR,
      'anydb',
      'origin',
      [`refs/tags/${opts.tag}`],
      opts.dryRun
    )
  }

  // Push anydb-pg first so the matching tag already exists when GitHub Actions starts.
  await pushRepo(
    PG_DIR,
    'anydb/db/pg',
    GITHUB_PG_SSH,
    ['HEAD:main', `refs/tags/${opts.tag}`],
    opts.dryRun
  )
  await pushRepo(
    ANYDB_DIR,
    'anydb',
    GITHUB_ANYDB_SSH,
    ['HEAD:main', `refs/tags/${opts.tag}`],
    opts.dryRun
  )

  console.log(
    opts.dryRun
      ? '\nDry run finished.'
      : `\nPushed ${opts.tag} to GitHub release pipeline.`
  )
}

await main()
