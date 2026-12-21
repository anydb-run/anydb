#!/usr/bin/env bun
import { existsSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { $ } from 'zx'

$.verbose = 1

const ANYDB_DIR = resolve(import.meta.dir)
const PG_DIR = join(ANYDB_DIR, 'db', 'pg')
const GITHUB_PG_SSH = 'git@github.com:anydb-run/anydb-pg.git'
const GITHUB_ANYDB_SSH = 'git@github.com:anydb-run/anydb.git'
const VERSION_FILES = [
  join(ANYDB_DIR, 'app', 'srv', 'src', 'config.rs'),
  join(ANYDB_DIR, 'app', 'cli', 'src', 'cli.rs')
]
const VERSION_CONST_RE =
  /pub const VERSION: \[u64; 3\] = \[(\d+),\s*(\d+),\s*(\d+)\];/
const SEMVER_RE = /^(\d+)\.(\d+)\.(\d+)(-[0-9A-Za-z.-]+)?$/

const USAGE = `Usage: ./dist.js [patch|minor|major|X.Y.Z|pg-vX.Y.Z] [options]

One-click release for anydb.pg:
  1. Resolve or bump VERSION in app/srv/src/config.rs and app/cli/src/cli.rs
  2. Commit version change (if modified) in anydb
  3. Create annotated tag pg-v<version> on anydb/db/pg and anydb
  4. Push main + tag to origin (AtomGit) unless --skip-origin
  5. Push main + tag over SSH to GitHub (anydb-pg first, then anydb)

Options:
  --dry-run       Print planned actions without editing files, committing, tagging, or pushing
  --skip-origin   Skip pushing to origin (AtomGit)
  --allow-dirty   Allow uncommitted changes before releasing
  -h, --help      Show help`

const parseArgs = (argv) => {
  const opts = {
    spec: '',
    dryRun: false,
    skipOrigin: false,
    allowDirty: false
  }
  for (const arg of argv) {
    if (arg === '-h' || arg === '--help') {
      console.log(USAGE)
      process.exit(0)
    } else if (arg === '--dry-run') {
      opts.dryRun = true
    } else if (arg === '--skip-origin') {
      opts.skipOrigin = true
    } else if (arg === '--allow-dirty') {
      opts.allowDirty = true
    } else if (arg.startsWith('-')) {
      throw new Error(`Unknown argument: ${arg}`)
    } else if (!opts.spec) {
      opts.spec = arg
    } else {
      throw new Error(`Unexpected extra argument: ${arg}`)
    }
  }
  return opts
}

const readVersionTuple = async (filePath) => {
  const text = await Bun.file(filePath).text()
  const match = text.match(VERSION_CONST_RE)
  if (!match) {
    throw new Error(`VERSION constant not found in ${filePath}`)
  }
  return [Number(match[1]), Number(match[2]), Number(match[3])]
}

const latestPgTag = async () => {
  const out = await $({
    cwd: ANYDB_DIR,
    quiet: true
  })`git tag -l 'pg-v*' --sort=-v:refname`
  const first = out.stdout
    .split('\n')
    .map((s) => s.trim())
    .find(Boolean)
  return first || ''
}

const parseSemver = (raw) => {
  const clean = raw.startsWith('pg-v')
    ? raw.slice(4)
    : raw.startsWith('v')
      ? raw.slice(1)
      : raw
  const match = clean.match(SEMVER_RE)
  if (!match) return null
  return {
    tuple: [Number(match[1]), Number(match[2]), Number(match[3])],
    pre: match[4] || '',
    version: `${match[1]}.${match[2]}.${match[3]}${match[4] || ''}`
  }
}

const resolveTargetVersion = (spec, currentTuple, lastTag) => {
  const baseTuple = lastTag
    ? parseSemver(lastTag)?.tuple || currentTuple
    : currentTuple
  const [maj, min, pat] = baseTuple

  if (!spec) {
    if (!lastTag) {
      return { tuple: currentTuple, version: currentTuple.join('.') }
    }
    const next = [maj, min, pat + 1]
    return { tuple: next, version: next.join('.') }
  }
  if (spec === 'patch') {
    const next = [maj, min, pat + 1]
    return { tuple: next, version: next.join('.') }
  }
  if (spec === 'minor') {
    const next = [maj, min + 1, 0]
    return { tuple: next, version: next.join('.') }
  }
  if (spec === 'major') {
    const next = [maj + 1, 0, 0]
    return { tuple: next, version: next.join('.') }
  }
  const parsed = parseSemver(spec)
  if (!parsed) {
    throw new Error(
      `Invalid version spec "${spec}". Use patch|minor|major|X.Y.Z|pg-vX.Y.Z.`
    )
  }
  return { tuple: parsed.tuple, version: parsed.version }
}

const ensureClean = async (dir, name) => {
  const out = await $({ cwd: dir, quiet: true })`git status --porcelain`
  if (out.stdout.trim().length > 0) {
    throw new Error(
      `Repository ${name} has uncommitted changes. Commit or pass --allow-dirty.`
    )
  }
}

const updateVersionFiles = async (tuple, dryRun) => {
  const replacement = `pub const VERSION: [u64; 3] = [${tuple[0]}, ${tuple[1]}, ${tuple[2]}];`
  const changed = []
  for (const filePath of VERSION_FILES) {
    const text = await Bun.file(filePath).text()
    const match = text.match(VERSION_CONST_RE)
    if (!match) {
      throw new Error(`VERSION constant not found in ${filePath}`)
    }
    if (match[0] === replacement) continue
    changed.push(filePath)
    if (dryRun) {
      console.log(`[dry-run] update ${filePath}: ${match[0]} -> ${replacement}`)
    } else {
      await Bun.write(filePath, text.replace(VERSION_CONST_RE, replacement))
    }
  }
  return changed
}

const ensureTag = async (dir, name, tag, dryRun) => {
  const head = (
    await $({ cwd: dir, quiet: true })`git rev-parse HEAD`
  ).stdout.trim()
  const existing = await $({
    cwd: dir,
    quiet: true,
    nothrow: true
  })`git rev-list -n 1 ${tag}`
  if (existing.exitCode === 0) {
    const targetSha = existing.stdout.trim()
    if (targetSha !== head) {
      throw new Error(
        `Tag ${tag} already exists in ${name} pointing to ${targetSha} (HEAD is ${head})`
      )
    }
    console.log(
      `[${name}] tag ${tag} already points to HEAD (${head.slice(0, 12)})`
    )
    return
  }
  if (dryRun) {
    console.log(`[dry-run][${name}] git tag -a ${tag} -m "release ${tag}"`)
    return
  }
  await $({ cwd: dir })`git tag -a ${tag} -m ${`release ${tag}`}`
}

const githubHttpsFromSsh = (remote) => {
  const prefix = 'git@github.com:'
  if (!remote.startsWith(prefix)) return ''
  return `https://github.com/${remote.slice(prefix.length)}`
}

const pushRepo = async (dir, name, remote, refSpecs, dryRun) => {
  if (dryRun) {
    console.log(`[dry-run][${name}] git push ${remote} ${refSpecs.join(' ')}`)
    return
  }
  const fallback = githubHttpsFromSsh(remote)
  if (!fallback) {
    await $({ cwd: dir })`git push ${remote} ${refSpecs}`
    return
  }
  const sshRes = await $({
    cwd: dir,
    nothrow: true
  })`git push ${remote} ${refSpecs}`
  if (sshRes.exitCode === 0) return
  console.log(
    `[${name}] SSH push to ${remote} failed (exit ${sshRes.exitCode}); retrying via HTTPS (${fallback})...`
  )
  const token = (await $({ quiet: true })`gh auth token`).stdout.trim()
  const basic = Buffer.from(`x-access-token:${token}`).toString('base64')
  const prevVerbose = $.verbose
  $.verbose = 0
  try {
    await $({
      cwd: dir
    })`git -c ${`http.https://github.com/.extraheader=AUTHORIZATION: basic ${basic}`} push ${fallback} ${refSpecs}`
  } finally {
    $.verbose = prevVerbose
  }
}

const main = async () => {
  const opts = parseArgs(process.argv.slice(2))
  if (!existsSync(join(PG_DIR, '.git'))) {
    throw new Error(`Missing independent repo at ${PG_DIR}`)
  }
  if (!opts.allowDirty) {
    await ensureClean(PG_DIR, 'anydb/db/pg')
    await ensureClean(ANYDB_DIR, 'anydb')
  }

  const [currentTuple, lastTag] = await Promise.all([
    readVersionTuple(VERSION_FILES[0]),
    latestPgTag()
  ])
  const { tuple, version } = resolveTargetVersion(
    opts.spec,
    currentTuple,
    lastTag
  )
  const tag = `pg-v${version}`

  console.log(`Current VERSION : ${currentTuple.join('.')}`)
  console.log(`Latest pg tag   : ${lastTag || '<none>'}`)
  console.log(`Target release  : ${tag}`)

  const changedFiles = await updateVersionFiles(tuple, opts.dryRun)
  if (changedFiles.length > 0) {
    if (opts.dryRun) {
      console.log(`[dry-run][anydb] git add ${changedFiles.join(' ')}`)
      console.log(`[dry-run][anydb] git commit -m "release: ${tag}"`)
    } else {
      await $({ cwd: ANYDB_DIR })`git add ${changedFiles}`
      await $({ cwd: ANYDB_DIR })`git commit -m ${`release: ${tag}`}`
    }
  }

  await ensureTag(PG_DIR, 'anydb/db/pg', tag, opts.dryRun)
  await ensureTag(ANYDB_DIR, 'anydb', tag, opts.dryRun)

  if (!opts.skipOrigin) {
    await pushRepo(
      PG_DIR,
      'anydb/db/pg',
      'origin',
      ['HEAD:main', `refs/tags/${tag}`],
      opts.dryRun
    )
    await pushRepo(
      ANYDB_DIR,
      'anydb',
      'origin',
      ['HEAD:main', `refs/tags/${tag}`],
      opts.dryRun
    )
  }

  // Push anydb-pg first so the matching tag exists before GitHub Actions starts.
  await pushRepo(
    PG_DIR,
    'anydb/db/pg',
    GITHUB_PG_SSH,
    ['HEAD:main', `refs/tags/${tag}`],
    opts.dryRun
  )
  await pushRepo(
    ANYDB_DIR,
    'anydb',
    GITHUB_ANYDB_SSH,
    ['HEAD:main', `refs/tags/${tag}`],
    opts.dryRun
  )

  console.log(
    opts.dryRun
      ? '\nDry run finished.'
      : `\nReleased ${tag} to GitHub Actions pipeline.`
  )
}

await main()
