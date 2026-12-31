#!/usr/bin/env bun
import { lstatSync, realpathSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { $ } from 'zx'
import {
  RELEASE_FILE,
  moduleRevisionList,
  releasePin,
  revisionList
} from './tool/lib/releaseRepo.js'

$.verbose = 1

const ANYDB_DIR = resolve(import.meta.dirname)
const GITHUB_ANYDB_SSH = 'git@github.com:anydb-run/anydb.git'
const VERSION_FILES = [
  join(ANYDB_DIR, 'app', 'srv', 'src', 'config.rs'),
  join(ANYDB_DIR, 'app', 'cli', 'src', 'cli.rs')
]
const VERSION_CONST_RE =
  /pub const VERSION: \[u64; 3\] = \[(\d+),\s*(\d+),\s*(\d+)\];/
const SEMVER_RE = /^(\d+)\.(\d+)\.(\d+)(-[0-9A-Za-z.-]+)?$/

const USAGE = `Usage: ./dist.js [patch|minor|major|X.Y.Z|vX.Y.Z] [options]

One-click release for anydb:
  1. Resolve or bump VERSION in app/srv/src/config.rs and app/cli/src/cli.rs
  2. Commit the version and workerd pin together in anydb
  3. Create a single annotated v<version> tag in anydb
  4. Push main + tag to origin (AtomGit) unless --skip-origin
  5. Push main + tag to GitHub (anydb)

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

const latestTag = async () => {
  const out = await $({
    cwd: ANYDB_DIR,
    quiet: true
  })`git tag -l 'v*' --sort=-v:refname`
  const first = out.stdout
    .split('\n')
    .map((s) => s.trim())
    .find(Boolean)
  return first || ''
}

const parseSemver = (raw) => {
  const clean = raw.startsWith('v') ? raw.slice(1) : raw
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
      `Invalid version spec "${spec}". Use patch|minor|major|X.Y.Z|vX.Y.Z.`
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
  await $({
    cwd: dir
  })`git -c credential.helper= -c ${'credential.helper=!gh auth git-credential'} push ${fallback} ${refSpecs}`
}

const main = async () => {
  const opts = parseArgs(process.argv.slice(2))
  if (!opts.allowDirty) await ensureClean(ANYDB_DIR, 'anydb')
  const module_li = moduleRevisionList(),
    pin_li = revisionList(),
    pin = JSON.stringify(pin_li, null, 2) + '\n',
    lock = join(ANYDB_DIR, RELEASE_FILE),
    stat = lstatSync(lock, { throwIfNoEntry: false })
  if (stat && !stat.isFile()) throw new Error('Invalid release lock path')
  const pin_changed =
    !stat || releasePin(await Bun.file(lock).json()) !== releasePin(pin_li)
  if (opts.allowDirty && !opts.dryRun) {
    const protected_li = [
      ...VERSION_FILES,
      RELEASE_FILE,
      'conf/modules.js',
      'conf/repo.js'
    ]
    const status = await $({
      cwd: ANYDB_DIR,
      quiet: true
    })`git status --porcelain -- ${protected_li}`
    if (status.stdout.trim())
      throw new Error('Commit release inputs before publishing')
  }
  for (const path of VERSION_FILES) {
    if (!lstatSync(path).isFile() || realpathSync(path) !== path)
      throw new Error('Invalid version file ' + path)
  }

  const [currentTuple, lastTag] = await Promise.all([
    readVersionTuple(VERSION_FILES[0]),
    latestTag()
  ])
  const { tuple, version } = resolveTargetVersion(
    opts.spec,
    currentTuple,
    lastTag
  )
  const tag = `v${version}`

  console.log(`Current VERSION : ${currentTuple.join('.')}`)
  console.log(`Latest tag      : ${lastTag || '<none>'}`)
  console.log(`Target release  : ${tag}`)

  console.log(
    'Main workspaces : ' + module_li.length + ' at ' + module_li[0][1]
  )
  const existing = await $({
    cwd: ANYDB_DIR,
    quiet: true
  })`git tag --list ${tag}`
  if (existing.stdout.trim()) {
    const differs = await Promise.all(
      VERSION_FILES.map(
        async (path) =>
          (await readVersionTuple(path)).join('.') !== tuple.join('.')
      )
    )
    if (pin_changed || differs.some(Boolean))
      throw new Error('Existing release tag cannot be changed: ' + tag)
  }
  const changedFiles = await updateVersionFiles(tuple, opts.dryRun)
  if (pin_changed) {
    if (opts.dryRun)
      console.log('[dry-run][anydb] pin worker/workerd in ' + RELEASE_FILE)
    else await Bun.write(lock, pin)
    changedFiles.push(lock)
  }
  if (changedFiles.length) {
    if (opts.dryRun) {
      console.log('[dry-run][anydb] git add -- ' + changedFiles.join(' '))
      console.log('[dry-run][anydb] git commit -m "release: ' + tag + '"')
    } else {
      await $({ cwd: ANYDB_DIR })`git add -- ${changedFiles}`
      await $({
        cwd: ANYDB_DIR
      })`git commit -m ${'release: ' + tag} -- ${changedFiles}`
    }
  }
  await ensureTag(ANYDB_DIR, 'anydb', tag, opts.dryRun)
  const refs = ['HEAD:main', 'refs/tags/' + tag]
  if (!opts.skipOrigin)
    await pushRepo(ANYDB_DIR, 'anydb', 'origin', refs, opts.dryRun)
  await pushRepo(ANYDB_DIR, 'anydb', GITHUB_ANYDB_SSH, refs, opts.dryRun)

  console.log(
    opts.dryRun
      ? '\nDry run finished.'
      : `\nReleased ${tag} to GitHub Actions pipeline.`
  )
}

await main()
