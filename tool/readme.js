#!/usr/bin/env -S bun
import {
  existsSync,
  readdirSync,
  readFileSync,
  realpathSync,
  writeFileSync
} from 'node:fs'
import { basename, join, relative, resolve } from 'node:path'
import repoInfo, {
  REPO_BRANCH,
  REPO_HOST,
  REPO_SLUG
} from '../sh/lib/git/repoInfo.js'
import badgeLineIs from '../sh/lib/readme/badgeLineIs.js'
import langBar from '../sh/lib/readme/langBar.js'
import mdtUpdate from '../sh/lib/readme/mdtUpdate.js'

const SKIP_DIRS = new Set([
    '.git',
    'target',
    'node_modules',
    '.codegraph',
    'sh',
    'skill',
    '_tmpl',
    'i18n'
  ]),
  INCLUDE_RE = /\$\{\s*\.\/i18n\/[^/}\s]+\/README\.md\s*\}/g,
  EN_INCLUDE = '${ ./i18n/en/README.md }',
  CARGO_SECTION_RE = /^\[([^\]]+)\]/,
  CARGO_NAME_RE = /^name\s*=\s*"([^"]+)"/

export const SYNC_TOTAL = 0,
  SYNC_UPDATED = 1

function findMdt(dir, out = []) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (SKIP_DIRS.has(entry.name)) continue
    if (!entry.isDirectory() && !entry.isFile()) continue
    const full = join(dir, entry.name)
    if (entry.isDirectory()) findMdt(full, out)
    else if (entry.name === 'README.mdt') out.push(full)
  }
  return out
}

export function readCrateName(dir) {
  const cargoPath = join(dir, 'Cargo.toml')
  if (!existsSync(cargoPath)) return ''
  let section = ''
  for (const rawLine of readFileSync(cargoPath, 'utf8').split(/\r?\n/)) {
    const line = rawLine.trim()
    if (!line || line.startsWith('#')) continue
    const secMatch = line.match(CARGO_SECTION_RE)
    if (secMatch) {
      section = secMatch[1].trim()
      continue
    }
    if (section === 'package') {
      const nameMatch = line.match(CARGO_NAME_RE)
      if (nameMatch) return nameMatch[1]
    }
  }
  return ''
}

export function buildBadgeLine(
  repoName,
  relDir,
  crateName = '',
  firstLine = ''
) {
  const websiteBadge =
      '[![AnyDB](https://img.shields.io/badge/AnyDB-anydb.run-blue.svg)](https://anydb.run)',
    atomgitHref = relDir
      ? `https://atomgit.com/anydb/${repoName}/tree/main/${relDir}`
      : `https://atomgit.com/anydb/${repoName}`,
    atomgitBadge = `[![AtomGit](https://img.shields.io/badge/AtomGit-anydb%2F${repoName}-orange.svg)](${atomgitHref})`,
    githubHref = relDir
      ? `https://github.com/anydb-run/${repoName}/tree/main/${relDir}`
      : `https://github.com/anydb-run/${repoName}`,
    githubBadge = `[![GitHub](https://img.shields.io/badge/GitHub-anydb--run%2F${repoName}-181717.svg?logo=github)](${githubHref})`,
    licenseBadge =
      '[![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)'

  let extra = ''
  if (badgeLineIs(firstLine)) {
    extra = firstLine
      .trim()
      .split(/(?=\[!\[)/)
      .map((t) => t.trim())
      .filter(
        (t) =>
          t.length > 0 &&
          !t.includes('img.shields.io/badge/AnyDB-anydb.run') &&
          !t.includes('img.shields.io/badge/website-anydb.run') &&
          !t.includes('img.shields.io/badge/AtomGit-') &&
          !t.includes('img.shields.io/badge/GitHub-') &&
          !t.includes('img.shields.io/crates/v/') &&
          !t.includes('img.shields.io/docsrs/') &&
          !t.includes('img.shields.io/badge/license-')
      )
      .join(' ')
  }

  const badges = [websiteBadge, atomgitBadge, githubBadge]
  if (crateName) {
    badges.push(
      `[![crates.io](https://img.shields.io/crates/v/${crateName}.svg)](https://crates.io/crates/${crateName})`,
      `[![docs.rs](https://img.shields.io/docsrs/${crateName})](https://docs.rs/${crateName})`
    )
  }
  if (extra) badges.push(extra)
  badges.push(licenseBadge)
  return badges.join(' ')
}

export function buildLangBar(
  repoName,
  relDir,
  branch = 'main',
  host = 'atomgit.com'
) {
  const docRelDir =
    repoName === 'doc' ? relDir : relDir ? `${repoName}/${relDir}` : repoName
  return langBar(docRelDir, 'anydb/doc', branch, host)
}

export function updateMdt(raw, badgeLine, navLine) {
  const lines = raw.replaceAll('\r\n', '\n').split('\n'),
    first = lines[0] ?? '',
    hasBadge = badgeLineIs(first),
    rest = hasBadge ? lines.slice(1) : lines,
    firstNonEmpty = rest.findIndex((line) => line.trim() !== ''),
    bodyLines = firstNonEmpty === -1 ? [] : rest.slice(firstNonEmpty)

  let text =
    bodyLines.length > 0 ? [badgeLine, '', ...bodyLines].join('\n') : badgeLine
  text = text.replace(INCLUDE_RE, EN_INCLUDE)
  if (!text.includes(EN_INCLUDE)) {
    text = `${text}\n\n${EN_INCLUDE}`
  }

  const next = mdtUpdate(text, navLine)
  return next.replace(/\n*$/, '\n')
}

export function readmeSync(targetDir, repoNameOverride) {
  const rootDir = realpathSync(targetDir),
    info = repoInfo(rootDir),
    slug = info[REPO_SLUG],
    branch = info[REPO_BRANCH] || 'main',
    host = info[REPO_HOST] || 'atomgit.com',
    repoName =
      repoNameOverride || (slug ? slug.split('/').pop() : basename(rootDir)),
    files = findMdt(rootDir).sort()

  let updated = 0
  for (const file of files) {
    const dir = file.slice(0, -'/README.mdt'.length),
      rawRel = relative(rootDir, dir).replaceAll('\\', '/'),
      relDir = rawRel === '.' ? '' : rawRel,
      crateName = readCrateName(dir),
      raw = readFileSync(file, 'utf8'),
      firstLine = raw.split(/\r?\n/, 1)[0] ?? '',
      badgeLine = buildBadgeLine(repoName, relDir, crateName, firstLine),
      navLine = buildLangBar(repoName, relDir, branch, host),
      next = updateMdt(raw, badgeLine, navLine)

    if (next !== raw) {
      writeFileSync(file, next, 'utf8')
      updated += 1
    }
  }

  return [files.length, updated]
}

if (import.meta.main) {
  const targetDir = resolve(Bun.argv[2] ?? '.'),
    repoName = Bun.argv[3],
    res = readmeSync(targetDir, repoName)
  console.log(
    `${repoName || basename(realpathSync(targetDir))}: README.mdt scanned ${res[SYNC_TOTAL]}, updated ${res[SYNC_UPDATED]}`
  )
}
