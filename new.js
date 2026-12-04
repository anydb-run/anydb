#!/usr/bin/env -S bun
import {
  cpSync,
  existsSync,
  mkdirSync,
  readFileSync,
  symlinkSync,
  writeFileSync
} from 'node:fs'
import { join, posix, resolve } from 'node:path'
import { buildBadgeLine, buildLangBar, updateMdt } from './tool/readme.js'

const ANYDB_ROOT = resolve(import.meta.dirname),
  TMPL_SRC = join(ANYDB_ROOT, 'sh/_tmpl/src'),
  DOC_ROOT = resolve(ANYDB_ROOT, '../doc/anydb'),
  CRATE_NAME_RE = /^[a-z][a-z0-9_]*$/

function fail(msg) {
  console.error(msg)
  process.exit(1)
}

function normalizeRelPath(raw) {
  if (!raw || raw.startsWith('/'))
    fail('usage: ./new.js <rel_path> [crate_name]')
  const clean = posix
    .normalize(raw.replaceAll('\\', '/'))
    .replace(/^\/+|\/+$/g, '')
  if (!clean || clean === '.' || clean === '..' || clean.startsWith('../')) {
    fail(`invalid rel_path: ${raw}`)
  }
  return clean
}

function registerWorkspace(relPath, crateName) {
  const manifestPath = join(ANYDB_ROOT, 'Cargo.toml')
  let toml = readFileSync(manifestPath, 'utf8')

  if (!toml.includes(`"${relPath}"`)) {
    const marker = '  "tests/diff_tier1",'
    if (!toml.includes(marker)) {
      fail('Cannot locate "tests/diff_tier1" marker in anydb/Cargo.toml')
    }
    toml = toml.replace(marker, `  "${relPath}",\n${marker}`)
  }

  const depHeader = `[workspace.dependencies.${crateName}]`
  if (!toml.includes(depHeader)) {
    const appMarker = '# Application shells.'
    if (!toml.includes(appMarker)) {
      fail('Cannot locate "# Application shells." marker in anydb/Cargo.toml')
    }
    toml = toml.replace(
      appMarker,
      `${depHeader}\npath = "${relPath}"\nversion = "0.1.0"\n\n${appMarker}`
    )
  }

  writeFileSync(manifestPath, toml, 'utf8')
}

const rawPath = Bun.argv[2]
if (!rawPath) fail('usage: ./new.js <rel_path> [crate_name]')

const relPath = normalizeRelPath(rawPath),
  crateName = Bun.argv[3] || `anydb_${relPath.replaceAll('/', '_')}`

if (!CRATE_NAME_RE.test(crateName)) {
  fail(`invalid crate_name: ${crateName}`)
}

const crateDir = join(ANYDB_ROOT, relPath)
if (existsSync(crateDir)) {
  fail(`target directory already exists: ${crateDir}`)
}

mkdirSync(join(crateDir, 'src'), { recursive: true })
mkdirSync(join(crateDir, 'tests'), { recursive: true })
cpSync(TMPL_SRC, join(crateDir, 'src'), { recursive: true })
writeFileSync(
  join(crateDir, 'tests/main.rs'),
  '#[test]\nfn smoke() {}\n',
  'utf8'
)

const cargoToml = `[package]
name = "${crateName}"
description = "${crateName}"
keywords = ["anydb"]
categories = ["database"]
version.workspace = true
edition.workspace = true
rust-version.workspace = true
license.workspace = true
repository.workspace = true
homepage.workspace = true

[lints]
workspace = true

[dependencies]
thiserror = "2.0.21"
`
writeFileSync(join(crateDir, 'Cargo.toml'), cargoToml, 'utf8')

const docI18nDir = join(DOC_ROOT, relPath, 'i18n'),
  docZhDir = join(docI18nDir, 'zh'),
  docZhReadme = join(docZhDir, 'README.md')

mkdirSync(docZhDir, { recursive: true })
if (!existsSync(docZhReadme)) {
  writeFileSync(docZhReadme, `# ${crateName}\n`, 'utf8')
}

const i18nLinkTarget = posix.relative(crateDir, docI18nDir)
symlinkSync(i18nLinkTarget, join(crateDir, 'i18n'))

const badgeLine = buildBadgeLine('anydb', relPath, crateName),
  navLine = buildLangBar('anydb', relPath),
  mdtText = updateMdt('${ ./i18n/en/README.md }', badgeLine, navLine)
writeFileSync(join(crateDir, 'README.mdt'), mdtText, 'utf8')

registerWorkspace(relPath, crateName)

console.log(`created ${relPath} (${crateName}) -> i18n -> ${i18nLinkTarget}`)
