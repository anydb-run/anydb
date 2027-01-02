import { afterEach, beforeEach, expect, test } from 'bun:test'
import { execFileSync } from 'node:child_process'
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import {
  badgeLineIs,
  langLineIs,
  mdtUpdate,
  REPO_BRANCH,
  REPO_HOST,
  REPO_SLUG,
  repoInfo
} from './lib/readme.js'
import {
  buildBadgeLine,
  buildLangBar,
  readCrateName,
  readmeSync,
  SYNC_TOTAL,
  SYNC_UPDATED,
  updateMdt
} from './readme.js'

let tempDir
const write = (rel, text) => {
  const full = join(tempDir, rel)
  mkdirSync(dirname(full), { recursive: true })
  writeFileSync(full, text, 'utf8')
  return full
}

beforeEach(() => {
  tempDir = mkdtempSync(join(tmpdir(), 'anydb-readme-test-'))
})

afterEach(() => {
  rmSync(tempDir, { recursive: true, force: true })
})

test('readCrateName extracts package name and ignores comments or other sections', () => {
  write(
    'crate_a/Cargo.toml',
    '# name = "ignored"\n[workspace]\nmembers = ["x"]\n[package]\n# name = "commented"\nname = "anydb_demo"\nversion = "0.1.0"\n'
  )
  expect(readCrateName(join(tempDir, 'crate_a'))).toBe('anydb_demo')
  expect(readCrateName(join(tempDir, 'missing'))).toBe('')
})

test('buildBadgeLine generates repo and crate badges while preserving extra custom badges', () => {
  const firstLine =
    '[![AnyDB](https://img.shields.io/badge/website-anydb.run-blue)](https://anydb.run) ' +
    '[![CI](https://img.shields.io/badge/ci-passing-green.svg)](https://example.com/ci) ' +
    '[![license](https://img.shields.io/badge/license-MIT-blue.svg)](https://example.com/lic)'
  const line = buildBadgeLine('anydb', 'alg/base', 'anydb_alg_base', firstLine)

  expect(line).toContain('https://atomgit.com/anydb/anydb/tree/main/alg/base')
  expect(line).toContain('https://github.com/anydb-run/anydb/tree/main/alg/base')
  expect(line).toContain('https://crates.io/crates/anydb_alg_base')
  expect(line).toContain('https://docs.rs/anydb_alg_base')
  expect(line).toContain('[![CI](https://img.shields.io/badge/ci-passing-green.svg)](https://example.com/ci)')
  expect(line).not.toContain('website-anydb.run')
  expect(line).toContain('MulanPSL--2.0')
})

test('buildLangBar handles root, nested crates, and doc repo paths', () => {
  const rootNav = buildLangBar('anydb', '', 'main', 'atomgit.com')
  expect(rootNav).toContain(
    '[![English](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/en.svg)](https://atomgit.com/anydb/doc/blob/main/anydb/i18n/en/README.md)'
  )
  const crateNav = buildLangBar('anydb', 'alg/base', 'main', 'github.com')
  expect(crateNav).toContain(
    '[![简体中文](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/zh.svg)](https://github.com/anydb/doc/blob/main/anydb/alg/base/i18n/zh/README.md)'
  )
  const docNav = buildLangBar('doc', 'guide', 'main', 'atomgit.com')
  expect(docNav).toContain('anydb/doc/blob/main/guide/i18n/en/README.md')
  expect(langLineIs(rootNav)).toBe(true)
  expect(badgeLineIs(rootNav)).toBe(false)
})

test('updateMdt and mdtUpdate normalize headers, replace old lang bars, and append en include', () => {
  const badge = buildBadgeLine('anydb', 'alg/foo', 'foo')
  const nav = buildLangBar('anydb', 'alg/foo')
  const oldLang =
    '[![English](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.0.0/en.svg)](https://example.com/i18n/en/README.md)'
  const raw = `${badge}\r\n\r\n${oldLang}\r\n\r\n# Title\r\n\r\n\${ ./i18n/zh/README.md }\r\n`

  const next = updateMdt(raw, badge, nav)
  const lines = next.split('\n')
  expect(lines[0]).toBe(badge)
  expect(lines[2]).toBe(nav)
  expect(next).toContain('${ ./i18n/en/README.md }')
  expect(next).not.toContain('@i18n.site/svg@2.0.0')
  expect(next).not.toContain('\r\n')

  const emptyOut = mdtUpdate('', nav)
  expect(emptyOut).toBe(`${nav}\n`)
})

test('readmeSync updates README.mdt deterministically, ignores skipped dirs, and reads git repoInfo', () => {
  execFileSync('git', ['init', '-b', 'main'], { cwd: tempDir, stdio: 'ignore' })
  execFileSync(
    'git',
    ['remote', 'add', 'origin', 'git@ssh.atomgit.com:anydb/anydb.git'],
    { cwd: tempDir, stdio: 'ignore' }
  )

  const info = repoInfo(tempDir)
  expect(info[REPO_SLUG]).toBe('anydb/anydb')
  expect(info[REPO_HOST]).toBe('atomgit.com')
  expect(info[REPO_BRANCH]).toBe('main')

  const crateMdt = write('alg/demo/README.mdt', '# Demo\n')
  write('alg/demo/Cargo.toml', '[package]\nname = "demo_crate"\n')
  const skippedMdt = write('sh/ignored/README.mdt', '# Untouched\n')

  const first = readmeSync(tempDir)
  expect(first[SYNC_TOTAL]).toBe(1)
  expect(first[SYNC_UPDATED]).toBe(1)

  const synced = readFileSync(crateMdt, 'utf8')
  expect(synced).toContain('https://crates.io/crates/demo_crate')
  expect(synced).toContain('anydb/doc/blob/main/anydb/alg/demo/i18n/en/README.md')
  expect(synced).toContain('${ ./i18n/en/README.md }')
  expect(readFileSync(skippedMdt, 'utf8')).toBe('# Untouched\n')

  const second = readmeSync(tempDir)
  expect(second[SYNC_TOTAL]).toBe(1)
  expect(second[SYNC_UPDATED]).toBe(0)
})
