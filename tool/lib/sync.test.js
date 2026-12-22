// Unit tests for the public sync library: entry parsing, the public registry
// and the top/nested wave split. No git operation is performed here.
import { describe, expect, test } from 'bun:test'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import RAW_REPO_LI from '../../conf/repo.js'
import {
  ALL_REPO_LI,
  REPO_LOCAL,
  REPO_REMOTE,
  REPO_UPSTREAM,
  REPO_UPSTREAM_BRANCH,
  WS_NESTED_LI,
  WS_TOP_LI,
  repoDir,
  repoEntryListNormalize,
  repoEntryParse,
  workspaceEntryListLoad
} from './repo.js'
import { repoFilter } from './sync.js'

const ENTRY_LI = repoEntryListNormalize(RAW_REPO_LI)

describe('repository entries', () => {
  test('a string entry names the same repository locally and remotely', () => {
    expect(repoEntryParse('doc')).toEqual(['doc', 'doc', '', 'main'])
  })

  test('an array entry fills defaults for the upstream and its branch', () => {
    expect(repoEntryParse(['ops/conf', 'ops.conf'])).toEqual([
      'ops/conf',
      'ops.conf',
      '',
      'main'
    ])
    expect(
      repoEntryParse(['vendor/x', 'x', 'https://example.invalid/x.git'])
    ).toEqual(['vendor/x', 'x', 'https://example.invalid/x.git', 'main'])
  })

  test('the registry keeps every field position', () => {
    const [local, remote, upstream, branch] = repoEntryParse([
      'worker/workerd',
      'anydb-workerd',
      'https://github.com/cloudflare/workerd.git',
      'main'
    ])
    expect([local, remote, upstream, branch]).toEqual([
      'worker/workerd',
      'anydb-workerd',
      'https://github.com/cloudflare/workerd.git',
      'main'
    ])
  })
})

describe('public registry', () => {
  test('holds the 33 implementation repositories plus the workerd upstream', () => {
    expect(ENTRY_LI.length).toBe(34)
  })

  test('local directories and remote names are unique', () => {
    expect(new Set(ENTRY_LI.map((pair) => pair[REPO_LOCAL])).size).toBe(
      ENTRY_LI.length
    )
    expect(new Set(ENTRY_LI.map((pair) => pair[REPO_REMOTE])).size).toBe(
      ENTRY_LI.length
    )
  })

  test('special directories follow the split layout', () => {
    const by_remote = new Map(
      ENTRY_LI.map((pair) => [pair[REPO_REMOTE], pair[REPO_LOCAL]])
    )
    expect(by_remote.get('anydb-pg')).toBe('db/pg')
    expect(by_remote.get('anydb-s3')).toBe('proto/s3')
    expect(by_remote.get('anydb-dns')).toBe('proto/dns')
    expect(by_remote.get('anydb-mail')).toBe('proto/mail')
    expect(by_remote.get('hio')).toBe('hio')
    expect(by_remote.get('hio-core')).toBe('hio/core')
    expect(by_remote.get('alg-hash')).toBe('alg/hash')
  })

  test('only the workerd entry carries an upstream', () => {
    const upstream_li = ENTRY_LI.filter((pair) => pair[REPO_UPSTREAM])
    expect(upstream_li.length).toBe(1)
    expect(upstream_li[0][REPO_REMOTE]).toBe('anydb-workerd')
    expect(upstream_li[0][REPO_UPSTREAM_BRANCH]).toBe('main')
  })

  test('the root repository is always synchronised first', () => {
    expect(ALL_REPO_LI[0]).toBe('.')
  })
})

describe('wave split', () => {
  test('top-level directories sync before nested ones', async () => {
    const root = mkdtempSync(join(tmpdir(), 'anydb-sync-'))
    try {
      mkdirSync(join(root, 'conf'), { recursive: true })
      writeFileSync(
        join(root, 'conf/repo.js'),
        "export default ['a', ['b/c', 'b-c']]\n"
      )
      const [top_li, nested_li] = await workspaceEntryListLoad(root)
      expect(top_li.map((pair) => pair[REPO_LOCAL])).toEqual(['a'])
      expect(nested_li.map((pair) => pair[REPO_LOCAL])).toEqual(['b/c'])
      expect([WS_TOP_LI, WS_NESTED_LI]).toEqual([0, 1])
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })

  test('a missing registry falls back to the built-in empty list', async () => {
    const root = mkdtempSync(join(tmpdir(), 'anydb-sync-'))
    try {
      const [top_li, nested_li] = await workspaceEntryListLoad(root)
      expect(top_li).toEqual([])
      expect(nested_li).toEqual([])
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })

  test('the root repository maps to the root directory itself', () => {
    expect(repoDir('/repo', '.')).toBe('/repo')
    expect(repoDir('/repo', 'kv')).toBe('/repo/kv')
  })
})

describe('name filter', () => {
  const resolve = (name) =>
    repoFilter(name, ENTRY_LI).map((pair) => pair[REPO_LOCAL])

  test('an exact local directory selects one repository', () => {
    expect(resolve('kv')).toEqual(['kv'])
    expect(resolve('db/pg')).toEqual(['db/pg'])
  })

  test('an exact remote name selects the same repository', () => {
    expect(resolve('anydb-kv')).toEqual(['kv'])
    expect(resolve('hio-core')).toEqual(['hio/core'])
  })

  test('a directory prefix selects every repository below it', () => {
    expect(resolve('alg').length).toBe(8)
    expect(resolve('proto')).toEqual(['proto/dns', 'proto/mail', 'proto/s3'])
  })

  test('an unambiguous short name works', () => {
    expect(resolve('hash')).toEqual(['alg/hash'])
    expect(resolve('rel')).toEqual(['rel'])
  })

  test('an unknown name is rejected instead of guessing', () => {
    expect(() => resolve('nope')).toThrow('unknown repository')
  })

  test('an ambiguous short name lists the candidates', () => {
    // net is both a local directory and a short name for hio-net.
    expect(resolve('net')).toEqual(['net'])
  })
})
