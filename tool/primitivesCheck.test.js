import { afterEach, beforeEach, expect, test } from 'bun:test'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import checkPrimitives, {
  checkMicroCrateAdmission,
  loadPrimitivesRegistry,
  scanForbiddenReimplementations
} from './primitivesCheck.js'

const LIVE_ROOT = resolve(import.meta.dirname, '..')

let tempDir
const write = (rel, text) => {
  const full = join(tempDir, rel)
  mkdirSync(dirname(full), { recursive: true })
  writeFileSync(full, text, 'utf8')
}

const makeRegistry = (entries, overrides = {}) => ({
  version: 1,
  micro_crate_policy: {
    min_src_lines: 200,
    min_prod_callers: 2,
    require_independent_publish_value: true,
    micro_crate_threshold: { max_src_files: 2, max_src_lines: 300 },
    exempt_kinds: ['data_pack', 'test_fixture', 'proc_macro']
  },
  forbidden_reimplementations: [
    {
      id: 'crc32c',
      canonical_crate: 'anydb_alg_base',
      canonical_path: 'alg/base',
      canonical_entry: 'anydb_alg_base::crc32c',
      forbidden_fn_patterns: ['fn crc32c('],
      forbidden_crate_deps: ['crc32fast']
    }
  ],
  summary: {
    repo_total_crates: 2,
    scope_total_crates: 2,
    by_domain: { alg: 1, hio: 1, spi: 0 },
    micro_crates_in_scope: 1
  },
  entries,
  ...overrides
})

const makeValidEntries = () => ({
  'alg/base': {
    crate: 'anydb_alg_base',
    path: 'alg/base',
    domain: 'alg',
    kind: 'library',
    description: 'base',
    capabilities: ['base', 'crc32c'],
    canonical_entry: 'anydb_alg_base',
    public_exports: ['crc32c'],
    features: ['default', 'std'],
    src_files: 1,
    src_lines: 305,
    is_micro_crate: true,
    prod_callers_count: 1,
    dev_callers_count: 0,
    forbidden_alternatives: []
  },
  'hio/core': {
    crate: 'hio_core',
    path: 'hio/core',
    domain: 'hio',
    kind: 'library',
    description: 'core',
    capabilities: ['async'],
    canonical_entry: 'hio_core',
    public_exports: ['spawn'],
    features: [],
    src_files: 3,
    src_lines: 320,
    is_micro_crate: false,
    prod_callers_count: 0,
    dev_callers_count: 0,
    forbidden_alternatives: []
  }
})

beforeEach(() => {
  tempDir = mkdtempSync(join(tmpdir(), 'anydb-primitives-test-'))
  write(
    'alg/base/Cargo.toml',
    '[package]\nname = "anydb_alg_base"\n[features]\ndefault = []\nstd = []\n'
  )
  write(
    'alg/base/src/lib.rs',
    Array.from({ length: 305 }, (_, i) => `pub fn f${i}() {}`).join('\n') + '\n'
  )
  write(
    'hio/core/Cargo.toml',
    '[package]\nname = "hio_core"\n[dependencies]\nanydb_alg_base = { path = "../../alg/base" }\n'
  )
  write(
    'hio/core/src/lib.rs',
    Array.from({ length: 120 }, (_, i) => `pub fn a${i}() {}`).join('\n') + '\n'
  )
  write(
    'hio/core/src/m1.rs',
    Array.from({ length: 100 }, (_, i) => `pub fn b${i}() {}`).join('\n') + '\n'
  )
  write(
    'hio/core/src/m2.rs',
    Array.from({ length: 100 }, (_, i) => `pub fn c${i}() {}`).join('\n') + '\n'
  )
  write('conf/primitives.json', JSON.stringify(makeRegistry(makeValidEntries())))
})

afterEach(() => {
  rmSync(tempDir, { recursive: true, force: true })
})

test('live conf/primitives.json passes checkPrimitives with zero dead links or orphans', () => {
  const res = checkPrimitives(LIVE_ROOT)
  expect(res.ok).toBe(true)
  expect(res.violations).toEqual([])
  expect(res.scope_crates).toBe(154)
  expect(res.by_domain).toEqual({ alg: 89, hio: 51, spi: 14 })
  expect(res.micro_crates_in_scope).toBe(31)
})

test('detects dead links, orphan crates, feature drift, and dead forbidden canonical_path', () => {
  expect(checkPrimitives(tempDir).ok).toBe(true)

  // Orphan crate in spi/
  write('spi/orphan/Cargo.toml', '[package]\nname = "anydb_spi_orphan"\n')
  write('spi/orphan/src/lib.rs', 'pub trait Orphan {}\n')
  const orphanRes = checkPrimitives(tempDir)
  expect(orphanRes.ok).toBe(false)
  expect(
    orphanRes.violations.some(
      (v) => v.kind === 'orphan_crate' && v.path === 'spi/orphan'
    )
  ).toBe(true)

  // Dead link and bad forbidden_reimplementations canonical_path
  const entries = makeValidEntries()
  entries['alg/ghost'] = { ...entries['alg/base'], path: 'alg/ghost' }
  entries['hio/core'].features = ['unexpected']
  write(
    'conf/primitives.json',
    JSON.stringify(
      makeRegistry(entries, {
        forbidden_reimplementations: [
          {
            id: 'dead',
            canonical_crate: 'missing',
            canonical_path: 'alg/missing',
            canonical_entry: 'missing',
            forbidden_fn_patterns: ['fn nope('],
            forbidden_crate_deps: []
          }
        ]
      })
    )
  )
  const errRes = checkPrimitives(tempDir)
  expect(errRes.ok).toBe(false)
  expect(errRes.violations.some((v) => v.kind === 'dead_link')).toBe(true)
  expect(errRes.violations.some((v) => v.kind === 'features_mismatch')).toBe(
    true
  )
  expect(errRes.violations.some((v) => v.kind === 'dead_forbidden_path')).toBe(
    true
  )
})

test('checkMicroCrateAdmission and scanForbiddenReimplementations enforce CG1_24 policies', () => {
  const reg = loadPrimitivesRegistry(tempDir).data
  write('alg/tiny/Cargo.toml', '[package]\nname = "tiny"\n')
  write('alg/tiny/src/lib.rs', 'pub fn x() {}\n')

  const tinyCheck = checkMicroCrateAdmission(tempDir, 'alg/tiny/Cargo.toml', reg)
  expect(tinyCheck.ok).toBe(false)
  expect(tinyCheck.totalSrcLines).toBe(1)

  const baseCheck = checkMicroCrateAdmission(tempDir, 'alg/base/Cargo.toml', reg)
  expect(baseCheck.ok).toBe(true)

  const rsText = [
    '// fn crc32c(ignored: &[u8]) {}',
    'pub fn crc32c(data: &[u8]) -> u32 { 0 }',
    'const S: &str = "fn crc32c("; '
  ].join('\n')
  const hits = scanForbiddenReimplementations(
    'kv/lsm/src/crc.rs',
    rsText,
    new Set([1, 2, 3]),
    reg
  )
  expect(hits).toHaveLength(1)
  expect(hits[0].line).toBe(2)
  expect(hits[0].ruleId).toBe('crc32c')

  // Canonical crate itself is exempt.
  expect(
    scanForbiddenReimplementations(
      'alg/base/src/crc32c.rs',
      rsText,
      new Set([1, 2, 3]),
      reg
    )
  ).toEqual([])
})
