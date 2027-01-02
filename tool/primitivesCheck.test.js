import { afterEach, beforeEach, expect, test } from 'bun:test'
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import checkPrimitives, {
  checkMicroCrateAdmission,
  loadPrimitivesRegistry,
  scanForbiddenCrateDeps,
  scanForbiddenReimplementations
} from './primitivesCheck.js'
import { filterNewForbiddenCrateDeps } from './lib/fastGateScan.js'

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
      canonical_paths: ['alg/base', 'alg/codec/crc32c_simd'],
      canonical_entry: 'anydb_alg_base::crc32c',
      forbidden_fn_patterns: ['fn crc32c('],
      forbidden_crate_deps: ['crc32fast']
    },
    {
      id: 'varint',
      canonical_crate: 'anydb_alg_base',
      canonical_path: 'alg/base',
      canonical_paths: ['alg/base'],
      canonical_entry: 'anydb_alg_base::varint',
      forbidden_fn_patterns: ['fn encode_var_u64('],
      forbidden_crate_deps: ['unsigned-varint']
    },
    {
      id: 'byte_cursor_and_prefix',
      canonical_crate: 'anydb_alg_base',
      canonical_path: 'alg/base',
      canonical_paths: ['alg/base'],
      canonical_entry: 'anydb_alg_base::byte_cursor',
      forbidden_fn_patterns: ['fn read_u64_le('],
      forbidden_crate_deps: ['percent-encoding']
    }
  ],
  summary: {
    repo_total_crates: 3,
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
  write('alg/codec/crc32c_simd/Cargo.toml', '[package]\nname = "crc32c_simd"\n')
  write('alg/codec/crc32c_simd/src/lib.rs', 'pub fn x() {}\n')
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
  const entries = makeValidEntries()
  entries['alg/codec/crc32c_simd'] = {
    crate: 'crc32c_simd',
    path: 'alg/codec/crc32c_simd',
    domain: 'alg',
    kind: 'library',
    description: 'crc32c wrapper',
    capabilities: ['crc32c'],
    canonical_entry: 'anydb_alg_base::crc32c',
    public_exports: ['crc32c'],
    features: [],
    src_files: 1,
    src_lines: 1,
    is_micro_crate: true,
    prod_callers_count: 0,
    dev_callers_count: 0,
    forbidden_alternatives: []
  }
  write(
    'conf/primitives.json',
    JSON.stringify(
      makeRegistry(entries, {
        summary: {
          repo_total_crates: 3,
          scope_total_crates: 3,
          by_domain: { alg: 2, hio: 1, spi: 0 },
          micro_crates_in_scope: 2
        }
      })
    )
  )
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

test('detects dead links, orphan crates, feature drift, and dead forbidden canonical_paths', () => {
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

  // Dead link and dead entry in canonical_paths array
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
            canonical_path: 'alg/base',
            canonical_paths: ['alg/base', 'alg/missing_sub'],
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
  expect(
    errRes.violations.some(
      (v) => v.kind === 'dead_forbidden_path' && v.path === 'alg/missing_sub'
    )
  ).toBe(true)
})

test('scanForbiddenReimplementations detects multiline, spaced, and generic signatures while ignoring tests/examples/benches', () => {
  const reg = loadPrimitivesRegistry(tempDir).data
  const rsText = [
    '// fn crc32c(ignored: &[u8]) {}',
    'pub fn crc32c (data: &[u8]) -> u32 { 0 }',
    'pub fn crc32c',
    '  (data: &[u8]) -> u32 { 1 }',
    "pub fn read_u64_le<'a>(buf: &'a [u8]) -> u64 { 0 }",
    'pub fn encode_var_u64<const N: usize>(v: u64, out: &mut [u8; N]) -> usize { 0 }',
    'trait SkipDecl { fn crc32c(data: &[u8]) -> u32; }'
  ].join('\n')

  const hits = scanForbiddenReimplementations(
    'kv/lsm/src/crc.rs',
    rsText,
    new Set([1, 2, 3, 4, 5, 6, 7]),
    reg
  )
  expect(hits.map((h) => [h.line, h.ruleId])).toEqual([
    [2, 'crc32c'],
    [3, 'crc32c'],
    [5, 'byte_cursor_and_prefix'],
    [6, 'varint']
  ])

  // Production src/i18n/mod.rs is scanned, while tests/, examples/, benches/, src/tests/ are skipped.
  expect(
    scanForbiddenReimplementations(
      'alg/text/mcut/src/i18n/mod.rs',
      'fn crc32c(d: &[u8]) -> u32 { 0 }\n',
      new Set([1]),
      reg
    )
  ).toHaveLength(1)

  for (const exemptPath of [
    'kv/lsm/tests/crc_test.rs',
    'kv/lsm/examples/demo.rs',
    'kv/lsm/benches/bench.rs',
    'kv/lsm/src/tests/unit.rs',
    'alg/base/src/crc32c.rs'
  ]) {
    expect(
      scanForbiddenReimplementations(exemptPath, rsText, new Set([1, 2, 3, 4, 5, 6]), reg)
    ).toEqual([])
  }

  // alg/codec/crc32c_simd is exempt for crc32c, while still checked for unrelated rules.
  expect(
    scanForbiddenReimplementations(
      'alg/codec/crc32c_simd/src/lib.rs',
      'pub fn crc32c(data: &[u8]) -> u32 { 0 }\n',
      new Set([1]),
      reg
    )
  ).toEqual([])
})

test('live repo thin wrappers and multi-canonical crates produce zero false positives', () => {
  const liveReg = loadPrimitivesRegistry(LIVE_ROOT).data
  const zeroFalsePositivePaths = [
    'spi/obj/src/checksum.rs',
    'alg/net/aws_sigv4/src/uri.rs',
    'net/src/cancel.rs',
    'alg/codec/icode/src/varint.rs',
    'alg/codec/icode/src/pack/str/mod.rs',
    'alg/codec/pg_bytea/src/lib.rs',
    'alg/codec/pg_temporal_wire/src/types.rs',
    'alg/codec/byte_b64/src/lib.rs',
    'alg/net/mapped_cidr/src/lib.rs',
    'alg/struct/ext_sort/src/codec.rs',
    'alg/struct/ptr_mph/src/codec.rs',
    'alg/codec/chunk_aead/src/secret.rs',
    'proto/s3/gateway/src/auth.rs',
    'type/core/expr/src/eval/text/basic.rs'
  ]
  for (const rel of zeroFalsePositivePaths) {
    const content = readFileSync(join(LIVE_ROOT, rel), 'utf8')
    expect(
      scanForbiddenReimplementations(rel, content, null, liveReg)
    ).toEqual([])
  }
})

test('scanForbiddenCrateDeps blocks banned production and target deps while allowing dev-dependencies and canonical crates', () => {
  const liveReg = loadPrimitivesRegistry(LIVE_ROOT).data
  const badToml = [
    '[package]',
    'name = "bad_crate"',
    '[dependencies]',
    'crc = { package = "crc32fast", version = "1" }',
    'tokio = "1"',
    '[target."cfg(unix)".dependencies]',
    'hex = "0.4"',
    '[dev-dependencies]',
    'base64 = "0.22"',
    'chrono = "0.4"'
  ].join('\n')

  const hits = scanForbiddenCrateDeps('kv/bad/Cargo.toml', badToml, liveReg)
  expect(hits.map((h) => [h.section, h.crate])).toEqual([
    ['dependencies', 'crc32fast'],
    ['dependencies', 'tokio'],
    ['target.cfg(unix).dependencies', 'hex']
  ])

  // Canonical crate is exempt for its own rule (crc32fast in alg/base) while still checked for unrelated rules (tokio, hex).
  expect(
    scanForbiddenCrateDeps('alg/base/Cargo.toml', badToml, liveReg).map(
      (h) => h.crate
    )
  ).toEqual(['tokio', 'hex'])
  expect(
    scanForbiddenCrateDeps('hio/bench/suite/Cargo.toml', badToml, liveReg)
  ).toEqual([])
})

test('checkMicroCrateAdmission handles workspace roots, excludes src/tests/, and checks min_prod_callers', () => {
  const reg = loadPrimitivesRegistry(tempDir).data

  // Workspace-only Cargo.toml without [package] or src/ is skipped.
  write('ws_only/Cargo.toml', '[workspace]\nmembers = []\n')
  const wsCheck = checkMicroCrateAdmission(tempDir, 'ws_only/Cargo.toml', reg)
  expect(wsCheck.ok).toBe(true)
  expect(wsCheck.skipped).toBe('workspace')

  // Padding lines inside src/tests/ cannot bypass the 200-line threshold.
  write('alg/padded/Cargo.toml', '[package]\nname = "alg_padded"\n')
  write('alg/padded/src/lib.rs', 'pub fn small() {}\n')
  write(
    'alg/padded/src/tests/pad.rs',
    Array.from({ length: 250 }, (_, i) => `fn t${i}() {}`).join('\n') + '\n'
  )
  const paddedCheck = checkMicroCrateAdmission(
    tempDir,
    'alg/padded/Cargo.toml',
    reg
  )
  expect(paddedCheck.ok).toBe(false)
  expect(paddedCheck.totalSrcLines).toBe(1)

  // Micro-crate (200..300 lines) with < 2 prod callers fails, and passes with >= 2 prod callers.
  write('alg/mid/Cargo.toml', '[package]\nname = "alg_mid"\n')
  write(
    'alg/mid/src/lib.rs',
    Array.from({ length: 240 }, (_, i) => `pub fn m${i}() {}`).join('\n') + '\n'
  )
  write(
    'caller1/Cargo.toml',
    '[package]\nname = "caller1"\n[dependencies]\nalg_mid = { path = "../alg/mid" }\n'
  )
  const oneCaller = checkMicroCrateAdmission(tempDir, 'alg/mid/Cargo.toml', reg)
  expect(oneCaller.ok).toBe(false)
  expect(oneCaller.prodCallersCount).toBe(1)

  write(
    'caller2/Cargo.toml',
    '[package]\nname = "caller2"\n[dependencies]\nalg_mid = { path = "../alg/mid" }\n'
  )
  const twoCallers = checkMicroCrateAdmission(
    tempDir,
    'alg/mid/Cargo.toml',
    reg
  )
  expect(twoCallers.ok).toBe(true)
  expect(twoCallers.prodCallersCount).toBe(2)

  // Large crate (> 300 lines) with 1 caller passes with low_prod_callers warning.
  const baseCheck = checkMicroCrateAdmission(tempDir, 'alg/base/Cargo.toml', reg)
  expect(baseCheck.ok).toBe(true)
  expect(baseCheck.warnings.some((w) => w.kind === 'low_prod_callers')).toBe(
    true
  )
})

test('blocks challenger bypass vectors: raw-pointer loop, recursive same-name self-call, and Fn(...) -> generic arrow', () => {
  const liveReg = loadPrimitivesRegistry(LIVE_ROOT).data

  // 1. Raw-pointer loop reimplementation must NOT be bypassed.
  const rawPtrLoop = [
    'unsafe fn crc32c(ptr: *const u8, len: usize) -> u32 {',
    '  let mut acc = 0_u32;',
    '  for i in 0..len { acc ^= *ptr.add(i) as u32; }',
    '  acc',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/ptr_crc.rs',
      rawPtrLoop,
      new Set([1]),
      liveReg
    ).map((h) => [h.line, h.ruleId])
  ).toEqual([[1, 'crc32c']])

  // 2. Importing another module from anydb_alg_base + recursive self-call must NOT be bypassed.
  const selfRecursion = [
    'use anydb_alg_base::varint;',
    'fn crc32c(data: &[u8]) -> u32 {',
    '  if data.is_empty() { return 0; }',
    '  crc32c(&data[1..])',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/rec_crc.rs',
      selfRecursion,
      new Set([2]),
      liveReg
    ).map((h) => [h.line, h.ruleId])
  ).toEqual([[2, 'crc32c']])

  // 3. Generic trait bound with `->` / `=>` inside `<...>` must still match `(` and catch reimplementation.
  const fnTraitGeneric = [
    'pub fn crc32c<F: Fn(u8) -> u32>(data: &[u8], _f: F) -> u32 {',
    '  data.len() as u32',
    '}',
    'pub fn encode_var_u64<F: FnOnce(u64) -> Option<usize>>(v: u64, _f: F) -> usize {',
    '  v as usize',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/gen_crc.rs',
      fnTraitGeneric,
      new Set([1, 4]),
      liveReg
    ).map((h) => [h.line, h.ruleId])
  ).toEqual([
    [1, 'crc32c'],
    [4, 'varint']
  ])
})

test('GV9_21: blocks dead-branch, let _, iter-fold, missing sha2 use, build-dependencies, and malformed Cargo.toml', () => {
  const liveReg = loadPrimitivesRegistry(LIVE_ROOT).data

  const deadIfBypass = [
    'fn crc32c(data: &[u8]) -> u32 {',
    '  if false { return crc32c_simd::crc32c(data); }',
    '  data.len() as u32',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/if_crc.rs',
      deadIfBypass,
      new Set([1]),
      liveReg
    )
  ).toHaveLength(1)

  const discardBypass = [
    'fn crc32c(data: &[u8]) -> u32 {',
    '  let _ = crc32c_simd::crc32c(&[]);',
    '  data.len() as u32',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/discard_crc.rs',
      discardBypass,
      new Set([1]),
      liveReg
    )
  ).toHaveLength(1)

  const iterFoldBypass = [
    'fn crc32c(data: &[u8]) -> u32 {',
    '  data.iter().fold(0_u32, |acc, b| acc ^ (*b as u32))',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/iter_crc.rs',
      iterFoldBypass,
      new Set([1]),
      liveReg
    )
  ).toHaveLength(1)

  const fakeShaNoUse = [
    'struct Sha256;',
    'impl Sha256 { fn digest(_: &[u8]) -> [u8; 32] { [0; 32] } }',
    'fn sha256(value: Datum, ctx: &EvalCtx) -> Result<Datum> {',
    '  let out = Sha256::digest(value);',
    '  Ok(ctx.wrap(out))',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/fake_sha.rs',
      fakeShaNoUse,
      new Set([3]),
      liveReg
    )
  ).toHaveLength(1)

  const buildDepToml = [
    '[package]',
    'name = "bad_build_crate"',
    '[build-dependencies]',
    'crc32fast = "1"',
    '[target."cfg(unix)".build-dependencies]',
    'tokio = "1"'
  ].join('\n')
  expect(
    scanForbiddenCrateDeps('kv/bad_build/Cargo.toml', buildDepToml, liveReg).map(
      (h) => [h.section, h.crate]
    )
  ).toEqual([
    ['build-dependencies', 'crc32fast'],
    ['target.cfg(unix).build-dependencies', 'tokio']
  ])

  const reg = loadPrimitivesRegistry(tempDir).data
  write('alg/broken/Cargo.toml', '[package\nname = "broken"')
  write(
    'alg/broken/src/lib.rs',
    Array.from({ length: 220 }, (_, i) => `pub fn ok_${i}() {}`).join('\n')
  )
  const brokenAdm = checkMicroCrateAdmission(
    tempDir,
    'alg/broken/Cargo.toml',
    reg
  )
  expect(brokenAdm.ok).toBe(false)
  expect(brokenAdm.detail).toContain('Cargo.toml 解析失败')
})

test('GV11_25: blocks corrupt TOML in scanForbiddenCrateDeps/countCrateProdCallers, early-return bypasses, fake use sha2, match dead branches, and closures', () => {
  const liveReg = loadPrimitivesRegistry(LIVE_ROOT).data
  const reg = loadPrimitivesRegistry(tempDir).data

  // 1. Corrupt Cargo.toml in scanForbiddenCrateDeps returns explicit cargo_parse_error violation.
  const depParseHits = scanForbiddenCrateDeps(
    'kv/broken/Cargo.toml',
    '[dependencies\ncrc32fast = "1"',
    liveReg
  )
  expect(depParseHits).toHaveLength(1)
  expect(depParseHits[0].kind).toBe('cargo_parse_error')
  expect(depParseHits[0].file).toBe('kv/broken/Cargo.toml')
  expect(depParseHits[0].detail).toContain('Cargo.toml 解析失败')
  expect(
    filterNewForbiddenCrateDeps(
      depParseHits,
      'kv/broken/Cargo.toml',
      '[dependencies\ncrc32fast = "1"',
      {
        entryStatus: 'M',
        mode: 'staged',
        addedLinesSet: new Set([1]),
        primitivesData: liveReg
      }
    )
  ).toEqual(depParseHits)

  // 2. Corrupt unrelated Cargo.toml fails closed in countCrateProdCallers via checkMicroCrateAdmission.
  write('alg/other_broken/Cargo.toml', '[package\nname = "other_broken"')
  write('alg/valid_new/Cargo.toml', '[package]\nname = "alg_valid_new"\n')
  write(
    'alg/valid_new/src/lib.rs',
    Array.from({ length: 220 }, (_, i) => `pub fn v_${i}() {}`).join('\n')
  )
  const callerBrokenAdm = checkMicroCrateAdmission(
    tempDir,
    'alg/valid_new/Cargo.toml',
    reg
  )
  expect(callerBrokenAdm.ok).toBe(false)
  expect(callerBrokenAdm.detail).toContain('alg/other_broken/Cargo.toml')
  expect(callerBrokenAdm.detail).toContain('Cargo.toml 解析失败')

  // 3. byte_cursor_and_prefix and crypto_primitives cannot bypass statement structure checks via early return.
  const twoStmtPtrNonLet = [
    'unsafe fn read_u64_le(p: *const u8) -> u64 {',
    '  custom_decode(p);',
    '  p.cast::<u64>().read_unaligned()',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/ptr_two.rs',
      twoStmtPtrNonLet,
      new Set([1]),
      liveReg
    )
  ).toHaveLength(1)

  const twoStmtPtrDeadLet = [
    'unsafe fn read_u64_le(p: *const u8) -> u64 {',
    '  let _raw = p.cast::<u64>().read_unaligned();',
    '  custom_decode(p)',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/ptr_dead_let.rs',
      twoStmtPtrDeadLet,
      new Set([1]),
      liveReg
    )
  ).toHaveLength(1)

  const twoStmtShaNonLet = [
    'use sha2::Sha256;',
    'fn sha256(value: Datum, ctx: &EvalCtx) -> Result<Datum> {',
    '  custom_hash(value);',
    '  Ok(ctx.wrap(Sha256::digest(&[])))',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/sha_two_nonlet.rs',
      twoStmtShaNonLet,
      new Set([2]),
      liveReg
    )
  ).toHaveLength(1)

  const twoStmtShaUnusedLet = [
    'use sha2::Sha256;',
    'fn sha256(value: Datum, ctx: &EvalCtx) -> Result<Datum> {',
    '  let unused = Sha256::digest(&[]);',
    '  custom_hash(value, ctx)',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/sha_unused_let.rs',
      twoStmtShaUnusedLet,
      new Set([2]),
      liveReg
    )
  ).toHaveLength(1)

  // 4. Fake `use sha2` imports that do not bind `Sha256` symbol must be blocked.
  for (const [label, useLine] of [
    ['digest_only', 'use sha2::Digest;'],
    ['aliased_away', 'use sha2::{Sha256 as OtherSha};'],
    ['nested_fake_root', 'use fake::sha2::Sha256;'],
    ['module_only', 'use my_crate::sha2;']
  ]) {
    const fakeShaSrc = [
      useLine,
      'struct Sha256;',
      'impl Sha256 { fn digest(_: &[u8]) -> [u8; 32] { [0; 32] } }',
      'fn sha256(value: Datum, ctx: &EvalCtx) -> Result<Datum> {',
      '  let out = Sha256::digest(value);',
      '  Ok(ctx.wrap(out))',
      '}'
    ].join('\n')
    expect(
      scanForbiddenReimplementations(
        `kv/lsm/src/fake_${label}.rs`,
        fakeShaSrc,
        new Set([4]),
        liveReg
      )
    ).toHaveLength(1)
  }

  // Positive control: exact Sha256 binding in `use sha2::{Digest, Sha256};` still passes.
  const validShaBridge = [
    'use sha2::{Digest, Sha256};',
    'fn sha256(value: Datum, ctx: &EvalCtx) -> Result<Datum> {',
    '  let out = Sha256::digest(value);',
    '  Ok(ctx.wrap(out))',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/valid_sha.rs',
      validShaBridge,
      new Set([2]),
      liveReg
    )
  ).toEqual([])

  // 5. Single-statement match dead-branch bypasses must be blocked.
  const matchDeadBranch = [
    'fn crc32c(data: &[u8]) -> u32 {',
    '  match false { true => crc32c_simd::crc32c(data), false => data.len() as u32 }',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/match_dead.rs',
      matchDeadBranch,
      new Set([1]),
      liveReg
    )
  ).toHaveLength(1)

  const matchWildcardDiscard = [
    'fn crc32c(data: &[u8]) -> u32 {',
    '  match crc32c_simd::crc32c(&[]) { _ => data.len() as u32 }',
    '}'
  ].join('\n')
  expect(
    scanForbiddenReimplementations(
      'kv/lsm/src/match_wild.rs',
      matchWildcardDiscard,
      new Set([1]),
      liveReg
    )
  ).toHaveLength(1)

  // 6. Closure bypasses must be blocked.
  const closureCases = [
    [
      'immediately_invoked',
      'fn crc32c(data: &[u8]) -> u32 {\n  (|_| data.len() as u32)(crc32c_simd::crc32c(&[]))\n}'
    ],
    [
      'dead_zero_arg_closure',
      'fn crc32c(data: &[u8]) -> u32 {\n  let f = || crc32c_simd::crc32c(data);\n  data.len() as u32\n}'
    ],
    [
      'two_stmt_closure_discard',
      'fn crc32c(data: &[u8]) -> u32 {\n  let x = crc32c_simd::crc32c(&[]);\n  (|_| data.len() as u32)(x)\n}'
    ]
  ]
  for (const [name, src] of closureCases) {
    expect(
      scanForbiddenReimplementations(
        `kv/lsm/src/closure_${name}.rs`,
        src,
        new Set([1]),
        liveReg
      )
    ).toHaveLength(1)
  }
})
