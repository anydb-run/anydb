import { afterEach, beforeEach, expect, test } from 'bun:test'
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import {
  buildExpectedClippyMap,
  checkLintConfig,
  renderClippyToml,
  renderLintsSection,
  replaceLintsInCargoToml,
  writeLintConfig
} from './generateLintConfig.js'
import { validateDeltaRefs } from './lib/lintConfigValidate.js'

const LIVE_ROOT = resolve(import.meta.dirname, '..')
const LIVE_LINTS_JSON = readFileSync(join(LIVE_ROOT, 'conf/lints.json'), 'utf8')

let tempDir
const write = (rel, text) => {
  const full = join(tempDir, rel)
  mkdirSync(dirname(full), { recursive: true })
  writeFileSync(full, text, 'utf8')
}

const makeMiniRepo = () => {
  const spec = {
    version: 1,
    clippy: {
      base: {
        disallowed_type_groups: {
          sync_and_locks: ['std::sync::Arc', 'std::sync::Mutex'],
          parking_lot: ['parking_lot::Mutex'],
          atomics: ['std::sync::atomic::AtomicUsize'],
          std_hashes: [
            { path: 'std::collections::HashMap', reason: 'use ihash' },
            { path: 'std::hash::RandomState', reason: 'use ihash' }
          ]
        },
        disallowed_methods: [
          { path: 'std::thread::Builder::spawn', reason: 'use hio_exec' },
          { path: 'std::time::Instant::now', reason: 'use hio_ctrl' }
        ],
        disallowed_macros: [{ path: 'std::dbg', reason: 'remove' }],
        thresholds: {
          'too-many-arguments-threshold': 6,
          'large-error-threshold': 96
        }
      },
      package_deltas: {
        'alg/hash/ihash': {
          comment: ['Only exempt RandomState.'],
          exempt_types: ['std::hash::RandomState']
        },
        'hio/core/ctrl': {
          comment: ['Clock facade whitelist.'],
          exempt_methods: ['std::time::Instant::now']
        }
      },
      pending_deltas: {
        hio_parking_lot_workspaces: {
          workspaces: ['hio/core'],
          status: 'pending_w4h_w4j',
          reason: 'pending w4h/w4j'
        }
      }
    },
    workspace_lints: {
      base: {
        rust: {
          unsafe_op_in_unsafe_fn: 'deny',
          unused_unsafe: 'deny'
        },
        clippy: {
          disallowed_types: 'deny',
          disallowed_methods: 'deny',
          allow_attributes: 'deny',
          dbg_macro: 'deny',
          mem_forget: 'deny',
          absolute_paths: 'deny'
        }
      },
      workspace_deltas: {
        'hio/core': {
          omit_clippy: ['mem_forget'],
          reason: 'pending'
        }
      },
      standalone_workspaces: {
        'plugin/pgext': {
          section_prefix: 'lints',
          omit_rust: ['unsafe_op_in_unsafe_fn'],
          omit_clippy: ['absolute_paths'],
          reason: 'pgrx standalone'
        }
      },
      deferred_lints: {
        let_underscore_must_use: { reason: 'deferred' }
      }
    }
  }
  write('conf/lints.json', JSON.stringify(spec, null, 2) + '\n')
  write(
    'conf/modules.js',
    `export default ['alg/hash', 'hio/core', 'plugin']\n`
  )
  write(
    'Cargo.toml',
    `[workspace]\nmembers = []\n\n[workspace.lints.rust]\nunused_unsafe = "deny"\n\n[workspace.lints.clippy]\ndisallowed_types = "deny"\n`
  )
  write(
    'alg/hash/Cargo.toml',
    `[workspace]\nmembers = ["ihash"]\n\n[workspace.lints.rust]\nunused_unsafe = "deny"\n\n[workspace.lints.clippy]\ndisallowed_types = "deny"\n\n[profile.release]\nopt-level = 3\n`
  )
  write(
    'alg/hash/ihash/Cargo.toml',
    `[package]\nname = "ihash"\n[lints]\nworkspace = true\n`
  )
  write(
    'hio/core/Cargo.toml',
    `[workspace]\nmembers = ["ctrl"]\n\n[workspace.lints.rust]\nunused_unsafe = "deny"\n\n[workspace.lints.clippy]\ndisallowed_types = "deny"\n`
  )
  write(
    'hio/core/ctrl/Cargo.toml',
    `[package]\nname = "hio_ctrl"\n[lints]\nworkspace = true\n`
  )
  write(
    'plugin/Cargo.toml',
    `[workspace]\nexclude = ["pgext"]\n\n[workspace.lints.rust]\nunused_unsafe = "deny"\n\n[workspace.lints.clippy]\ndisallowed_types = "deny"\n`
  )
  write(
    'plugin/pgext/Cargo.toml',
    `[package]\nname = "anydb_pgext"\n\n[workspace]\nmembers = []\n\n[lints.rust]\nunused_unsafe = "deny"\n\n[lints.clippy]\nundocumented_unsafe_blocks = "deny"\n`
  )
  write('alg/hash/extra/clippy.toml', 'disallowed-types = []\n')
}

beforeEach(() => {
  tempDir = mkdtempSync(join(tmpdir(), 'anydb-lint-gen-test-'))
})

afterEach(() => {
  rmSync(tempDir, { recursive: true, force: true })
})

test('live repository passes checkLintConfig after single-source generation', async () => {
  const res = await checkLintConfig(LIVE_ROOT)
  expect(res.ok).toBe(true)
  expect(res.violations).toEqual([])
  expect(res.workspaces_checked).toBe(36)
  expect(res.package_overrides_checked).toBe(14)
  expect(res.standalone_checked).toBe(1)
  expect(res.unregistered_clippy_toml).toEqual([])

  const rootClippy = readFileSync(join(LIVE_ROOT, 'clippy.toml'), 'utf8')
  expect(rootClippy).toContain('std::thread::Builder::spawn')
  expect(rootClippy).toContain('std::thread::Builder::spawn_unchecked')
  expect(rootClippy).toContain('std::thread::Builder::spawn_scoped')
  expect(rootClippy).toContain('std::time::Instant::now')
  expect(rootClippy).toContain('hio_ctrl::now_instant')

  const ihashClippy = Bun.TOML.parse(
    readFileSync(join(LIVE_ROOT, 'alg/hash/ihash/clippy.toml'), 'utf8')
  )
  const ihashTypePaths = ihashClippy['disallowed-types'].map((x) =>
    typeof x === 'string' ? x : x.path
  )
  expect(ihashTypePaths).toContain('std::sync::Arc')
  expect(ihashTypePaths).toContain('parking_lot::Mutex')
  expect(ihashTypePaths).toContain('std::collections::HashMap')
  expect(ihashTypePaths).not.toContain('std::hash::RandomState')
  expect(ihashTypePaths).not.toContain('std::hash::DefaultHasher')
  expect(ihashClippy['too-many-arguments-threshold']).toBe(6)
})

test('writeLintConfig generates workspaces, cleans unregistered overrides, and preserves Cargo.toml sections', async () => {
  makeMiniRepo()
  const before = await checkLintConfig(tempDir)
  expect(before.ok).toBe(false)
  expect(before.unregistered_clippy_toml).toEqual([
    'alg/hash/extra/clippy.toml'
  ])

  const wRes = await writeLintConfig(tempDir)
  expect(wRes.ok).toBe(true)
  expect(wRes.removed).toEqual(['alg/hash/extra/clippy.toml'])
  expect(existsSync(join(tempDir, 'alg/hash/extra/clippy.toml'))).toBe(false)

  const after = await checkLintConfig(tempDir)
  expect(after.ok).toBe(true)
  expect(after.violations).toEqual([])

  const algHashCargo = readFileSync(
    join(tempDir, 'alg/hash/Cargo.toml'),
    'utf8'
  )
  expect(algHashCargo).toContain('[profile.release]')
  expect(algHashCargo).toContain('allow_attributes = "deny"')
  expect(algHashCargo).toContain('mem_forget = "deny"')

  const hioCoreCargo = readFileSync(
    join(tempDir, 'hio/core/Cargo.toml'),
    'utf8'
  )
  expect(hioCoreCargo).not.toContain('mem_forget')

  const pgextCargo = readFileSync(
    join(tempDir, 'plugin/pgext/Cargo.toml'),
    'utf8'
  )
  expect(pgextCargo).not.toContain('unsafe_op_in_unsafe_fn')
  expect(pgextCargo).not.toContain('absolute_paths')
  expect(pgextCargo).toContain('mem_forget = "deny"')
})

test('checkLintConfig detects drift in clippy.toml, workspace.lints, and dead delta refs', async () => {
  makeMiniRepo()
  await writeLintConfig(tempDir)

  write(
    'alg/hash/clippy.toml',
    'disallowed-types = ["std::collections::HashMap"]\n'
  )
  write(
    'plugin/Cargo.toml',
    '[workspace]\nexclude = ["pgext"]\n[workspace.lints.rust]\nunused_unsafe = "deny"\n[workspace.lints.clippy]\ndisallowed_types = "deny"\n'
  )
  const spec = JSON.parse(
    readFileSync(join(tempDir, 'conf/lints.json'), 'utf8')
  )
  spec.clippy.package_deltas['missing/crate'] = { exempt_types: [] }
  write('conf/lints.json', JSON.stringify(spec))

  const res = await checkLintConfig(tempDir)
  expect(res.ok).toBe(false)
  const kinds = new Set(res.violations.map((v) => v.kind))
  expect(kinds.has('clippy_toml_drift')).toBe(true)
  expect(kinds.has('workspace_lints_drift')).toBe(true)
  expect(kinds.has('dead_delta_link')).toBe(true)
})

test('renderClippyToml and replaceLintsInCargoToml produce valid TOML and preserve trailing sections', () => {
  const spec = JSON.parse(LIVE_LINTS_JSON)
  const baseToml = renderClippyToml(spec, null)
  const parsed = Bun.TOML.parse(baseToml)
  expect(parsed['too-many-arguments-threshold']).toBe(6)
  expect(parsed['disallowed-methods'].length).toBe(9)

  const section = renderLintsSection(spec, '.', false)
  const updated = replaceLintsInCargoToml(
    '[workspace]\n\n[workspace.lints.rust]\na = "deny"\n\n[workspace.lints.clippy]\nb = "deny"\n\n[profile.release]\nlto = "fat"\n',
    section,
    'workspace.lints'
  )
  const parsedCargo = Bun.TOML.parse(updated)
  expect(parsedCargo.profile.release.lto).toBe('fat')
  expect(parsedCargo.workspace.lints.clippy.dbg_macro).toBe('deny')
})

test('pending_clippy_toml_deltas merges workspace pending exceptions into child packages and validates metadata', async () => {
  makeMiniRepo()
  const spec = JSON.parse(
    readFileSync(join(tempDir, 'conf/lints.json'), 'utf8')
  )
  spec.clippy.pending_clippy_toml_deltas = {
    'alg/hash': {
      exempt_methods: ['std::time::Instant::now'],
      threshold_overrides: { 'too-many-arguments-threshold': 7 },
      reason: 'workspace baseline pending cleanup',
      todo: 'CG1_11'
    },
    'alg/hash/ihash': {
      exempt_types: ['std::sync::atomic::AtomicUsize'],
      reason: 'package atomic pending cleanup',
      todo: 'GV8_17'
    }
  }
  write('conf/lints.json', JSON.stringify(spec, null, 2) + '\n')

  await writeLintConfig(tempDir)
  const checkOk = await checkLintConfig(tempDir)
  expect(checkOk.ok).toBe(true)
  expect(checkOk.pending_clippy_toml_deltas).toEqual([
    'alg/hash',
    'alg/hash/ihash'
  ])

  const ihashToml = Bun.TOML.parse(
    readFileSync(join(tempDir, 'alg/hash/ihash/clippy.toml'), 'utf8')
  )
  const methodPaths = ihashToml['disallowed-methods'].map((x) => x.path)
  const typePaths = ihashToml['disallowed-types'].map((x) =>
    typeof x === 'string' ? x : x.path
  )
  // Inherited workspace Instant::now exemption + permanent RandomState + package AtomicUsize.
  expect(methodPaths).not.toContain('std::time::Instant::now')
  expect(methodPaths).toContain('std::thread::Builder::spawn')
  expect(typePaths).not.toContain('std::hash::RandomState')
  expect(typePaths).not.toContain('std::sync::atomic::AtomicUsize')
  expect(typePaths).toContain('std::sync::Arc')
  expect(ihashToml['too-many-arguments-threshold']).toBe(7)

  spec.clippy.pending_clippy_toml_deltas['alg/hash'].todo = ''
  spec.clippy.pending_clippy_toml_deltas['alg/hash'].threshold_overrides = {
    'unknown-threshold': 99
  }
  write('conf/lints.json', JSON.stringify(spec, null, 2) + '\n')
  const bad = await checkLintConfig(tempDir)
  expect(bad.ok).toBe(false)
  const kinds = new Set(bad.violations.map((v) => v.kind))
  expect(kinds.has('invalid_pending_delta')).toBe(true)
  expect(kinds.has('invalid_threshold_override')).toBe(true)
})

test('validateDeltaRefs rejects unknown exempt symbols/groups, unknown fields, invalid omit lints, and misattributed CG1_12', async () => {
  makeMiniRepo()
  await writeLintConfig(tempDir)
  const spec = JSON.parse(
    readFileSync(join(tempDir, 'conf/lints.json'), 'utf8')
  )
  spec.clippy.package_deltas['alg/hash/ihash'] = {
    comment: ['Invalid exemptions'],
    exempt_type_groups: ['nonexistent_group'],
    exempt_types: ['std::sync::NonExistent'],
    exempt_methods: ['std::thread::NonExistent'],
    exempt_macros: ['std::nonexistent_macro'],
    unknown_field: true
  }
  spec.clippy.pending_clippy_toml_deltas = {
    'alg/hash': {
      exempt_methods: ['std::time::Instant::now'],
      reason: 'misattributed card',
      todo: 'CG1_12'
    }
  }
  spec.workspace_lints.workspace_deltas['hio/core'] = {
    omit_rust: ['missing_rust_lint'],
    omit_clippy: ['missing_clippy_lint'],
    extra_key: 1
  }
  write('conf/lints.json', JSON.stringify(spec, null, 2) + '\n')

  const res = await checkLintConfig(tempDir)
  expect(res.ok).toBe(false)
  const kinds = new Set(res.violations.map((v) => v.kind))
  expect(kinds.has('invalid_exempt_type_group')).toBe(true)
  expect(kinds.has('invalid_exempt_type')).toBe(true)
  expect(kinds.has('invalid_exempt_method')).toBe(true)
  expect(kinds.has('invalid_exempt_macro')).toBe(true)
  expect(kinds.has('unknown_delta_field')).toBe(true)
  expect(kinds.has('invalid_pending_delta')).toBe(true)
  expect(kinds.has('invalid_omit_rust')).toBe(true)
  expect(kinds.has('invalid_omit_clippy')).toBe(true)

  // writeLintConfig must fail before writing or unlinking any clippy.toml on disk.
  expect(existsSync(join(tempDir, 'alg/hash/clippy.toml'))).toBe(true)
  await expect(writeLintConfig(tempDir)).rejects.toThrow()
  expect(existsSync(join(tempDir, 'alg/hash/clippy.toml'))).toBe(true)
})

test('checkLintConfig supports opt.listClippyFiles snapshot enumeration', async () => {
  makeMiniRepo()
  await writeLintConfig(tempDir)
  const res = await checkLintConfig(tempDir, {
    listClippyFiles: () => [
      'clippy.toml',
      'alg/hash/clippy.toml',
      'alg/hash/ihash/clippy.toml',
      'hio/core/clippy.toml',
      'hio/core/ctrl/clippy.toml',
      'plugin/clippy.toml',
      'alg/hash/ghost_override/clippy.toml'
    ]
  })
  expect(res.ok).toBe(false)
  expect(res.unregistered_clippy_toml).toEqual([
    'alg/hash/ghost_override/clippy.toml'
  ])
})

test('GV9_19: buildExpectedClippyMap throws explicitly without swallowing errors and writeLintConfig never unlinks on invalid delta', async () => {
  makeMiniRepo()
  await writeLintConfig(tempDir)
  const spec = JSON.parse(
    readFileSync(join(tempDir, 'conf/lints.json'), 'utf8')
  )
  const badGroupSpec = structuredClone(spec)
  badGroupSpec.clippy.package_deltas['alg/hash/ihash'] = {
    exempt_type_groups: ['no_such_group']
  }
  expect(() =>
    buildExpectedClippyMap(badGroupSpec, ['.', 'alg/hash', 'hio/core', 'plugin'])
  ).toThrow(/未知 disallowed_type_groups 组名/)

  const badThreshSpec = structuredClone(spec)
  badThreshSpec.clippy.package_deltas['alg/hash/ihash'] = {
    threshold_overrides: { 'no-such-threshold': 10 }
  }
  expect(() =>
    buildExpectedClippyMap(badThreshSpec, ['.', 'alg/hash', 'hio/core', 'plugin'])
  ).toThrow(/未知 threshold_overrides 键名/)

  // Invalid shape (string instead of array) must report invalid_delta_shape and preserve clippy.toml on disk.
  spec.clippy.package_deltas['alg/hash/ihash'] = {
    exempt_type_groups: 'atomics'
  }
  write('conf/lints.json', JSON.stringify(spec, null, 2) + '\n')
  const checkRes = await checkLintConfig(tempDir)
  expect(checkRes.ok).toBe(false)
  expect(checkRes.violations.some((v) => v.kind === 'invalid_delta_shape')).toBe(
    true
  )
  await expect(writeLintConfig(tempDir)).rejects.toThrow()
  expect(existsSync(join(tempDir, 'alg/hash/ihash/clippy.toml'))).toBe(true)
})

test('GV9_19: validateDeltaRefs enforces todo card validity, forbids GV9_19 and misattributed CG1_12, and validates test_exempt_*', async () => {
  makeMiniRepo()
  const spec = JSON.parse(
    readFileSync(join(tempDir, 'conf/lints.json'), 'utf8')
  )
  spec.clippy.package_deltas['alg/hash/ihash'] = {
    test_exempt_types: ['std::sync::Arc']
  }
  spec.clippy.pending_clippy_toml_deltas = {
    'alg/hash/ihash': {
      exempt_types: ['std::hash::RandomState'],
      test_exempt_types: ['std::hash::RandomState', 'std::sync::NoSuchType'],
      test_exempt_methods: ['std::thread::NoSuchSpawn'],
      test_exempt_macros: ['std::no_such_macro'],
      reason: 'self-referencing GV9_19 must be rejected',
      todo: 'GV9_19'
    },
    'hio/core/ctrl': {
      exempt_methods: ['std::time::Instant::now'],
      reason: 'closed card must be rejected when closedTodoIds provided',
      todo: 'FD2_01'
    }
  }
  const errs = validateDeltaRefs(
    tempDir,
    spec,
    ['.', 'alg/hash', 'hio/core', 'plugin'],
    null,
    { closedTodoIds: ['FD2_01'] }
  )
  const kinds = new Set(errs.map((e) => e.kind))
  expect(kinds.has('unknown_delta_field')).toBe(true)
  expect(kinds.has('invalid_exempt_type')).toBe(true)
  expect(kinds.has('invalid_exempt_method')).toBe(true)
  expect(kinds.has('invalid_exempt_macro')).toBe(true)
  expect(kinds.has('invalid_pending_delta')).toBe(true)
  expect(
    errs.some((e) => e.detail.includes('GV9_19') && e.kind === 'invalid_pending_delta')
  ).toBe(true)
  expect(
    errs.some((e) => e.detail.includes('FD2_01') && e.kind === 'invalid_pending_delta')
  ).toBe(true)

  // CG1_12 is allowed only inside Valkey RPC scope (spi/worker, app/srv, db/valkey).
  const okSpec = JSON.parse(readFileSync(join(tempDir, 'conf/lints.json'), 'utf8'))
  write('db/valkey/engine/Cargo.toml', '[package]\nname = "vk_engine"\n')
  okSpec.clippy.pending_clippy_toml_deltas = {
    'db/valkey/engine': {
      test_exempt_methods: ['std::thread::Builder::spawn'],
      reason: 'valkey rpc scope allows CG1_12',
      todo: 'CG1_12'
    }
  }
  const okErrs = validateDeltaRefs(tempDir, okSpec, [
    '.',
    'alg/hash',
    'hio/core',
    'plugin'
  ])
  expect(okErrs).toEqual([])
})

test('GV9_19: test_exempt_* preserves clippy.toml for tests while checkLintConfig blocks src/ leaks', async () => {
  makeMiniRepo()
  const spec = JSON.parse(
    readFileSync(join(tempDir, 'conf/lints.json'), 'utf8')
  )
  spec.clippy.pending_clippy_toml_deltas = {
    'alg/hash/ihash': {
      test_exempt_types: ['std::sync::Arc', 'std::sync::Mutex'],
      test_exempt_methods: ['std::thread::Builder::spawn'],
      reason: 'test-only exemptions',
      todo: 'GV8_17'
    }
  }
  write('conf/lints.json', JSON.stringify(spec, null, 2) + '\n')
  write(
    'alg/hash/ihash/src/lib.rs',
    `pub enum Method { Arc }\npub fn ok_fn() -> Method { let _m = hio_sync::Mutex::new(()); Method::Arc }\n`
  )
  write(
    'alg/hash/ihash/tests/basic.rs',
    `use std::sync::{Arc, Mutex};\npub fn t() { let _ = Arc::new(Mutex::new(1)); }\n`
  )
  await writeLintConfig(tempDir)

  // clippy.toml still exempts Arc/Mutex/Builder::spawn so cargo clippy --tests passes.
  const ihashToml = Bun.TOML.parse(
    readFileSync(join(tempDir, 'alg/hash/ihash/clippy.toml'), 'utf8')
  )
  const typePaths = ihashToml['disallowed-types'].map((x) =>
    typeof x === 'string' ? x : x.path
  )
  expect(typePaths).not.toContain('std::sync::Arc')
  expect(typePaths).not.toContain('std::sync::Mutex')

  const cleanCheck = await checkLintConfig(tempDir)
  expect(cleanCheck.ok).toBe(true)

  // Introducing Arc in production src/ must fail checkLintConfig.
  write(
    'alg/hash/ihash/src/lib.rs',
    `use std::sync::Arc;\npub fn leak() -> Arc<u8> { Arc::new(1) }\n`
  )
  const leakCheck = await checkLintConfig(tempDir)
  expect(leakCheck.ok).toBe(false)
  expect(
    leakCheck.violations.some(
      (v) => v.kind === 'prod_test_only_exemption_leak' && v.file === 'alg/hash/ihash/src/lib.rs'
    )
  ).toBe(true)
})

test('GV9_19: live conf/lints.json has no GV9_19 todos and splits test-only exemptions cleanly', () => {
  const liveSpec = JSON.parse(LIVE_LINTS_JSON)
  const pending = liveSpec.clippy.pending_clippy_toml_deltas
  for (const [dir, delta] of Object.entries(pending)) {
    expect(delta.todo).not.toBe('GV9_19')
    if (delta.todo === 'CG1_12') {
      expect(/^(?:spi\/worker|app\/srv|db\/valkey)(?:\/|$)/.test(dir)).toBe(true)
    }
  }
  expect(pending['kv/lsm'].test_exempt_types).toContain('std::sync::Arc')
  expect(pending['kv/lsm'].exempt_types).toBeUndefined()
  expect(pending['obj/server'].test_exempt_types).toContain('std::sync::Arc')
  expect(pending['obj/server'].exempt_types).toBeUndefined()
})
