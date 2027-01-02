import { expect, test } from 'bun:test'
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { runFastGate } from './fastGate.js'
import { brokenLinkClean } from './lib/codegraphSync.js'
import {
  isPrimitivesRegistryOrScopeCargoChange,
  readRepoFileText
} from './lib/fastGateScan.js'
import {
  checkRatchetIncremental,
  evaluateRatchet,
  loadRatchetJson,
  scanRatchetState
} from './lib/ratchet.js'
import * as rustScanMod from './lib/rustScan.js'

const ANYDB_ROOT = resolve(import.meta.dirname, '..')

const gitSync = (dir, ...args) => {
  const res = Bun.spawnSync(['git', '-C', dir, ...args], {
    env: {
      ...process.env,
      GIT_CONFIG_NOSYSTEM: '1',
      GIT_TERMINAL_PROMPT: '0'
    }
  })
  if (res.exitCode !== 0) {
    throw new Error(`git ${args.join(' ')} failed: ${res.stderr.toString()}`)
  }
  return res.stdout.toString().trim()
}

const writeText = (filePath, content) => {
  mkdirSync(join(filePath, '..'), { recursive: true })
  writeFileSync(filePath, content)
}

const withGitWorkspace = async (fn) => {
  const base = realpathSync(
    mkdtempSync(join(tmpdir(), 'anydb-fastgate-local-'))
  )
  const anydb = join(base, 'anydb')
  mkdirSync(anydb, { recursive: true })
  try {
    gitSync(anydb, 'init', '-q', '-b', 'main')
    gitSync(anydb, 'config', 'user.name', 'AnyDB Gate Test')
    gitSync(anydb, 'config', 'user.email', 'gate@anydb.org')
    gitSync(anydb, 'config', 'commit.gpgsign', 'false')
    writeText(
      join(anydb, 'Cargo.toml'),
      `[workspace]\nmembers = ["alg/hash/a", "app/srv"]\n[workspace.lints.rust]\nunsafe_op_in_unsafe_fn = "deny"\n`
    )
    writeText(
      join(anydb, 'conf/modules.js'),
      `export default ["alg/hash", "app"];\n`
    )
    copyFileSync(
      join(ANYDB_ROOT, 'conf/layers.json'),
      join(anydb, 'conf/layers.json')
    )
    writeText(
      join(anydb, 'alg/hash/Cargo.toml'),
      `[workspace]\n[workspace.lints.rust]\nunsafe_op_in_unsafe_fn = "deny"\n`
    )
    writeText(
      join(anydb, 'alg/hash/a/Cargo.toml'),
      `[package]\nname = "alg_hash_a"\nversion = "0.1.0"\n[lints]\nworkspace = true\n`
    )
    writeText(
      join(anydb, 'alg/hash/a/src/lib.rs'),
      `pub fn hash_u64(x: u64) -> u64 { x.wrapping_mul(31) }\n`
    )
    writeText(
      join(anydb, 'app/Cargo.toml'),
      `[workspace]\n[workspace.lints.rust]\nunsafe_op_in_unsafe_fn = "deny"\n`
    )
    writeText(
      join(anydb, 'app/srv/Cargo.toml'),
      `[package]\nname = "app_srv"\nversion = "0.1.0"\n[lints]\nworkspace = true\n\n[dependencies]\nalg_hash_a = { path = "../../alg/hash/a" }\n`
    )
    writeText(
      join(anydb, 'app/srv/src/lib.rs'),
      `pub fn serve(v: u64) -> u64 { alg_hash_a::hash_u64(v) }\n`
    )
    const state = scanRatchetState(anydb)
    writeText(
      join(anydb, 'conf/ratchet.json'),
      JSON.stringify(
        {
          version: 1,
          thresholds: state.thresholds,
          totals: state.totals,
          workspaces: state.workspaces,
          doc_hidden_whitelist: {},
          near_limit_files: {}
        },
        null,
        2
      ) + '\n'
    )
    gitSync(anydb, 'add', '-A')
    gitSync(anydb, 'commit', '-q', '-m', 'init workspace')

    await fn({ anydb, ratchetPath: join(anydb, 'conf/ratchet.json') })
  } finally {
    rmSync(base, { recursive: true, force: true })
  }
}

test('fastGate --staged passes clean Rust edits and ignores comments and strings', async () => {
  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    writeText(
      join(anydb, 'app/srv/src/lib.rs'),
      `// #[allow(dead_code)] #[cfg(test)] pub mod __test_comment {}
pub fn serve(v: u64) -> u64 {
  let _msg = r##"#[allow(unused)] let _ = x; panic!("safe literal")"##;
  let _ = v; // reason: explicitly ignored metric tick
  alg_hash_a::hash_u64(v)
}
`
    )
    gitSync(anydb, 'add', 'app/srv/src/lib.rs')
    const res = await runFastGate({ anydb, ratchet: ratchetPath, staged: true })
    expect(res.ok).toBe(true)
    expect(res.violations).toEqual([])
    expect(res.elapsedMs).toBeLessThan(2000)
  })
})

test('fastGate --staged blocks redlines, swallow increase, and bad tests with file:line', async () => {
  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    const line801 =
      Array.from({ length: 801 }, (_, i) => `pub fn f_${i}() {}`).join('\n') +
      '\n'
    writeText(join(anydb, 'app/srv/src/huge.rs'), line801)
    writeText(
      join(anydb, 'app/srv/src/bad.rs'),
      `#[allow(dead_code)]
#[expect(unused_variables, reason = "test")]
#[cfg(test)]
mod inline_tests {}
pub mod __test_leak {}
#[doc(hidden)]
#[icode(default)]
pub fn bad_fn(r: Result<i32, i32>) -> i32 {
  let _ = r;
  let _map: std::collections::HashMap<u8, u8> = Default::default();
  println!("nope");
  r.unwrap()
}
`
    )
    writeText(
      join(anydb, 'app/srv/src/lib.rs'),
      `pub mod huge;\npub mod bad;\npub fn serve(v: u64) -> u64 { v }\n`
    )
    writeText(
      join(anydb, 'app/clippy.toml'),
      `disallowed-types = ["std::collections::HashMap"]\n`
    )
    writeText(
      join(anydb, 'app/srv/tests/slop_test.rs'),
      `const MODES: [u8; 2] = [1, 2];

#[test]
fn empty_case() {
  let _x = 1 + 1;
}

#[test]
fn const_len_case() {
  assert_eq!(MODES.len(), 2);
}

#[test]
fn tautology_case() {
  assert!(true);
}
`
    )
    gitSync(anydb, 'add', '-A')

    const res = await runFastGate({ anydb, ratchet: ratchetPath, staged: true })
    expect(res.ok).toBe(false)
    const kinds = new Set(res.violations.map((v) => v.kind))
    expect(kinds.has('over_800_lines')).toBe(true)
    expect(kinds.has('allow_attr')).toBe(true)
    expect(kinds.has('expect_attr')).toBe(true)
    expect(kinds.has('cfg_test_in_src')).toBe(true)
    expect(kinds.has('ungated_test_seam')).toBe(true)
    expect(kinds.has('unregistered_doc_hidden')).toBe(true)
    expect(kinds.has('icode_default_attr')).toBe(true)
    expect(kinds.has('unannotated_let_underscore')).toBe(true)
    expect(kinds.has('std_hashmap')).toBe(true)
    expect(kinds.has('prod_panic_unwrap')).toBe(true)
    expect(kinds.has('clippy_drift')).toBe(true)
    expect(kinds.has('workspace_metric_increase')).toBe(true)
    expect(kinds.has('empty_no_assert_test')).toBe(true)
    expect(kinds.has('change_detector_test')).toBe(true)
    expect(kinds.has('const_tautology_test')).toBe(true)
  })
})

test('fastGate --diff detects R01 reverse layer and orphan .rs files', async () => {
  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    gitSync(anydb, 'checkout', '-q', '-b', 'feat-bad')
    writeText(
      join(anydb, 'alg/hash/a/Cargo.toml'),
      `[package]\nname = "alg_hash_a"\nversion = "0.1.0"\n[lints]\nworkspace = true\n\n[dependencies]\napp_srv = { path = "../../../app/srv" }\n`
    )
    writeText(
      join(anydb, 'app/srv/src/orphan_mod.rs'),
      `pub fn orphan() -> u8 { 1 }\n`
    )
    gitSync(anydb, 'add', '-A')
    gitSync(anydb, 'commit', '-q', '-m', 'bad topology')

    const res = await runFastGate({ anydb, ratchet: ratchetPath, diff: 'main' })
    expect(res.ok).toBe(false)
    const kinds = new Set(res.violations.map((v) => v.kind))
    expect(kinds.has('r01_reverse_layer')).toBe(true)
    expect(kinds.has('orphan_rs_file')).toBe(true)
  })
})

test('conf/ratchet.json includes all test-quality metrics and incremental ratchet detects regressions', async () => {
  const ratchet = loadRatchetJson(join(ANYDB_ROOT, 'conf/ratchet.json'))
  expect(ratchet).toBeTruthy()
  expect(typeof ratchet.totals.no_assert).toBe('number')
  expect(typeof ratchet.totals.change_detectors).toBe('number')
  expect(typeof ratchet.totals.ungated_prod_test_seam).toBe('number')
  expect(typeof ratchet.totals.dup_test_clusters).toBe('number')
  expect(
    ratchet.doc_hidden_whitelist['alg/base/src/common_prefix.rs']
  ).toBeUndefined()

  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    const base = loadRatchetJson(ratchetPath)
    writeText(
      join(anydb, 'app/srv/src/lib.rs'),
      `pub fn serve(v: u64) -> u64 { v }\npub mod __test_unprotected {}\n`
    )
    const inc = checkRatchetIncremental(anydb, base, ['app/srv/src/lib.rs'])
    expect(inc.ok).toBe(false)
    expect(
      inc.violations.some((v) => v.metric === 'ungated_prod_test_seam')
    ).toBe(true)

    const state = scanRatchetState(anydb)
    const evalRes = evaluateRatchet(base, state)
    expect(evalRes.ok).toBe(false)
  })
})

test('codegraphSync.brokenLinkClean removes dangling symlink and leaves missing path untouched', () => {
  const dir = mkdtempSync(join(tmpdir(), 'anydb-cg-clean-'))
  try {
    const cg = join(dir, '.codegraph')
    expect(brokenLinkClean(cg)).toBe(false)
    symlinkSync(join(dir, 'missing-target'), cg)
    expect(brokenLinkClean(cg)).toBe(true)
    expect(existsSync(cg)).toBe(false)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('AGENTS.md points to existing ./sh/skill paths and contains AnyDB override clauses without bold markdown', () => {
  const agents = readFileSync(join(ANYDB_ROOT, 'AGENTS.md'), 'utf8')
  expect(agents).toContain('./sh/skill/rust.md')
  expect(agents).toContain('./sh/skill/doc.md')
  expect(agents).not.toContain('./skill/rust.md')
  expect(agents).not.toContain('./skill/doc.md')
  expect(agents).not.toContain('**')
  expect(agents).toContain('crc32c_simd')
  expect(agents).toContain('ihash')
  expect(agents).toContain('try_from')
  expect(agents).toContain('hio')
})

test('live anydb fastGate --diff HEAD passes under 2s', async () => {
  const res = await runFastGate({ anydb: ANYDB_ROOT, diff: 'HEAD' })
  expect(res.ok).toBe(true)
  expect(res.violations).toEqual([])
  expect(res.elapsedMs).toBeLessThan(2000)
})

test('Gate-2 regressions: multi-line cfg test-support seam, not(test), #[path] forwarder, and cross-file helper tests', async () => {
  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    writeText(
      join(anydb, 'app/srv/src/gated.rs'),
      `#[cfg(all(
  feature = "test-support",
  feature = "std"
))]
pub mod __test_gated_multiline {
  pub fn reset() {}
}

#[cfg(not(test))]
pub fn prod_only() -> u8 { 1 }

#[cfg(all(feature = "net", not(test)))]
pub fn prod_net() -> u8 { 2 }

#[cfg(all(test, feature = "net"))]
#[path = "../../tests/unit/forward.rs"]
mod forwarded_tests;
`
    )
    writeText(
      join(anydb, 'app/srv/src/lib.rs'),
      `pub mod gated;\npub fn serve(v: u64) -> u64 { v }\n`
    )
    writeText(
      join(anydb, 'app/srv/tests/helpers.rs'),
      `pub fn verify_flow() { assert_eq!(1 + 1, 2); }\npub fn inner_run() { let x = Some(1); assert_eq!(x.unwrap(), 1); }\npub fn run_with(f: fn()) { f(); }\n`
    )
    writeText(
      join(anydb, 'app/srv/tests/unit/forward.rs'),
      `#[test]\nfn forwarded_ok() { assert_eq!(2, 2); }\n`
    )
    writeText(
      join(anydb, 'app/srv/tests/contract_test.rs'),
      `mod helpers;

#[test]
fn passes_via_callback_and_unwrap() {
  helpers::run_with(helpers::inner_run);
}

#[test]
#[ignore = "spawned helper"]
fn ignored_helper() {
  let _ = 1;
}

#[test]
fn turbofish_assert_helper() {
  fn assert_bounds<T>() {}
  assert_bounds::<u8>();
}
`
    )
    gitSync(anydb, 'add', '-A')
    const stagedRes = await runFastGate({
      anydb,
      ratchet: ratchetPath,
      staged: true
    })
    expect(
      stagedRes.violations.filter((v) => v.kind === 'ungated_test_seam')
    ).toEqual([])
    expect(
      stagedRes.violations.filter((v) => v.kind === 'empty_no_assert_test')
    ).toEqual([])
    expect(
      stagedRes.violations
        .filter((v) => v.kind === 'cfg_test_in_src')
        .map((v) => v.line)
    ).toEqual([15])

    gitSync(anydb, 'commit', '-q', '-m', 'add untracked forwarder and multi-line seam')
    const allRes = await runFastGate({
      anydb,
      ratchet: ratchetPath,
      all: true
    })
    expect(allRes.ok).toBe(false)
    expect(
      allRes.violations.some(
        (v) => v.kind === 'cfg_test_in_src' && v.file === 'app/srv/src/gated.rs'
      )
    ).toBe(true)
  })

  // Legacy #[path] forwarder path is now uniformly hard-blocked in --all as well.
  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    writeText(
      join(anydb, 'conf/modules.js'),
      `export default ["alg/hash", "app", "hio/bench"];\n`
    )
    writeText(
      join(anydb, 'hio/bench/Cargo.toml'),
      `[workspace]\nmembers = ["suite"]\n[workspace.lints.rust]\nunsafe_op_in_unsafe_fn = "deny"\n`
    )
    writeText(
      join(anydb, 'hio/bench/suite/Cargo.toml'),
      `[package]\nname = "hio_bench_suite"\nversion = "0.1.0"\n[lints]\nworkspace = true\n`
    )
    writeText(join(anydb, 'hio/bench/suite/src/lib.rs'), `pub mod case;\n`)
    writeText(
      join(anydb, 'hio/bench/suite/src/case/mod.rs'),
      `pub mod net;\n`
    )
    writeText(
      join(anydb, 'hio/bench/suite/src/case/net/mod.rs'),
      `pub mod std_net;\n`
    )
    writeText(
      join(anydb, 'hio/bench/suite/src/case/net/std_net.rs'),
      `pub fn ok() {}\n#[cfg(all(test, unix))]\n#[path = "../../../tests/unit/std_net.rs"]\nmod test;\n`
    )
    gitSync(anydb, 'add', '-A')
    gitSync(anydb, 'commit', '-q', '-m', 'reject legacy #[path] forwarder')
    const trackedAllRes = await runFastGate({
      anydb,
      ratchet: ratchetPath,
      all: true
    })
    expect(trackedAllRes.ok).toBe(false)
    expect(
      trackedAllRes.violations.some(
        (v) =>
          v.kind === 'cfg_test_in_src' &&
          v.file === 'hio/bench/suite/src/case/net/std_net.rs'
      )
    ).toBe(true)
  })
})

test('fastGate --staged runs checkLintConfig on staged clippy.toml drift and unregistered overrides', async () => {
  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    const { writeLintConfig, renderClippyToml } =
      await import('./generateLintConfig.js')
    const miniSpec = {
      version: 1,
      clippy: {
        base: {
          disallowed_type_groups: {
            sync_and_locks: ['std::sync::Arc', 'std::sync::Mutex'],
            parking_lot: ['parking_lot::Mutex'],
            atomics: ['std::sync::atomic::AtomicUsize'],
            std_hashes: [
              { path: 'std::collections::HashMap', reason: 'use ihash' }
            ]
          },
          disallowed_methods: [
            { path: 'std::thread::Builder::spawn', reason: 'use hio_exec' }
          ],
          disallowed_macros: [{ path: 'std::dbg', reason: 'remove' }],
          thresholds: { 'too-many-arguments-threshold': 6 }
        },
        package_deltas: {},
        pending_deltas: {},
        pending_clippy_toml_deltas: {}
      },
      workspace_lints: {
        base: {
          rust: { unsafe_op_in_unsafe_fn: 'deny' },
          clippy: { disallowed_types: 'deny' }
        },
        workspace_deltas: {},
        standalone_workspaces: {},
        deferred_lints: {}
      }
    }
    writeText(
      join(anydb, 'conf/lints.json'),
      JSON.stringify(miniSpec, null, 2) + '\n'
    )
    writeText(
      join(anydb, 'Cargo.toml'),
      '[workspace]\nmembers = []\n\n[workspace.lints.rust]\nunsafe_op_in_unsafe_fn = "deny"\n\n[workspace.lints.clippy]\ndisallowed_types = "deny"\n'
    )
    writeText(
      join(anydb, 'alg/hash/Cargo.toml'),
      '[workspace]\nmembers = ["a"]\n\n[workspace.lints.rust]\nunsafe_op_in_unsafe_fn = "deny"\n\n[workspace.lints.clippy]\ndisallowed_types = "deny"\n'
    )
    writeText(
      join(anydb, 'app/Cargo.toml'),
      '[workspace]\nmembers = ["srv"]\n\n[workspace.lints.rust]\nunsafe_op_in_unsafe_fn = "deny"\n\n[workspace.lints.clippy]\ndisallowed_types = "deny"\n'
    )
    await writeLintConfig(anydb)
    gitSync(anydb, 'add', '-A')
    gitSync(anydb, 'commit', '-q', '-m', 'seed lints.json baseline')

    // Stage an unregistered crate override and a tampered app/clippy.toml that drops Arc
    // (which classifyClippyConfig alone treats as crate_exemption_override).
    const tampered = renderClippyToml(miniSpec, {
      exempt_types: ['std::sync::Arc']
    })
    writeText(join(anydb, 'app/clippy.toml'), tampered)
    writeText(join(anydb, 'app/srv/clippy.toml'), tampered)
    gitSync(anydb, 'add', 'app/clippy.toml', 'app/srv/clippy.toml')

    // Restore clean working tree copy while leaving tampered copy staged in index.
    await writeLintConfig(anydb)
    rmSync(join(anydb, 'app/srv/clippy.toml'), { force: true })

    const stagedRes = await runFastGate({
      anydb,
      ratchet: ratchetPath,
      staged: true
    })
    expect(stagedRes.ok).toBe(false)
    const kinds = new Set(stagedRes.violations.map((v) => v.kind))
    expect(kinds.has('clippy_toml_drift')).toBe(true)
    expect(kinds.has('unregistered_clippy_toml')).toBe(true)
  })
})

test('governance scripts in tool/ and tool/lib/ stay <= 790 lines without re-export shims', () => {
  const dirs = [join(ANYDB_ROOT, 'tool'), join(ANYDB_ROOT, 'tool/lib')]
  for (const dir of dirs) {
    for (const ent of readdirSync(dir, { withFileTypes: true })) {
      if (!ent.isFile() || !ent.name.endsWith('.js')) continue
      const full = join(dir, ent.name)
      const txt = readFileSync(full, 'utf8')
      const lines = txt.split('\n').length - (txt.endsWith('\n') ? 1 : 0)
      expect(lines).toBeLessThanOrEqual(790)
    }
  }
  const ratchetTxt = readFileSync(
    join(ANYDB_ROOT, 'tool/lib/ratchet.js'),
    'utf8'
  )
  const ratchetLines =
    ratchetTxt.split('\n').length - (ratchetTxt.endsWith('\n') ? 1 : 0)
  expect(ratchetLines).toBeLessThanOrEqual(720)
  expect(rustScanMod.auditTestFilesCrateZeroDep).toBeUndefined()
  expect(rustScanMod.auditTestFileZeroDep).toBeUndefined()
})

test('GV9_20: staged delete skips disk fallback, --diff lint checks HEAD snapshot, and Cargo.toml M triggers primitives check', async () => {
  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    writeText(
      join(anydb, 'app/srv/src/extra.rs'),
      `pub fn extra(r: Result<i32, i32>) -> i32 { let _ = r; 0 }\n`
    )
    writeText(
      join(anydb, 'app/srv/src/lib.rs'),
      `pub mod extra;\npub fn serve(v: u64) -> u64 { v }\n`
    )
    gitSync(anydb, 'add', '-A')
    gitSync(anydb, 'commit', '-q', '-m', 'add extra.rs')
    const baseState = scanRatchetState(anydb)
    writeText(
      ratchetPath,
      JSON.stringify(
        {
          version: 1,
          thresholds: baseState.thresholds,
          totals: baseState.totals,
          workspaces: baseState.workspaces,
          doc_hidden_whitelist: {},
          near_limit_files: {}
        },
        null,
        2
      ) + '\n'
    )
    gitSync(anydb, 'add', 'conf/ratchet.json')
    gitSync(anydb, 'commit', '-q', '-m', 'refresh ratchet')

    // Stage deletion via git rm --cached (file stays on disk with a new let _ =).
    gitSync(anydb, 'rm', '--cached', 'app/srv/src/extra.rs')
    writeText(
      join(anydb, 'app/srv/src/extra.rs'),
      `pub fn extra(r: Result<i32, i32>) -> i32 { let _ = r; let _ = r; 0 }\n`
    )
    expect(readRepoFileText(anydb, 'app/srv/src/extra.rs', 'staged')).toBeNull()
    const stagedInc = checkRatchetIncremental(
      anydb,
      loadRatchetJson(ratchetPath),
      ['app/srv/src/extra.rs', 'app/srv/src/lib.rs'],
      {
        stagedSet: new Set(['app/srv/src/extra.rs', 'app/srv/src/lib.rs']),
        readFileText: (rel) => readRepoFileText(anydb, rel, 'staged')
      }
    )
    expect(stagedInc.ok).toBe(true)

    expect(
      isPrimitivesRegistryOrScopeCargoChange(
        { status: 'M', path: 'app/srv/Cargo.toml' },
        {
          readFileText: () =>
            '[package]\nname = "app_srv"\n[dependencies]\nalg_base = { path = "../../alg/base" }\n',
          readBaseFileText: () => '[package]\nname = "app_srv"\n'
        }
      )
    ).toBe(true)
    expect(
      isPrimitivesRegistryOrScopeCargoChange(
        { status: 'M', path: 'worker/workerd/Cargo.toml' },
        {
          readFileText: () => '[package]\nname = "x"\n',
          readBaseFileText: () => '[package]\nname = "y"\n'
        }
      )
    ).toBe(false)
  })
})

test('GV9_21: fastGate hard-blocks forbidden_reimplementation on newly added Rust functions', async () => {
  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    for (const rel of [
      'tool/primitivesCheck.js',
      'tool/lib/primitivesScan.js',
      'tool/lib/rustScan.js'
    ]) {
      writeText(join(anydb, rel), readFileSync(join(ANYDB_ROOT, rel), 'utf8'))
    }
    writeText(
      join(anydb, 'conf/primitives.json'),
      JSON.stringify(
        {
          version: 1,
          micro_crate_policy: {
            min_src_lines: 200,
            min_prod_callers: 2,
            micro_crate_threshold: { max_src_files: 2, max_src_lines: 300 },
            exempt_kinds: []
          },
          forbidden_reimplementations: [
            {
              id: 'crc32c',
              canonical_crate: 'alg_hash_a',
              canonical_path: 'alg/hash/a',
              canonical_paths: ['alg/hash/a'],
              canonical_entry: 'alg_hash_a::crc32c',
              forbidden_fn_patterns: ['fn crc32c('],
              forbidden_crate_deps: ['crc32fast']
            }
          ],
          summary: {
            repo_total_crates: 2,
            scope_total_crates: 1,
            by_domain: { alg: 1, hio: 0, spi: 0 },
            micro_crates_in_scope: 1
          },
          entries: {
            'alg/hash/a': {
              crate: 'alg_hash_a',
              path: 'alg/hash/a',
              domain: 'alg',
              kind: 'library',
              description: 'hash a',
              capabilities: ['hash'],
              canonical_entry: 'alg_hash_a',
              public_exports: ['hash_u64'],
              features: [],
              src_files: 1,
              src_lines: 1,
              is_micro_crate: true,
              prod_callers_count: 1,
              dev_callers_count: 0,
              forbidden_alternatives: []
            }
          }
        },
        null,
        2
      ) + '\n'
    )
    gitSync(anydb, 'add', '-A')
    gitSync(anydb, 'commit', '-q', '-m', 'seed primitives')

    writeText(
      join(anydb, 'app/srv/src/lib.rs'),
      `pub fn serve(v: u64) -> u64 { alg_hash_a::hash_u64(v) }\npub fn crc32c(data: &[u8]) -> u32 { data.len() as u32 }\n`
    )
    gitSync(anydb, 'add', 'app/srv/src/lib.rs')
    const res = await runFastGate({ anydb, ratchet: ratchetPath, staged: true })
    expect(res.ok).toBe(false)
    expect(res.violations.some((v) => v.kind === 'forbidden_reimplementation')).toBe(
      true
    )
  })
})

test('GV9_19: fastGate --staged blocks test_exempt_* symbol leak into production src/ while allowing tests/', async () => {
  await withGitWorkspace(async ({ anydb, ratchetPath }) => {
    const liveSpec = JSON.parse(
      readFileSync(join(ANYDB_ROOT, 'conf/lints.json'), 'utf8')
    )
    const miniLintSpec = {
      version: 1,
      clippy: {
        base: liveSpec.clippy.base,
        package_deltas: {},
        pending_deltas: {},
        pending_clippy_toml_deltas: {
          'app/srv': {
            test_exempt_types: [
              'std::sync::Arc',
              'std::sync::atomic::AtomicU64',
              'core::sync::atomic::AtomicU64'
            ],
            test_exempt_methods: ['std::thread::Builder::spawn'],
            reason: 'test-only exemptions in app/srv',
            todo: 'GV8_17'
          }
        }
      },
      workspace_lints: {
        base: {
          rust: { unsafe_op_in_unsafe_fn: 'deny' },
          clippy: {}
        },
        workspace_deltas: {},
        standalone_workspaces: {},
        deferred_lints: {}
      }
    }
    writeText(
      join(anydb, 'conf/lints.json'),
      JSON.stringify(miniLintSpec, null, 2) + '\n'
    )
    gitSync(anydb, 'add', '-A')
    gitSync(anydb, 'commit', '-q', '-m', 'seed lints.json')

    // Adding test_exempt_* symbol in tests/ and non-Arc enum in src/ must pass.
    writeText(
      join(anydb, 'app/srv/tests/use_arc_test.rs'),
      `use std::sync::{Arc, atomic::{AtomicU64, Ordering}};\n#[test]\nfn ok() { let a = Arc::new(AtomicU64::new(1)); assert_eq!(a.load(Ordering::Relaxed), 1); }\n`
    )
    writeText(
      join(anydb, 'app/srv/src/lib.rs'),
      `pub enum Auth { Arc }\npub fn serve(v: u64) -> u64 { let _a = Auth::Arc; alg_hash_a::hash_u64(v) }\n`
    )
    gitSync(anydb, 'add', '-A')
    const okRes = await runFastGate({ anydb, ratchet: ratchetPath, staged: true })
    expect(okRes.violations).toEqual([])
    expect(okRes.ok).toBe(true)

    // Adding std::sync::Arc in src/ must be hard-blocked by fastGate.
    writeText(
      join(anydb, 'app/srv/src/lib.rs'),
      `use std::sync::Arc;\npub fn serve(v: u64) -> u64 { let _a = Arc::new(v); alg_hash_a::hash_u64(v) }\n`
    )
    gitSync(anydb, 'add', 'app/srv/src/lib.rs')
    const badRes = await runFastGate({ anydb, ratchet: ratchetPath, staged: true })
    expect(badRes.ok).toBe(false)
    expect(
      badRes.violations.some((v) => v.kind === 'prod_test_only_exemption_leak')
    ).toBe(true)
  })
})
