import { expect, test } from 'bun:test'
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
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
  checkRatchetIncremental,
  evaluateRatchet,
  loadRatchetJson,
  scanRatchetState
} from './lib/ratchet.js'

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

    gitSync(anydb, 'commit', '-q', '-m', 'add forwarder and multi-line seam')
    const allRes = await runFastGate({
      anydb,
      ratchet: ratchetPath,
      all: true
    })
    expect(allRes.ok).toBe(true)
    expect(allRes.violations).toEqual([])
    expect(
      allRes.warnings.some((w) => w.kind === 'cfg_test_path_forwarder')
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
