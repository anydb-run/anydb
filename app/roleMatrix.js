#!/usr/bin/env bun

import { isAbsolute } from 'node:path'
import { parseArgs } from 'node:util'

const { values: opt } = parseArgs({
  args: Bun.argv.slice(2),
  options: {
    plan: { type: 'boolean' },
    check: { type: 'boolean' },
    case: { type: 'string', multiple: true },
    target: { type: 'string' },
    'strict-r16': { type: 'boolean' },
    'no-workerd': { type: 'boolean' },
    'offline-bazel': { type: 'string' },
    help: { type: 'boolean', short: 'h' }
  }
})

if (opt.help) {
  console.log(`bun roleMatrix.js [--plan] [--check] [--case NAME ...] [--target TRIPLE]
                  [--strict-r16] [--no-workerd] [--offline-bazel /path/to/offline-wrapper]
  --plan        List commands and prerequisites without executing Cargo.
  --check       Check instead of linking the server library and anydbd.
  --case        Select a listed case or R16 name. Repeat for multiple cases.
  --strict-r16  Require the R16 names, their role sets and the R05 full default.
  --no-workerd  Exclude cases that enable worker_workerd so non-workerd roles
                run without --offline-bazel while still checking R16 manifests.
  role-compact  Tests anydbd only. Verify anydb-compactd in the app workspace.
  --offline-bazel  Explicit offline wrapper for build //anydb:anydb_workerd_static
                   and Linux info output_base. Pre-cache Bazel, sources, C++ SDK
                   and libc++ for the target. Cargo --offline cannot police Bazel.
  Requires the pinned Rust toolchain, rust-src and a populated Cargo cache.
  By default all cases run. Failed or blocked builds return a nonzero status.`)
  process.exit(0)
}

const ROOT = import.meta.dirname,
  {
    package: pkg,
    features,
    bin
  } = Bun.TOML.parse(await Bun.file(ROOT + '/srv/Cargo.toml').text()),
  hasFeature = (name) => Object.hasOwn(features, name),
  ROLE = [
    'role-sql',
    'role-kv',
    'role-obj',
    'role-s3',
    'role-consensus',
    'role-worker',
    'role-cron',
    'role-compact',
    'dns',
    'mail_send'
  ],
  RUNTIME = 'worker_workerd',
  PLUGIN = ['builtin_all', 'pg_abi'],
  QUIC_MTLS_REQUIRED = ['default', 'role-storage', 'role-gateway', 'role-full'],
  EXTENSIONS = [
    'pg_trgm',
    'pgcrypto',
    'uuid_ossp',
    'citext',
    'unaccent',
    'fuzzystrmatch',
    'pgvector',
    'hstore',
    'pgext',
    'pg_abi'
  ],
  FULL = [...ROLE, ...PLUGIN, RUNTIME],
  STORAGE = ['role-kv', 'role-obj', 'role-consensus', 'role-compact'],
  GATEWAY = [
    'role-sql',
    'role-s3',
    'dns',
    'mail_send',
    'role-cron',
    'role-worker',
    RUNTIME
  ],
  PRESET = new Map([
    ['role-full', FULL],
    ['role-storage', STORAGE],
    ['role-compact', ['role-compact']],
    ['role-gateway', GATEWAY],
    ['proto-pg', ['role-sql']],
    ['proto-s3', ['role-s3']],
    ['proto-dns', ['dns']],
    ['proto-mail', ['mail_send']]
  ]),
  MATRIX = new Map(
    ['minimal', 'default', ...ROLE, RUNTIME].map((name) => [name, [name]])
  ),
  MISSING = [...PRESET.keys()].filter((name) => !hasFeature(name)),
  WRAPPER = opt['offline-bazel'],
  MODE = opt.check ? 'check' : 'build'

// Keep protocol aliases separate from actual Cargo features. An expansion
// exercises the ingredients but cannot certify a missing feature name.
for (const [name, expansion] of PRESET) {
  if (hasFeature(name)) MATRIX.set(name, [name])
  else if (expansion.length > 1) MATRIX.set(name, expansion)
  else if (opt.case?.includes(name)) MATRIX.set(name, expansion)
}
MATRIX.set('gateway-workerd', GATEWAY)
MATRIX.set('full-workerd', ['default', RUNTIME])

if (pkg.name !== 'anydb_srv' || !bin.some((entry) => entry.name === 'anydbd'))
  throw new Error('Expected anydb_srv with the anydbd binary')
if (opt.target !== undefined && !/^[\w.]+(-[\w.]+)+$/.test(opt.target))
  throw new Error('Expected a target triple')
if (WRAPPER !== undefined && (!isAbsolute(WRAPPER) || !Bun.which(WRAPPER)))
  throw new Error('--offline-bazel requires an executable absolute path')
if (opt['no-workerd'] && WRAPPER !== undefined)
  throw new Error('--no-workerd cannot be combined with --offline-bazel')

const SELECTED = new Set(opt.case ?? MATRIX.keys()),
  UNKNOWN = [...SELECTED].filter((name) => !MATRIX.has(name)),
  // Only inspect normal dependencies. Mocks and CLI tests use extra protocols.
  // KV shards use consensus internally. Worker deployment and the cron role
  // use the cron scheduler.
  MARKER = [
    ['anydb_pg_server', 'role-sql'],
    ['anydb_pg_engine', 'role-sql'],
    ['anydb_valkey_engine', 'role-sql'],
    ['anydb_kv_lsm', 'role-kv'],
    ['anydb_cache_hybrid', 'role-kv'],
    ['anydb_kv_compact_sched', 'role-kv'],
    ['anydb_kv_shard', 'role-kv'],
    ['anydb_kv_txn', 'role-kv'],
    ['anydb_obj_pool', 'role-obj'],
    ['anydb_obj_heal', 'role-obj'],
    ['anydb_obj_wal_rep', 'role-obj'],
    ['anydb_obj_disk', 'role-obj'],
    ['anydb_s3_gateway', 'role-s3'],
    ['anydb_cluster_consensus', 'role-consensus'],
    ['anydb_worker_deploy', 'role-worker'],
    ['anydb_cron_sched', 'role-cron', 'role-worker'],
    ['anydb_kv_compact_worker', 'role-compact'],
    ['anydb_dns_server', 'dns'],
    ['anydb_mail_server', 'mail_send'],
    ['anydb_worker_trigger', 'role-cron', RUNTIME],
    ['anydb_worker_host', RUNTIME],
    ['anydb_worker_workerd', RUNTIME]
  ],
  featureClosure = (names) => {
    const active = new Set(names)
    for (const name of active) {
      if (hasFeature(name))
        for (const child of features[name]) active.add(child)
    }
    return active
  },
  // Check actual cfg gates independently from the dependency tree. Linking
  // the right crate alone does not turn on the corresponding server role.
  mismatch = (active, expected) => {
    const diff = FULL.filter((gate) => active.has(gate) !== expected.has(gate))
    for (const [dep, ...owners] of MARKER) {
      if (
        active.has('dep:' + dep) !== owners.some((role) => expected.has(role))
      )
        diff.push('dep:' + dep)
    }
    if (expected.has('builtin_all')) {
      for (const ext of EXTENSIONS) {
        for (const gate of [
          ext,
          'anydb_pg_engine?/' + ext,
          'anydb_plugin?/' + ext
        ])
          if (!active.has(gate)) diff.push(gate)
      }
    }
    return diff
  },
  defaults = featureClosure(['default']),
  full_default =
    defaults.has('role-full') && !mismatch(defaults, new Set(FULL)).length,
  EXPECTED = new Map([
    ...PRESET,
    [RUNTIME, ['role-worker', RUNTIME]],
    ['gateway-workerd', GATEWAY],
    ['full-workerd', FULL],
    [
      'default',
      full_default
        ? FULL
        : [...ROLE.filter((name) => name !== 'role-worker'), ...PLUGIN]
    ]
  ]),
  BASE_NO_SQL_ROLES = [
    'minimal',
    'role-obj',
    'role-consensus',
    'role-kv',
    'role-compact',
    'role-s3',
    'role-worker',
    'role-cron',
    'dns',
    'mail_send'
  ],
  BASE_NO_TENANT_ROLES = [
    'minimal',
    'role-obj',
    'role-consensus',
    'role-compact'
  ],
  TENANT_ROLES = [
    'role-kv',
    'role-sql',
    'role-s3',
    'role-worker',
    'role-cron',
    'dns',
    'mail_send'
  ],
  KV_CAPABLE_ROLES = [
    'role-kv',
    'role-compact',
    'role-sql',
    'role-s3',
    'role-worker',
    'role-cron',
    'dns',
    'mail_send'
  ],
  OBJ_CAPABLE_ROLES = [
    'role-obj',
    'role-kv',
    'role-compact',
    'role-s3',
    'role-sql',
    'role-worker',
    'mail_send'
  ],
  FORBID_PREFIX_BY_ROLE = [
    ['anydb_pg_', BASE_NO_SQL_ROLES, (exp) => exp.has('role-sql')],
    ['anydb_sql_', BASE_NO_SQL_ROLES, (exp) => exp.has('role-sql')],
    [
      'anydb_kv_',
      ['minimal', 'role-obj', 'role-consensus'],
      (exp) => KV_CAPABLE_ROLES.some((role) => exp.has(role))
    ],
    [
      'anydb_obj_',
      ['minimal', 'role-consensus'],
      (exp) => OBJ_CAPABLE_ROLES.some((role) => exp.has(role))
    ]
  ],
  FORBID_DEP_BY_ROLE = [
    ['anydb_ddl', BASE_NO_SQL_ROLES],
    ['anydb_fts', BASE_NO_SQL_ROLES],
    ['anydb_plan', BASE_NO_SQL_ROLES],
    ['anydb_exec', BASE_NO_SQL_ROLES],
    ['anydb_expr', BASE_NO_SQL_ROLES],
    ['anydb_worker_workerd', BASE_NO_SQL_ROLES],
    ['anydb_runtime', BASE_NO_SQL_ROLES],
    ['anydb_obj_s3', BASE_NO_SQL_ROLES],
    ['anydb_catalog', BASE_NO_TENANT_ROLES],
    ['anydb_store', BASE_NO_TENANT_ROLES],
    ['anydb_tenant', BASE_NO_TENANT_ROLES]
  ],
  treeCheck = (data, expected) => {
    const present = new Set(
        data
          .toString()
          .split('\n')
          .map((line) => line.split(' ', 1)[0])
      ),
      mismatch = MARKER.filter(
        ([dep, ...owners]) =>
          present.has(dep) !==
          (owners.some((role) => expected.has(role)) ||
            (dep === 'anydb_cluster_consensus' && expected.has('role-kv')))
      ).map(([dep]) => (present.has(dep) ? 'unexpected ' : 'missing ') + dep)
    for (const [prefix, roles, allowedWhen] of FORBID_PREFIX_BY_ROLE) {
      if (roles.some((role) => expected.has(role)) && !allowedWhen(expected)) {
        for (const dep of present)
          if (dep.startsWith(prefix)) mismatch.push('forbidden ' + dep)
      }
    }
    for (const [dep, roles] of FORBID_DEP_BY_ROLE) {
      const allowed =
        (dep === 'anydb_worker_workerd' && expected.has(RUNTIME)) ||
        ((dep === 'anydb_ddl' ||
          dep === 'anydb_fts' ||
          dep === 'anydb_plan' ||
          dep === 'anydb_exec' ||
          dep === 'anydb_expr') &&
          expected.has('role-sql')) ||
        (dep === 'anydb_obj_s3' && expected.has('role-s3')) ||
        ((dep === 'anydb_catalog' ||
          dep === 'anydb_store' ||
          dep === 'anydb_tenant') &&
          TENANT_ROLES.some((role) => expected.has(role)))
      if (!allowed && roles.some((role) => expected.has(role)) && present.has(dep))
        mismatch.push('forbidden ' + dep)
    }
    if (!present.has(pkg.name)) mismatch.push('missing ' + pkg.name)
    if (mismatch.length) console.error(mismatch.join(', '))
    return mismatch.length === 0
  },
  run = (args, bazel, capture) => {
    let result
    try {
      result = Bun.spawnSync(['cargo', ...args], {
        cwd: ROOT,
        env: { ...process.env, CARGO_NET_OFFLINE: 'true', BAZEL: bazel },
        stdout: capture ? 'pipe' : 'inherit',
        stderr: 'inherit'
      })
    } catch (error) {
      console.error('cargo', args[0], 'failed to start', error.message)
      return { success: false }
    }
    if (!result.success)
      console.error('cargo', args[0], 'failed', result.exitCode)
    return result
  },
  rowCheck = (name, list) => {
    const absent = list.filter((feature) => !hasFeature(feature))
    if (absent.length) {
      console.error('MISSING', name, absent.join(','))
      return false
    }
    const active = featureClosure(list),
      runtime = active.has(RUNTIME),
      expected = new Set(EXPECTED.get(name) ?? list),
      diff = mismatch(active, expected),
      flags = ['--locked', '--offline', '-p', pkg.name]
    if (diff.length) {
      console.error('ROLE MISMATCH', name, diff.join(','))
      return false
    }
    if (opt.target) flags.push('--target', opt.target)
    if (name !== 'default')
      flags.push('--no-default-features', '--features', list.join(','))
    const build = [MODE, ...flags, '--lib', '--bin', 'anydbd'],
      tree = [
        'tree',
        ...flags,
        '--edges',
        'normal',
        '--prefix',
        'none',
        '--format',
        '{p}',
        '--color',
        'never'
      ],
      bazel = runtime ? WRAPPER : ''
    console.log('[' + name + ']', 'cargo', ...build)
    console.log('[' + name + ']', 'cargo', ...tree)
    if (runtime && !bazel)
      console.error(
        'REQUIRES',
        name,
        '--offline-bazel /path/to/offline-wrapper'
      )
    if (opt.plan) return true
    if (runtime && !bazel) return false
    const built = run(build, bazel, false),
      deps = run(tree, bazel, true),
      clean = deps.success && treeCheck(deps.stdout, expected)
    return built.success && clean
  },
  checkQuicMtls = () => {
    const missing = []
    if (!hasFeature('quic-mtls')) missing.push('feature:quic-mtls')
    for (const name of QUIC_MTLS_REQUIRED) {
      if (!hasFeature(name) || !featureClosure([name]).has('quic-mtls'))
        missing.push(name)
    }
    return missing
  },
  checkCompactdBin = async () => {
    const file = Bun.file(ROOT + '/compact/Cargo.toml')
    if (!(await file.exists()))
      return { ok: false, reason: 'missing compact/Cargo.toml' }
    let manifest
    try {
      manifest = Bun.TOML.parse(await file.text())
    } catch (error) {
      return {
        ok: false,
        reason: 'invalid compact/Cargo.toml: ' + error.message
      }
    }
    const explicit =
      Array.isArray(manifest?.bin) &&
      manifest.bin.some((entry) => entry?.name === 'anydb-compactd')
    const implicit =
      manifest?.package?.name === 'anydb-compactd' &&
      manifest?.package?.autobins !== false &&
      (await Bun.file(ROOT + '/compact/src/main.rs').exists())
    return explicit || implicit
      ? { ok: true, reason: '' }
      : { ok: false, reason: 'missing bin target anydb-compactd' }
  }

if (UNKNOWN.length) throw new Error('Unknown case: ' + UNKNOWN.join(', '))
if (opt['no-workerd']) {
  const workerdCases = [...SELECTED].filter((name) =>
    featureClosure(MATRIX.get(name)).has(RUNTIME)
  )
  if (opt.case?.length && workerdCases.length) {
    throw new Error(
      '--no-workerd cannot be combined with workerd case: ' +
        workerdCases.join(', ')
    )
  }
  for (const name of workerdCases) SELECTED.delete(name)
}
for (const name of MISSING)
  console.warn('R16 MISSING', name, '=>', PRESET.get(name).join(','))
if (MISSING.length)
  console.warn('Expanded cases do not certify the missing R16 features.')

if (!full_default)
  console.warn(
    'R05 GAP: default does not enable role-full with worker_workerd.'
  )
if (SELECTED.has('role-compact'))
  console.warn(
    'role-compact checks the anydbd worker. The scheduler belongs to role-kv. Verify anydb-compactd in the app workspace.'
  )
if (SELECTED.has('role-worker'))
  console.warn(
    'role-worker checks deployment code. Running workers requires worker_workerd.'
  )

// With --case, strict mode still checks declarations of the other R16 presets.
let invalid = false
const quicMtlsMissing = checkQuicMtls()
if (quicMtlsMissing.length) {
  console.error('MISSING quic-mtls:', quicMtlsMissing.join(', '))
  invalid = true
}
const compactdCheck = await checkCompactdBin()
if (!compactdCheck.ok) {
  console.error('MISSING anydb-compactd:', compactdCheck.reason)
  invalid = true
}
if (opt['strict-r16'])
  for (const [name, recipe] of PRESET) {
    if (SELECTED.has(name) || !hasFeature(name)) continue
    const diff = mismatch(featureClosure([name]), new Set(recipe))
    if (diff.length) {
      console.error('ROLE MISMATCH', name, diff.join(','))
      invalid = true
    }
  }

let failed = 0
for (const name of SELECTED) {
  const ok = rowCheck(name, MATRIX.get(name))
  const expanded = MISSING.includes(name)
  if (!ok || expanded) ++failed
  console.log(
    !ok ? 'FAILED/BLOCKED' : expanded ? 'EXPANDED' : opt.plan ? 'PLAN' : 'PASS',
    name
  )
}
if (opt.plan) {
  console.log(
    'MANIFEST quic-mtls',
    quicMtlsMissing.length ? 'FAIL' : 'OK',
    quicMtlsMissing.length
      ? '(' + quicMtlsMissing.join(', ') + ')'
      : '(' + QUIC_MTLS_REQUIRED.join(', ') + ')'
  )
  console.log(
    'MANIFEST anydb-compactd',
    compactdCheck.ok ? 'OK' : 'FAIL',
    compactdCheck.ok
      ? '(compact/Cargo.toml)'
      : '(' + compactdCheck.reason + ')'
  )
}
console.log(
  opt.plan ? 'PLAN' : MODE,
  'cases',
  SELECTED.size,
  'failed/blocked',
  failed,
  'missing R16',
  MISSING.length
)
if (
  failed ||
  invalid ||
  (opt['strict-r16'] && (MISSING.length || !full_default))
)
  process.exitCode = 1
