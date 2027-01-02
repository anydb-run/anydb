import { expect, test } from 'bun:test'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const ROOT = join(import.meta.dirname, '..'),
  SOURCE = await Bun.file(join(ROOT, 'roleMatrix.js')).text(),
  MANIFEST = await Bun.file(join(ROOT, 'srv/Cargo.toml')).text(),
  COMPACT_MANIFEST = await Bun.file(join(ROOT, 'compact/Cargo.toml')).text(),
  PRESET = [
    'role-full',
    'role-storage',
    'role-compact',
    'role-gateway',
    'proto-pg',
    'proto-s3',
    'proto-dns',
    'proto-mail'
  ],
  run = async (arg_li, mutate, stub = '', mutateCompact, setup) => {
    const dir = await mkdtemp(join(tmpdir(), 'role-matrix-'))
    try {
      const manifest = Bun.TOML.parse(MANIFEST)
      mutate?.(manifest.features)
      await mkdir(join(dir, 'srv'))
      await Bun.write(join(dir, 'srv/Cargo.toml'), Bun.TOML.stringify(manifest))
      if (mutateCompact !== null) {
        const compact = Bun.TOML.parse(COMPACT_MANIFEST)
        const next = mutateCompact ? mutateCompact(compact) : compact
        if (next !== null) {
          await mkdir(join(dir, 'compact'))
          await Bun.write(
            join(dir, 'compact/Cargo.toml'),
            Bun.TOML.stringify(next === undefined ? compact : next)
          )
        }
      }
      await setup?.(dir)
      await Bun.write(join(dir, 'roleMatrix.js'), SOURCE)
      // Never resolve a real build tool, including when a negative case regresses.
      await Bun.write(
        join(dir, 'mock.js'),
        stub || 'Bun.spawnSync = () => { throw Error("unexpected command") }'
      )
      const { exitCode, stdout, stderr } = Bun.spawnSync(
        [
          process.execPath,
          '--preload',
          './mock.js',
          './roleMatrix.js',
          ...arg_li
        ],
        { cwd: dir, env: { PATH: dir, HOME: dir } }
      )
      return [exitCode, stdout.toString(), stderr.toString()]
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  },
  fullDefault = (features) => {
    features.default = ['role-full']
  },
  nonQuicDefault = [
    'role-sql',
    'role-kv',
    'role-obj',
    'role-s3',
    'role-consensus',
    'role-cron',
    'role-compact',
    'builtin_all',
    'pg_abi',
    'dns',
    'mail_send'
  ]

test('plans R16 names directly, retaining leaf cases and the runtime gate', async () => {
  const [code, out, err] = await run(['--plan'])
  expect(code).toBe(0)
  expect(out).toContain('PLAN cases 22 failed/blocked 0 missing R16 0')
  for (const name of PRESET) {
    const flags =
      '--locked --offline -p anydb_srv --no-default-features --features ' + name
    expect(out).toContain(
      '[' + name + '] cargo build ' + flags + ' --lib --bin anydbd'
    )
    expect(out).toContain(
      '[' + name + '] cargo tree ' + flags + ' --edges normal'
    )
  }
  for (const name of [
    'default',
    'role-full',
    'role-gateway',
    'worker_workerd',
    'gateway-workerd',
    'full-workerd'
  ])
    expect(err).toContain('REQUIRES ' + name + ' --offline-bazel')
  expect(err).not.toContain('REQUIRES role-storage')
  expect(err).toContain('anydb-compactd')
  expect(out).not.toContain('PASS ')
})

test('passes strict R05 default check and reports R05 gap on mutated non-full or non-workerd defaults', async () => {
  const strict = ['--plan', '--strict-r16'],
    [code, out, err] = await run(strict)
  expect(code).toBe(0)
  expect(out).toContain('missing R16 0')
  expect(err).not.toContain('R05 GAP')

  const [noFullCode, , noFullErr] = await run(strict, (features) => {
    features.default = [...nonQuicDefault, 'quic-mtls']
  })
  expect(noFullCode).toBe(1)
  expect(noFullErr).toContain('R05 GAP')

  const [noWorkerdCode, , noWorkerdErr] = await run(strict, (features) => {
    features['role-gateway'] = features['role-gateway'].filter(
      (name) => name !== 'worker_workerd'
    )
  })
  expect(noWorkerdCode).toBe(1)
  expect(noWorkerdErr).toContain('R05 GAP')

  const [missing, expanded, report] = await run(
    [...strict, '--case', 'proto-mail'],
    (features) => {
      fullDefault(features)
      features['role-gateway'] = features['role-gateway'].map((name) =>
        name === 'proto-mail' ? 'mail_send' : name
      )
      delete features['proto-mail']
    }
  )
  expect(missing).toBe(1)
  expect(report).toContain('R16 MISSING proto-mail')
  expect(expanded).toContain('--features mail_send')
})

test('rejects false aliases, extra protocols, local storage and incomplete worker support', async () => {
  for (const [name, recipe] of [
    ['proto-pg', []],
    ['proto-dns', ['dns', 'dep:anydb_obj_heal']],
    ['proto-dns', ['dns', 'dep:anydb_obj_wal_rep']],
    ['proto-dns', ['dns', 'dep:anydb_worker_trigger']],
    ['proto-mail', ['dns']],
    ['proto-s3', ['role-s3', 'dep:anydb_dns_server']],
    ['role-compact', []],
    ['role-storage', ['role-kv', 'role-obj', 'role-compact']],
    ['role-gateway', ['role-gateway', 'role-kv']],
    ['role-full', ['default', 'role-worker']]
  ]) {
    const [code, , err] = await run(['--plan', '--case', name], (features) => {
      features[name] = recipe.flatMap((part) =>
        part === name ? features[name] : [part]
      )
    })
    expect(code).toBe(1)
    expect(err).toContain('ROLE MISMATCH ' + name)
  }
  const [code, , err] = await run(
    ['--plan', '--strict-r16', '--case', 'role-storage'],
    (features) => {
      fullDefault(features)
      features['proto-dns'].push('role-s3')
    }
  )
  expect(code).toBe(1)
  expect(err).toContain('ROLE MISMATCH proto-dns')
})

test('checks direct dependencies even when another role also owns the crate', async () => {
  for (const [role, dep] of [
    ['role-worker', 'anydb_cron_sched'],
    ['role-cron', 'anydb_worker_trigger'],
    ['worker_workerd', 'anydb_worker_trigger']
  ]) {
    const [code, , err] = await run(['--plan', '--case', role], (features) => {
      features[role] = features[role].filter((item) => item !== 'dep:' + dep)
    })
    expect(code).toBe(1)
    expect(err).toContain('dep:' + dep)
  }
})

test('requires actual plugin forwarding for full builds', async () => {
  for (const gate of ['builtin_all', 'pg_abi', 'pgvector']) {
    const [code, , err] = await run(
      ['--plan', '--case', 'role-full'],
      (features) => {
        features[gate] = []
      }
    )
    expect(code).toBe(1)
    expect(err).toContain('ROLE MISMATCH role-full')
  }
})

test('a fallback build cannot be reported as a passing named preset', async () => {
  const [code, out] = await run(
    ['--check', '--case', 'proto-dns'],
    (features) => {
      delete features['proto-dns']
    },
    `Bun.spawnSync = () => ({success:true,stdout:'anydb_srv\\nanydb_dns_server'})`
  )
  expect(code).toBe(1)
  expect(out).toContain('EXPANDED proto-dns')
  expect(out).not.toContain('PASS proto-dns')
})

test('blocks runtime presets without the offline wrapper before any command', async () => {
  const [code, out, err] = await run([
    '--case',
    'role-full',
    '--case',
    'role-gateway'
  ])
  expect(code).toBe(1)
  expect(err).not.toContain('unexpected command')
  expect(out).toContain('build cases 2 failed/blocked 2')
})

test('dependency leaks and build failures do not suppress later cases', async () => {
  const stub = `
    Bun.spawnSync = ([tool, mode, ...args], { env }) => {
      if (tool !== 'cargo' || env.CARGO_NET_OFFLINE !== 'true' ||
          !args.includes('--no-default-features')) throw Error('wrong invocation')
      const name = args[args.indexOf('--features') + 1]
      if (mode === 'check') return { success: name !== 'proto-pg', exitCode: 9 }
      if (mode !== 'tree' || !args.includes('normal')) throw Error('wrong edges')
      const tree = {
        'proto-s3': ['anydb_s3_gateway', 'anydb_mail_server'],
        'proto-pg': ['anydb_pg_engine', 'anydb_pg_server', 'anydb_valkey_engine'],
        'proto-dns': ['anydb_dns_server']
      }
      return { success: true, stdout: ['anydb_srv', ...tree[name]].join('\\n') }
    }
  `,
    [code, out, err] = await run(
      [
        '--check',
        '--case',
        'proto-s3',
        '--case',
        'proto-pg',
        '--case',
        'proto-dns'
      ],
      null,
      stub
    )
  expect(code).toBe(1)
  expect(err).toContain('unexpected anydb_mail_server')
  expect(err).toContain('cargo check failed 9')
  expect(out).toContain('PASS proto-dns')
  expect(out).toContain('check cases 3 failed/blocked 2')
})

test('a failed cargo launch still reports later cases', async () => {
  const [code, out, err] = await run(
    ['--check', '--case', 'proto-pg', '--case', 'proto-dns'],
    null,
    `Bun.spawnSync = (args) => {
       if (args.includes('proto-pg')) throw Error('launch failed')
       return {success:true,stdout:'anydb_srv\\nanydb_dns_server'}
     }`
  )
  expect(code).toBe(1)
  expect(err).toContain('cargo check failed to start')
  expect(err).toContain('cargo tree failed to start')
  expect(out).toContain('PASS proto-dns')
  expect(out).toContain('check cases 2 failed/blocked 1')
})

test('forbids SQL, DDL, FTS, S3, workerd, and cross-role crate leaks on minimal and storage presets', async () => {
  const baseFor = (name) =>
    ({
      minimal: [],
      'role-obj': [
        'anydb_obj_pool',
        'anydb_obj_heal',
        'anydb_obj_wal_rep',
        'anydb_obj_disk'
      ],
      'role-consensus': ['anydb_cluster_consensus'],
      'role-kv': [
        'anydb_kv_lsm',
        'anydb_cache_hybrid',
        'anydb_kv_compact_sched',
        'anydb_kv_shard',
        'anydb_kv_txn',
        'anydb_cluster_consensus'
      ],
      'role-compact': ['anydb_kv_compact_worker']
    })[name]

  for (const [role, leak] of [
    ['minimal', 'anydb_pg_engine'],
    ['role-obj', 'anydb_pg_net'],
    ['role-consensus', 'anydb_ddl'],
    ['role-kv', 'anydb_fts'],
    ['role-compact', 'anydb_worker_workerd'],
    ['role-kv', 'anydb_obj_s3'],
    ['role-obj', 'anydb_kv_rpc'],
    ['role-consensus', 'anydb_obj_server'],
    ['role-obj', 'anydb_tenant'],
    ['role-consensus', 'anydb_store']
  ]) {
    const base = JSON.stringify(['anydb_srv', ...baseFor(role), leak])
    const stub = `
      Bun.spawnSync = ([, mode]) => {
        if (mode === 'check') return { success: true }
        return { success: true, stdout: ${base}.join('\\n') }
      }
    `
    const [code, out, err] = await run(['--check', '--case', role], null, stub)
    expect(code).toBe(1)
    expect(err).toContain('forbidden ' + leak)
    expect(out).toContain('FAILED/BLOCKED ' + role)
  }

  // Clean role-storage (role-kv + role-obj + role-consensus + role-compact) must pass.
  const storageTree = JSON.stringify([
    'anydb_srv',
    'anydb_kv_lsm',
    'anydb_cache_hybrid',
    'anydb_kv_compact_sched',
    'anydb_kv_shard',
    'anydb_kv_txn',
    'anydb_obj_pool',
    'anydb_obj_heal',
    'anydb_obj_wal_rep',
    'anydb_obj_disk',
    'anydb_cluster_consensus',
    'anydb_kv_compact_worker',
    'anydb_kv_rpc',
    'anydb_obj_server'
  ])
  const [okCode, okOut, okErr] = await run(
    ['--check', '--case', 'role-storage'],
    null,
    `Bun.spawnSync = ([, mode]) => mode === 'check' ? { success: true } : { success: true, stdout: ${storageTree}.join('\\n') }`
  )
  expect(okCode).toBe(0)
  expect(okErr).not.toContain('forbidden')
  expect(okOut).toContain('PASS role-storage')
})

test('forbids SQL, DDL, FTS, S3, and workerd leaks on non-SQL protocol and service roles', async () => {
  const baseFor = {
    'role-s3': ['anydb_s3_gateway', 'anydb_obj_s3'],
    'proto-s3': ['anydb_s3_gateway', 'anydb_obj_s3'],
    'role-worker': ['anydb_worker_deploy', 'anydb_cron_sched'],
    'role-cron': ['anydb_cron_sched', 'anydb_worker_trigger'],
    dns: ['anydb_dns_server'],
    'proto-dns': ['anydb_dns_server'],
    mail_send: ['anydb_mail_server'],
    'proto-mail': ['anydb_mail_server']
  }

  for (const [role, leak] of [
    ['role-s3', 'anydb_pg_engine'],
    ['proto-s3', 'anydb_ddl'],
    ['role-s3', 'anydb_fts'],
    ['role-s3', 'anydb_worker_workerd'],
    ['role-s3', 'anydb_sql_ir'],
    ['role-worker', 'anydb_pg_net'],
    ['role-worker', 'anydb_ddl'],
    ['role-worker', 'anydb_fts'],
    ['role-worker', 'anydb_obj_s3'],
    ['role-worker', 'anydb_worker_workerd'],
    ['role-cron', 'anydb_pg_server'],
    ['role-cron', 'anydb_ddl'],
    ['role-cron', 'anydb_fts'],
    ['role-cron', 'anydb_obj_s3'],
    ['role-cron', 'anydb_worker_workerd'],
    ['dns', 'anydb_pg_engine'],
    ['proto-dns', 'anydb_ddl'],
    ['dns', 'anydb_fts'],
    ['dns', 'anydb_obj_s3'],
    ['dns', 'anydb_worker_workerd'],
    ['mail_send', 'anydb_pg_proto'],
    ['proto-mail', 'anydb_ddl'],
    ['mail_send', 'anydb_fts'],
    ['mail_send', 'anydb_obj_s3'],
    ['mail_send', 'anydb_worker_workerd']
  ]) {
    const tree = JSON.stringify(['anydb_srv', ...baseFor[role], leak])
    const stub = `
      Bun.spawnSync = ([, mode]) => {
        if (mode === 'check') return { success: true }
        return { success: true, stdout: ${tree}.join('\\n') }
      }
    `
    const [code, out, err] = await run(['--check', '--case', role], null, stub)
    expect(code).toBe(1)
    expect(err).toContain('forbidden ' + leak)
    expect(out).toContain('FAILED/BLOCKED ' + role)
  }

  for (const [role, deps] of Object.entries(baseFor)) {
    const tree = JSON.stringify(['anydb_srv', ...deps])
    const stub = `
      Bun.spawnSync = ([, mode]) => {
        if (mode === 'check') return { success: true }
        return { success: true, stdout: ${tree}.join('\\n') }
      }
    `
    const [code, out, err] = await run(['--check', '--case', role], null, stub)
    expect(code).toBe(0)
    expect(err).not.toContain('forbidden')
    expect(out).toContain('PASS ' + role)
  }
})

test('restricts the shared cron scheduler to cron and worker roles', async () => {
  for (const [role, deps] of [
    ['role-cron', ['anydb_cron_sched', 'anydb_worker_trigger']],
    ['role-worker', ['anydb_worker_deploy', 'anydb_cron_sched']]
  ]) {
    const tree = JSON.stringify(['anydb_srv', ...deps])
    const stub = `
      Bun.spawnSync = ([, mode]) => {
        if (mode === 'check') return { success: true }
        return { success: true, stdout: ${tree}.join('\\n') }
      }
    `
    const [code, out, err] = await run(['--check', '--case', role], null, stub)
    expect(code).toBe(0)
    expect(err).not.toContain('anydb_cron_sched')
    expect(out).toContain('PASS ' + role)
  }

  for (const [role, deps] of [
    [
      'role-sql',
      ['anydb_pg_engine', 'anydb_pg_server', 'anydb_valkey_engine']
    ],
    [
      'proto-pg',
      ['anydb_pg_engine', 'anydb_pg_server', 'anydb_valkey_engine']
    ],
    [
      'role-kv',
      [
        'anydb_kv_lsm',
        'anydb_cache_hybrid',
        'anydb_kv_compact_sched',
        'anydb_kv_shard',
        'anydb_kv_txn',
        'anydb_cluster_consensus'
      ]
    ],
    [
      'role-obj',
      [
        'anydb_obj_pool',
        'anydb_obj_heal',
        'anydb_obj_wal_rep',
        'anydb_obj_disk'
      ]
    ],
    ['role-compact', ['anydb_kv_compact_worker']],
    ['proto-s3', ['anydb_s3_gateway', 'anydb_obj_s3']],
    ['proto-dns', ['anydb_dns_server']],
    ['proto-mail', ['anydb_mail_server']]
  ]) {
    const tree = JSON.stringify(['anydb_srv', ...deps, 'anydb_cron_sched']),
      stub = `
        Bun.spawnSync = ([, mode]) => {
          if (mode === 'check') return { success: true }
          return { success: true, stdout: ${tree}.join('\\n') }
        }
      `,
      [code, out, err] = await run(['--check', '--case', role], null, stub)
    expect(code).toBe(1)
    expect(err).toContain('unexpected anydb_cron_sched')
    expect(out).toContain('FAILED/BLOCKED ' + role)
  }
})

test('does not require anydb_cron_sched when pg_engine cron feature is dropped from role-sql', async () => {
  const [code, , err] = await run(['--plan', '--case', 'role-sql'], (features) => {
    features['role-sql'] = features['role-sql'].filter(
      (item) => item !== 'anydb_pg_engine?/cron'
    )
  })
  expect(code).toBe(0)
  expect(err).not.toContain('dep:anydb_cron_sched')
})

test('tracks anydb_valkey_engine exclusively on role-sql', async () => {
  const [missingCode, , missingErr] = await run(
    ['--plan', '--case', 'role-sql'],
    (features) => {
      features['role-sql'] = features['role-sql'].filter(
        (item) => item !== 'dep:anydb_valkey_engine'
      )
    }
  )
  expect(missingCode).toBe(1)
  expect(missingErr).toContain('ROLE MISMATCH role-sql')
  expect(missingErr).toContain('dep:anydb_valkey_engine')

  const leakTree = JSON.stringify([
    'anydb_srv',
    'anydb_kv_lsm',
    'anydb_cache_hybrid',
    'anydb_kv_compact_sched',
    'anydb_kv_shard',
    'anydb_kv_txn',
    'anydb_cluster_consensus',
    'anydb_valkey_engine'
  ])
  const [leakCode, leakOut, leakErr] = await run(
    ['--check', '--case', 'role-kv'],
    null,
    `Bun.spawnSync = ([, mode]) => mode === 'check' ? { success: true } : { success: true, stdout: ${leakTree}.join('\\n') }`
  )
  expect(leakCode).toBe(1)
  expect(leakErr).toContain('unexpected anydb_valkey_engine')
  expect(leakOut).toContain('FAILED/BLOCKED role-kv')
})

test('passes offline quic-mtls and anydb-compactd checks in --plan', async () => {
  const [code, out, err] = await run(['--plan'])
  expect(code).toBe(0)
  expect(out).toContain(
    'MANIFEST quic-mtls OK (default, role-storage, role-gateway, role-full)'
  )
  expect(out).toContain('MANIFEST anydb-compactd OK (compact/Cargo.toml)')
  expect(out).toContain('PLAN cases 22 failed/blocked 0 missing R16 0')
  expect(err).not.toContain('MISSING quic-mtls')
  expect(err).not.toContain('MISSING anydb-compactd')

  // Recursive enablement via default = ['role-full'] must pass.
  const [recCode, recOut] = await run(['--plan'], fullDefault)
  expect(recCode).toBe(0)
  expect(recOut).toContain('MANIFEST quic-mtls OK')

  // Equivalent Cargo bin convention (package.name = anydb-compactd + src/main.rs).
  const [pkgCode, pkgOut] = await run(
    ['--plan'],
    null,
    '',
    (compact) => {
      delete compact.bin
      compact.package.name = 'anydb-compactd'
    },
    async (dir) => {
      await mkdir(join(dir, 'compact/src'), { recursive: true })
      await Bun.write(join(dir, 'compact/src/main.rs'), 'fn main() {}\n')
    }
  )
  expect(pkgCode).toBe(0)
  expect(pkgOut).toContain('MANIFEST anydb-compactd OK (compact/Cargo.toml)')
})

test('rejects missing quic-mtls across default, role-storage, role-gateway and role-full', async () => {
  for (const [mutate, expected, expectedFailed] of [
    [
      (features) => {
        features.default = [...nonQuicDefault]
      },
      'default',
      0
    ],
    [
      (features) => {
        features['role-storage'] = features['role-storage'].filter(
          (f) => f !== 'quic-mtls'
        )
      },
      'role-storage',
      0
    ],
    [
      (features) => {
        features['role-gateway'] = features['role-gateway'].filter(
          (f) => f !== 'quic-mtls'
        )
      },
      'role-gateway',
      0
    ],
    [
      (features) => {
        features['role-full'] = ['builtin_all', 'pg_abi']
      },
      'role-full',
      3
    ],
    [
      (features) => {
        delete features['quic-mtls']
      },
      'feature:quic-mtls',
      0
    ],
    [
      (features) => {
        features.default = [...nonQuicDefault, 'other/quic-mtls']
      },
      'default',
      0
    ]
  ]) {
    const [code, out, err] = await run(['--plan'], mutate)
    expect(code).toBe(1)
    expect(out).toContain('MANIFEST quic-mtls FAIL')
    expect(out).toContain(
      `PLAN cases 22 failed/blocked ${expectedFailed} missing R16 0`
    )
    expect(err).toContain('MISSING quic-mtls:')
    expect(err).toContain(expected)
  }
})

test('rejects missing anydb-compactd binary target in compact/Cargo.toml', async () => {
  for (const [mutateCompact, setup] of [
    [
      (compact) => {
        delete compact.bin
      }
    ],
    [
      (compact) => {
        compact.bin = [{ name: 'other-daemon', path: 'src/main.rs' }]
      }
    ],
    [null],
    [
      (compact) => {
        delete compact.bin
        compact.package.name = 'anydb-compactd'
        compact.package.autobins = false
      },
      async (dir) => {
        await mkdir(join(dir, 'compact/src'), { recursive: true })
        await Bun.write(join(dir, 'compact/src/main.rs'), 'fn main() {}\n')
      }
    ]
  ]) {
    const [code, out, err] = await run(['--plan'], null, '', mutateCompact, setup)
    expect(code).toBe(1)
    expect(out).toContain('MANIFEST anydb-compactd FAIL')
    expect(out).toContain('PLAN cases 22 failed/blocked 0 missing R16 0')
    expect(err).toContain('MISSING anydb-compactd:')
  }
})

test('CG1_24: --no-workerd decouples non-workerd checks from --offline-bazel while preserving strict R16 validation', async () => {
  const [planCode, planOut, planErr] = await run([
    '--plan',
    '--strict-r16',
    '--no-workerd'
  ])
  expect(planCode).toBe(0)
  expect(planOut).toContain('PLAN cases 16 failed/blocked 0 missing R16 0')
  expect(planOut).toContain('PLAN role-storage')
  expect(planOut).not.toContain('PLAN role-full')
  expect(planOut).not.toContain('PLAN role-gateway')
  expect(planErr).not.toContain('--offline-bazel')

  const [strictFailCode, , strictFailErr] = await run(
    ['--plan', '--strict-r16', '--no-workerd'],
    (features) => {
      features['role-gateway'] = features['role-gateway'].filter(
        (f) => f !== 'worker_workerd'
      )
    }
  )
  expect(strictFailCode).toBe(1)
  expect(strictFailErr).toContain('R05 GAP')

  const [conflictCode, , conflictErr] = await run([
    '--plan',
    '--no-workerd',
    '--case',
    'role-full'
  ])
  expect(conflictCode).toBe(1)
  expect(conflictErr).toContain('--no-workerd cannot be combined with workerd case')

  const treeByFeature = JSON.stringify({
    minimal: [],
    'role-sql': ['anydb_pg_engine', 'anydb_pg_server', 'anydb_valkey_engine'],
    'role-kv': [
      'anydb_kv_lsm',
      'anydb_cache_hybrid',
      'anydb_kv_compact_sched',
      'anydb_kv_shard',
      'anydb_kv_txn',
      'anydb_cluster_consensus'
    ],
    'role-obj': [
      'anydb_obj_pool',
      'anydb_obj_heal',
      'anydb_obj_wal_rep',
      'anydb_obj_disk'
    ],
    'role-s3': ['anydb_s3_gateway', 'anydb_obj_s3'],
    'role-consensus': ['anydb_cluster_consensus'],
    'role-worker': ['anydb_worker_deploy', 'anydb_cron_sched'],
    'role-cron': ['anydb_cron_sched', 'anydb_worker_trigger'],
    'role-compact': ['anydb_kv_compact_worker'],
    dns: ['anydb_dns_server'],
    mail_send: ['anydb_mail_server'],
    'role-storage': [
      'anydb_kv_lsm',
      'anydb_cache_hybrid',
      'anydb_kv_compact_sched',
      'anydb_kv_shard',
      'anydb_kv_txn',
      'anydb_obj_pool',
      'anydb_obj_heal',
      'anydb_obj_wal_rep',
      'anydb_obj_disk',
      'anydb_cluster_consensus',
      'anydb_kv_compact_worker'
    ],
    'proto-pg': ['anydb_pg_engine', 'anydb_pg_server', 'anydb_valkey_engine'],
    'proto-s3': ['anydb_s3_gateway', 'anydb_obj_s3'],
    'proto-dns': ['anydb_dns_server'],
    'proto-mail': ['anydb_mail_server']
  })
  const stub = `
    const trees = ${treeByFeature}
    Bun.spawnSync = ([, mode, ...args]) => {
      if (mode === 'check') return { success: true }
      const name = args[args.indexOf('--features') + 1]
      return { success: true, stdout: ['anydb_srv', ...(trees[name] ?? [])].join('\\n') }
    }
  `
  const [checkCode, checkOut] = await run(
    ['--check', '--strict-r16', '--no-workerd'],
    null,
    stub
  )
  expect(checkCode).toBe(0)
  expect(checkOut).toContain('check cases 16 failed/blocked 0 missing R16 0')
})
