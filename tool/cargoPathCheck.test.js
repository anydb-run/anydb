import { afterEach, beforeEach, expect, test } from 'bun:test'
import { mkdirSync, writeFileSync } from 'node:fs'
import {
  chmod,
  copyFile,
  mkdir,
  mkdtemp,
  realpath,
  rm,
  symlink
} from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { tmpdir } from 'node:os'
import cargoPathCheck, { LINTS_EXEMPT, SKIP } from './lib/cargoPathCheck.js'

const write = (filePath, text) => {
  mkdirSync(dirname(filePath), { recursive: true })
  writeFileSync(filePath, text)
}

let temp, root
const module_li = [
    'alg/codec',
    'app',
    'db/pg',
    'db/valkey',
    'hio',
    'hio/net',
    'proto/dns',
    'proto/mail',
    'proto/s3',
    'worker'
  ],
  registry = (li) =>
    write(
      join(root, 'conf/modules.js'),
      'export default ' + JSON.stringify(li)
    ),
  put = (dir, text) => write(join(root, dir, 'Cargo.toml'), text),
  dependency = (section, path) =>
    put(
      'db/pg',
      '[workspace]\n[' +
        section +
        ']\nwire = { path = ' +
        JSON.stringify(path) +
        ' }'
    ),
  reject = async (section, path) => {
    dependency(section, path)
    await expect(cargoPathCheck(root)).rejects.toThrow(
      join('db/pg/Cargo.toml') + '  wire  ' + path
    )
  }

beforeEach(async () => {
  temp = await realpath(await mkdtemp(join(tmpdir(), 'cargo-path-')))
  root = join(temp, 'anydb')
  registry(module_li)
  for (const name of ['.', ...module_li]) put(name, '[workspace]')
  put('alg/codec/num', '[package]\nname = "wire"')
  put('../anydb-other', '[package]\nname = "wire"')
})
afterEach(async () => {
  await rm(temp, { recursive: true })
})

test('workspace dependency crosses modules within the project', async () => {
  dependency('workspace.dependencies', '../../alg/codec/num')
  put('db/pg/proto', '[dependencies]\nwire.workspace = true')
  put(
    'worker/workerd/vendor',
    '[dependencies]\nexternal.path = "/tmp/external"'
  )
  await cargoPathCheck(root)
})

test('the first-party workerd adapter is checked', async () => {
  put(
    'worker/workerd/anydb/rs',
    '[dependencies]\nexternal.path = "/tmp/external"'
  )
  await expect(cargoPathCheck(root)).rejects.toThrow('external  /tmp/external')
})

for (const section of [
  'dependencies',
  'workspace.dependencies',
  'dev-dependencies',
  'build-dependencies',
  "target.'cfg(unix)'.build-dependencies",
  'patch.crates-io',
  'replace'
]) {
  test(section + ' cannot escape to a sibling with the same prefix', () =>
    reject(section, '../../../anydb-other')
  )
}

test('absolute and missing targets are rejected', async () => {
  for (const path of [join(root, 'alg/codec/num'), 'C:\\wire', '../../missing'])
    await reject('dependencies', path)
})

test('a directory link cannot escape the root', async () => {
  await symlink(join(temp, 'anydb-other'), join(root, 'outside'))
  await reject('dependencies', '../../outside')
})

test('a linked manifest cannot escape the root', async () => {
  await mkdir(join(root, 'target'))
  await symlink(
    join(temp, 'anydb-other/Cargo.toml'),
    join(root, 'target/Cargo.toml')
  )
  await reject('dependencies', '../../target')
})

const bridge = (optional = true) => {
  for (const name of ['app/srv', 'app/demo/ops_cert']) {
    const prefix = name === 'app/srv' ? '../..' : '../../..'
    put(
      name,
      '[dependencies]\nanydb_worker_workerd = { path = "' +
        prefix +
        '/worker/workerd/anydb/rs", optional = ' +
        optional +
        ' }'
    )
  }
}

test('only an absent, optional workerd checkout is exempt in local mode', async () => {
  bridge()
  await expect(cargoPathCheck(root)).rejects.toThrow('缺少独立 workerd')
  expect(await cargoPathCheck(root, true)).toEqual(['.', ...module_li])
  bridge(false)
  await expect(cargoPathCheck(root, true)).rejects.toThrow('缺少独立 workerd')
  bridge()
  put('worker/workerd/vendor', '[package]')
  await expect(cargoPathCheck(root, true)).rejects.toThrow('缺少 Cargo.toml')
  put(
    'worker/workerd/anydb/rs',
    '[dependencies]\nexternal.path = "/tmp/external"'
  )
  await expect(cargoPathCheck(root, true)).rejects.toThrow(
    'external  /tmp/external'
  )
})

test('other optional paths must exist in local mode', async () => {
  put(
    'app/srv',
    '[dependencies]\nwire = { path = "../../worker/workerd/anydb/rs", optional = true }'
  )
  await expect(cargoPathCheck(root, true)).rejects.toThrow('缺少 Cargo.toml')
})

test('members must resolve inside the project', async () => {
  put('db/pg', '[workspace]\nmembers = ["../../../anydb-other"]')
  await expect(cargoPathCheck(root)).rejects.toThrow('workspace.members')
})

test('an unregistered workspace is not silently dropped', async () => {
  put('hio/extra', '[workspace]')
  await expect(cargoPathCheck(root)).rejects.toThrow('未登记工作区  hio/extra')
})

test('a removed module fails even without any path dependency on it', async () => {
  await rm(join(root, 'proto/mail/Cargo.toml'))
  await expect(cargoPathCheck(root)).rejects.toThrow(
    'conf/modules.js  proto/mail'
  )
})

for (const li of [
  [],
  ['../anydb-other'],
  ['app', 'app'],
  ['hio', 'app'],
  ['worker/workerd']
]) {
  test('invalid local registry ' + JSON.stringify(li), async () => {
    registry(li)
    await expect(cargoPathCheck(root)).rejects.toThrow()
  })
}

// A closed PATH contains the shell, Bun and a recording stub. No Rust
// toolchain, network client or Git binary is available to these tests.
const runner = async () => {
  const bin = join(temp, 'bin')
  await mkdir(bin)
  for (const name of ['bash', 'dirname', 'bun', 'mkdir'])
    await symlink(Bun.which(name), join(bin, name))
  write(
    join(bin, 'cargo'),
    '#!/usr/bin/env bash\nif [[ -n ${CARGO_TARGET_DIR:-} ]]; then echo "$CARGO_TARGET_DIR" >&2; fi\nprintf "%s\\0" "$PWD" "$@"\nif [[ $PWD == */db/pg ]]; then exit "${PG_EXIT:-0}"; fi\n'
  )
  await chmod(join(bin, 'cargo'), 0o755)
  await mkdir(join(root, 'tool/lib'), { recursive: true })
  for (const file of [
    'test.sh',
    'tool/cargoPathCheck.js',
    'tool/lib/cargoPathCheck.js'
  ])
    await copyFile(join(import.meta.dirname, '..', file), join(root, file))
  return (arg_li = [], pg_exit = 0, target = '') => {
    const { exitCode, stdout, stderr } = Bun.spawnSync(
      ['bash', './test.sh', ...arg_li],
      {
        cwd: root,
        env: {
          PATH: bin,
          CDPATH: join(temp, 'other'),
          ...(target && { CARGO_TARGET_DIR: target }),
          CARGO_NET_OFFLINE: 'true',
          PG_EXIT: String(pg_exit)
        }
      }
    )
    const token_li = stdout.toString().split('\0').slice(0, -1),
      dir_li = token_li
        .filter((path) => path.startsWith(root))
        .map((path) => path.slice(root.length + 1) || '.')
    return [exitCode, dir_li, token_li, stderr.toString()]
  }
}

test('default runs contracts and protocols without workerd or Git metadata', async () => {
  bridge()
  const run = await runner(),
    [code, dir_li, token_li] = run()
  expect(code).toBe(0)
  expect(dir_li).toEqual([
    '.',
    'db/pg',
    'db/valkey',
    'proto/s3',
    'proto/dns',
    'proto/mail'
  ])
  expect(token_li.filter((t) => t === '--workspace')).toHaveLength(6)
  expect(token_li.filter((t) => t === '--all-features')).toHaveLength(2)
})

test('root and module filters preserve argument boundaries and failures', async () => {
  const run = await runner(),
    arg_li = ['-p', 'package', '-E', 'test(foo) | test(bar)', '--', '--exact'],
    [code, dir_li, token_li] = run(arg_li)
  expect(code).toBe(0)
  expect(dir_li).toEqual(['.'])
  expect(token_li.slice(-arg_li.length)).toEqual(arg_li)
  const [status, selected, forwarded] = run(
    ['--module', 'db/pg', ...arg_li],
    37
  )
  expect(status).toBe(37)
  expect(selected).toEqual(['db/pg'])
  expect(forwarded.slice(-arg_li.length)).toEqual(arg_li)
  for (const target of ['missing', 'all', 'app\ndb/pg', '../anydb-other']) {
    const [failure, attempted] = run(['--module', target])
    expect(failure).toBe(2)
    expect(attempted).toEqual([])
  }
})

test('all registered workspaces run exactly once and app requires workerd', async () => {
  bridge()
  const run = await runner()
  for (const arg_li of [['--module', 'app'], ['--all-modules']]) {
    const [code, attempted, , err] = run(arg_li)
    expect(code).not.toBe(0)
    expect(attempted).toEqual([])
    expect(err).toContain('缺少独立 workerd')
  }
  put('worker/workerd/anydb/rs', '[package]\nname="anydb_worker_workerd"')
  const [code, dir_li] = run(['--all-modules'])
  expect(code).toBe(0)
  expect(dir_li).toEqual(['.', ...module_li])
})

test('PG native fixture receives a physical path even for sibling targets', async () => {
  const run = await runner()
  for (const target of ['../shared target', root + '/../shared target']) {
    const [code, , , stderr] = run(['--module', 'db/pg'], 0, target)
    expect(code).toBe(0)
    expect(stderr).toContain(await realpath(join(root, '../shared target')))
    expect(stderr).not.toContain('/../')
  }
})

test('CDPATH cannot redirect selected workspaces', async () => {
  await mkdir(join(temp, 'other/db/pg'), { recursive: true })
  const run = await runner()
  const [code, dirs] = run(['--module', 'db/pg'])
  expect(code).toBe(0)
  expect(dirs).toEqual(['db/pg'])
})

test('GV8_34: SKIP explicitly excludes sh even when materialized as a real directory', async () => {
  expect(SKIP.has('sh')).toBe(true)
  put('sh/init', '[workspace]\n[package]\nname = "sh_init"\n')
  put('sh/quality', '[workspace]\n[package]\nname = "quality_gate"\n')
  expect(await cargoPathCheck(root)).toEqual(['.', ...module_li])
})

test('GV8_34: enforces [lints] workspace = true with explicit pgext and workerd wasm exemptions', async () => {
  expect(LINTS_EXEMPT.has('plugin/pgext')).toBe(true)
  expect(
    LINTS_EXEMPT.has('worker/workerd/site/docs-site/content/examples/wasm')
  ).toBe(true)

  put(
    'alg/codec',
    '[workspace]\n[workspace.lints.rust]\nunsafe_op_in_unsafe_fn = "deny"\n'
  )
  await expect(cargoPathCheck(root)).rejects.toThrow(
    'alg/codec/num/Cargo.toml  缺少 [lints] workspace = true'
  )

  put('alg/codec/num', '[package]\nname = "wire"\n[lints]\nworkspace = true\n')
  put('plugin/pgext', '[workspace]\n[package]\nname = "anydb_pgext"\n')
  put(
    'worker/workerd/site/docs-site/content/examples/wasm',
    '[package]\nname = "wasm_example"\n'
  )
  expect(await cargoPathCheck(root, false, { checkLints: true })).toEqual([
    '.',
    ...module_li
  ])

  await expect(
    cargoPathCheck(root, false, { checkLints: true })
  ).resolves.toEqual(['.', ...module_li])
  put('hio/member', '[package]\nname = "hio_member"\n')
  await expect(
    cargoPathCheck(root, false, { checkLints: true })
  ).rejects.toThrow('hio/member/Cargo.toml  缺少 [lints] workspace = true')
})

test('GV8_34: local mode exempts missing workerd/anydb/rs member in worker/Cargo.toml', async () => {
  put('worker', '[workspace]\nmembers = ["workerd/anydb/rs"]\n')
  await expect(cargoPathCheck(root, false)).rejects.toThrow('缺少独立 workerd')
  expect(await cargoPathCheck(root, true)).toEqual(['.', ...module_li])
})
