import { afterEach, beforeEach, expect, test } from 'bun:test'
import { mkdirSync, writeFileSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import extScan, { dependencyText, reexportScan, verify } from './lib/extScan.js'

const write = (filePath, text) => {
  mkdirSync(dirname(filePath), { recursive: true })
  writeFileSync(filePath, text)
}

const RS = '../../../i18n/rs',
  HIO = 'hio',
  put = (dir, text) => write(resolve(root, dir, 'Cargo.toml'), text),
  pkg = (name) => '[package]\nname="' + name + '"\n'

let temp, root
beforeEach(async () => {
  temp = await mkdtemp(join(tmpdir(), 'ext scan '))
  root = join(temp, 'rs/any/anydb')
  put(RS, '[workspace]')
  put(RS + '/codec', pkg('ext-codec'))
  put(HIO, '[workspace]')
  put(HIO + '/kernel/buf', pkg('hio_buf'))
  put('.', '[workspace.dependencies]\nx={package="ext-codec",version="1"}')
})
afterEach(async () => {
  await rm(temp, { recursive: true })
})

test('nested workspaces own their aliases, including target and optional dependencies', async () => {
  put(
    'db/pg',
    '[workspace.dependencies]\nx={package="hio_buf",path="../../hio/kernel/buf"}'
  )
  put(
    'db/pg/net',
    pkg('net') + "[target.'cfg(unix)'.dev-dependencies]\nx.workspace=true"
  )
  put('app', pkg('app') + '[dependencies.x]\nworkspace=true\noptional=true')
  put('a/b/c', pkg('detached') + '[build-dependencies]\next-codec="2"')
  const row_li = await extScan(root, { externalRoot: RS })
  expect(row_li).toEqual([
    [
      'ext-codec',
      RS + '/codec',
      'Cargo.toml',
      'workspace.dependencies',
      'x',
      '1',
      'crates.io',
      false,
      'Cargo.toml'
    ],
    [
      'ext-codec',
      RS + '/codec',
      'a/b/c/Cargo.toml',
      'build-dependencies',
      'ext-codec',
      '2',
      'crates.io',
      false,
      'a/b/c/Cargo.toml'
    ],
    [
      'ext-codec',
      RS + '/codec',
      'app/Cargo.toml',
      'dependencies',
      'x',
      '1',
      'crates.io',
      true,
      'Cargo.toml'
    ],
    [
      'hio_buf',
      HIO + '/kernel/buf',
      'db/pg/Cargo.toml',
      'workspace.dependencies',
      'x',
      '*',
      'path',
      false,
      'db/pg/Cargo.toml'
    ],
    [
      'hio_buf',
      HIO + '/kernel/buf',
      'db/pg/net/Cargo.toml',
      'target.cfg(unix).dev-dependencies',
      'x',
      '*',
      'path',
      false,
      'db/pg/Cargo.toml'
    ]
  ])
  expect(await extScan(root, { externalRoot: RS })).toEqual(row_li)
})

test('只在外仓本地依赖行标出相对路径，区分同名线上引用和工作区继承', async () => {
  put('.', '[workspace.dependencies]\nhio_buf={path="' + HIO + '/kernel/buf"}')
  put(
    'app',
    pkg('app') +
      '[dependencies]\ncodec={package="ext-codec",version="1",path="../' +
      RS +
      '/codec"}\nhio_buf.workspace=true'
  )
  put('net', pkg('net') + '[dependencies]\next-codec="1"\nhio_buf="2"')
  expect(
    (await extScan(root, { externalRoot: RS })).map(dependencyText)
  ).toEqual([
    '  app/Cargo.toml  dependencies  codec 1 ⚠️ ' + RS + '/codec',
    '  net/Cargo.toml  dependencies  ext-codec 1 crates.io',
    '  Cargo.toml  workspace.dependencies  hio_buf * ⚠️ ' + HIO + '/kernel/buf',
    '  app/Cargo.toml  dependencies  hio_buf * ⚠️ ' + HIO + '/kernel/buf',
    '  net/Cargo.toml  dependencies  hio_buf 2 crates.io'
  ])
})

test('ignore build output, comments, unrelated sources and local homonyms', async () => {
  for (const dir of ['target', 'node_modules', '.git', '.codegraph', 'issue'])
    put(dir, 'broken')
  put(
    '.',
    pkg('app') +
      '[dependencies]\n# hio_buf="1"\next-codec={path="codec"}\nother="1"'
  )
  expect(await extScan(root, { externalRoot: RS })).toEqual([])
})

test('report invalid manifests and unresolved inheritance', async () => {
  put('app', '[broken')
  await expect(extScan(root, { externalRoot: RS })).rejects.toThrow(
    'app/Cargo.toml'
  )
  put('app', pkg('app') + '[dependencies]\nmissing.workspace=true')
  await expect(extScan(root, { externalRoot: RS })).rejects.toThrow('missing')
})

test('explicit workspace outside the parent chain supplies source and version', async () => {
  put(
    'pool',
    '[workspace.dependencies]\nx = { package="hio_buf", version="=1", registry="mirror" }'
  )
  put(
    'app',
    pkg('app') + 'workspace="../pool"\n[dependencies]\nx.workspace=true'
  )
  const hit = (await extScan(root, { externalRoot: RS })).filter(
    ([, , file]) => file === 'app/Cargo.toml'
  )
  expect(hit).toEqual([
    [
      'hio_buf',
      HIO + '/kernel/buf',
      'app/Cargo.toml',
      'dependencies',
      'x',
      '=1',
      'mirror',
      false,
      'pool/Cargo.toml'
    ]
  ])
})

test('reject incomplete or ambiguous provider catalogs', async () => {
  put(HIO + '/other', pkg('ext-codec'))
  await expect(extScan(root, { externalRoot: RS })).rejects.toThrow(
    '外部包重名 ext-codec'
  )
  await rm(resolve(root, HIO), { recursive: true })
  await expect(extScan(root, { externalRoot: RS })).rejects.toThrow(
    HIO + '/Cargo.toml'
  )
})

test('公开转导按消费包识别别名、目标依赖和跨行导入', async () => {
  put(
    '.',
    pkg('consumer') +
      '[dependencies]\nmy-codec = { package = "ext-codec", version = "1" }\n[target.unix.dependencies]\nhio_buf = "1"'
  )
  put('db/pg', pkg('pg') + '[dependencies]\nwire = "1"')
  write(
    join(root, 'src/lib.rs'),
    [
      'pub use local::Public;',
      'pub(crate) use my_codec::Private;',
      'pub use my_codec::Codec as Public;',
      '// pub use hio_buf::NotCode;',
      'pub use',
      '  ::hio_buf::{Buf, Read};',
      'pub type Codec = my_codec::Codec;',
      'pub type Result<T> =',
      '  ::hio_buf::Result<T>;',
      'pub(crate) type Private = my_codec::Codec;',
      'pub type Local<T> = crate::Result<T>;'
    ].join('\n')
  )
  write(
    join(root, 'db/pg/src/nested/mod.rs'),
    'pub use wire::*;\npub use my_codec::Local;'
  )
  const expected = [
    ['db/pg/src/nested/mod.rs', 1, 'wire'],
    ['src/lib.rs', 3, 'my_codec'],
    ['src/lib.rs', 5, 'hio_buf'],
    ['src/lib.rs', 7, 'my_codec'],
    ['src/lib.rs', 8, 'hio_buf']
  ]
  expect(await reexportScan(root)).toEqual(expected)
  expect(await reexportScan(root)).toEqual(expected)
})

test('公开类型允许默认参数和约束，跳过整段注释', async () => {
  put('.', pkg('consumer') + '[dependencies]\nwire = "1"')
  write(
    join(root, 'src/lib.rs'),
    [
      '/*',
      'pub type Old = wire::Old;',
      '*/',
      'pub type Result<T, E = Error> = wire::Result<T, E>;',
      'pub type Frame<T> where T: Read = wire::Frame<T>;',
      'pub use {wire::Write};'
    ].join('\n')
  )
  expect(await reexportScan(root)).toEqual(
    [4, 5, 6].map((line) => ['src/lib.rs', line, 'wire'])
  )
})

test('嵌套导入按路径起点识别依赖，忽略局部同名项、注释和字符串', async () => {
  put(
    '.',
    pkg('consumer') + '[dependencies]\nwire = "1"\nmy-codec = "1"\nother = "1"'
  )
  write(
    join(root, 'src/lib.rs'),
    [
      'pub use {local::{other::A, wire::B}, {::wire::C as D,',
      '  /* other::E,',
      '  */ r#my_codec::{F, G}}, wire as io};',
      'pub use crate::{other::Local, nested::{wire::More}};',
      'const DOC: &str = r#"',
      'pub use other::Fake;',
      '"#;',
      'pub /* API */ use other as api;'
    ].join('\n')
  )
  expect(await reexportScan(root)).toEqual([
    ['src/lib.rs', 1, 'wire'],
    ['src/lib.rs', 1, 'my_codec'],
    ['src/lib.rs', 8, 'other']
  ])
})

test('核对嵌套工作区、共享库、运行时适配器和遗漏的独立包', async () => {
  for (const [dir, name] of [
    [RS + '/codec', 'ext-codec'],
    [HIO + '/kernel/buf', 'hio_buf'],
    ['app', 'consumer'],
    ['alg/codec/local', 'local-codec'],
    ['hio/net/tcp', 'tcp'],
    ['worker/workerd/anydb/rs', 'runtime'],
    ['kv/shard', 'shard'],
    ['db/pg', 'pg']
  ]) {
    const packageText = pkg(name) + 'version="0.1.0"\nedition="2021"\n'
    put(
      dir,
      packageText +
        (name === 'consumer'
          ? '[target.unix.dev-dependencies]\ncodec={package="ext-codec",version="1"}'
          : name === 'shard' || name === 'runtime'
            ? '[dependencies]\nlocal-codec="1"'
            : name === 'pg'
              ? '[workspace]\n[dependencies]\nhio_buf={version="1",optional=true}'
              : '')
    )
    write(resolve(root, dir, 'src/lib.rs'), '')
  }
  put(RS, '[workspace]\nmembers=["codec"]')
  put(HIO, '[workspace]\nmembers=["kernel/buf"]\nexclude=["net"]')
  put('hio/net', '[workspace]\nmembers=["tcp"]')
  put('alg/codec', '[workspace]\nmembers=["local"]')
  put('kv', '[workspace]\nmembers=["shard"]')
  put('worker/workerd/samples/hello', 'invalid')
  put('worker/workerd/deps/rust', 'invalid')
  put(
    '.',
    '[workspace]\nmembers=["app"]\nexclude=["db/pg","standalone","kv","worker/workerd","alg","hio"]'
  )
  const row = await extScan(root, { externalRoot: RS })
  expect(
    row.filter(([name]) => name === 'local-codec').map((hit) => hit[2])
  ).toEqual(['kv/shard/Cargo.toml', 'worker/workerd/anydb/rs/Cargo.toml'])
  expect(await verify(root, { externalRoot: RS })).toEqual([])
  put('standalone', pkg('extra') + '[dependencies]\nhio_buf="1"')
  expect(await verify(root, { externalRoot: RS })).toEqual([
    [
      JSON.stringify([
        'hio_buf',
        HIO + '/kernel/buf',
        'standalone/Cargo.toml',
        'dependencies',
        'hio_buf',
        false
      ]),
      1
    ]
  ])
})

test('同一清单经父工作区路径依赖和子工作区登记时只核对一次', async () => {
  for (const [dir, name] of [
    [RS + '/codec', 'ext-codec'],
    ['hio/kernel/buf', 'hio_buf'],
    ['hio/net/tcp', 'tcp']
  ]) {
    put(
      dir,
      pkg(name) +
        'version="0.1.0"\nedition="2021"\n' +
        (name === 'tcp' ? '[dependencies]\next-codec="1"' : '')
    )
    write(resolve(root, dir, 'src/lib.rs'), '')
  }
  put(RS, '[workspace]\nmembers=["codec"]')
  put(
    'hio',
    '[workspace]\nmembers=["kernel/buf"]\n[package]\nname="hio"\nversion="0.1.0"\n[dependencies]\ntcp={path="net/tcp"}'
  )
  write(resolve(root, 'hio/src/lib.rs'), '')
  put('hio/net', '[workspace]\nmembers=["tcp"]')
  put('.', '[workspace]\nexclude=["hio"]')
  expect(await verify(root, { externalRoot: RS })).toEqual([])
})

test('CG1_04: extScan and reexportScan run offline without ../../../i18n/rs or node_modules', async () => {
  await rm(resolve(root, RS), { recursive: true, force: true })
  put('app', pkg('app') + '[dependencies]\nhio_buf = "1"\n')
  write(join(root, 'app/src/lib.rs'), 'pub use hio_buf::Buf;\n')
  const rows = await extScan(root)
  expect(rows).toEqual([
    [
      'hio_buf',
      'hio/kernel/buf',
      'app/Cargo.toml',
      'dependencies',
      'hio_buf',
      '1',
      'crates.io',
      false,
      'app/Cargo.toml'
    ]
  ])
  expect(await reexportScan(root)).toEqual([['app/src/lib.rs', 1, 'hio_buf']])
})

test('CG1_04: verify --no-cargo checks workspace members without spawning cargo and CLI flags work offline', async () => {
  await rm(resolve(root, RS), { recursive: true, force: true })
  put('.', '[workspace]\nmembers=["app"]\nexclude=["standalone","hio"]')
  put(HIO, '[workspace]\nmembers=["kernel/buf"]')
  put('app', pkg('app') + '[dependencies]\nhio_buf = "1"\n')
  write(join(root, 'app/src/lib.rs'), 'pub use hio_buf::Buf;\n')

  expect(await verify(root, { noCargo: true })).toEqual([])

  put('standalone', pkg('extra') + '[dependencies]\nhio_buf = "1"\n')
  expect(await verify(root, { noCargo: true })).toEqual([
    [
      JSON.stringify([
        'hio_buf',
        HIO + '/kernel/buf',
        'standalone/Cargo.toml',
        'dependencies',
        'hio_buf',
        false
      ]),
      1
    ]
  ])

  const cliPath = resolve(import.meta.dirname, 'extScan.js')
  const helpRun = Bun.spawnSync([process.execPath, cliPath, '--help'], {
    stdout: 'pipe',
    stderr: 'pipe'
  })
  expect(helpRun.exitCode).toBe(0)
  expect(helpRun.stdout.toString()).toContain('--no-cargo')

  const reexportRun = Bun.spawnSync([process.execPath, cliPath, '--reexports'], {
    cwd: resolve(import.meta.dirname, '..'),
    stdout: 'pipe',
    stderr: 'pipe'
  })
  expect([0, 1]).toContain(reexportRun.exitCode)
})

test('CG1_04: tomlPackages handles ./ exclude, directory prefix exclude, and path-referenced excluded crates', async () => {
  await rm(resolve(root, RS), { recursive: true, force: true })
  put(HIO, '[workspace]\nmembers=["kernel/buf"]')

  // Case 1: ./ prefix in exclude excludes ./excluded_app even when members=["*"]
  put(
    '.',
    '[workspace]\nmembers=["*"]\nexclude=["./excluded_app","hio"]'
  )
  put('app', pkg('app') + '[dependencies]\nhio_buf = "1"\n')
  put('excluded_app', pkg('excluded_app') + '[dependencies]\nhio_buf = "1"\n')
  const res1 = await verify(root, { noCargo: true })
  expect(res1).toEqual([
    [
      JSON.stringify([
        'hio_buf',
        HIO + '/kernel/buf',
        'excluded_app/Cargo.toml',
        'dependencies',
        'hio_buf',
        false
      ]),
      1
    ]
  ])

  // Case 2: directory prefix sub/ excludes nested members under sub/
  await rm(resolve(root, 'excluded_app'), { recursive: true, force: true })
  put('.', '[workspace]\nmembers=["app","sub/*"]\nexclude=["sub/","hio"]')
  put('sub/orphan', pkg('sub_orphan') + '[dependencies]\nhio_buf = "1"\n')
  const res2 = await verify(root, { noCargo: true })
  expect(res2).toEqual([
    [
      JSON.stringify([
        'hio_buf',
        HIO + '/kernel/buf',
        'sub/orphan/Cargo.toml',
        'dependencies',
        'hio_buf',
        false
      ]),
      1
    ]
  ])

  // Case 3: workspace member path-depends on an excluded crate -> must NOT pull excluded crate into workspace
  await rm(resolve(root, 'sub'), { recursive: true, force: true })
  put('.', '[workspace]\nmembers=["app"]\nexclude=["orphan_dep","hio"]')
  put(
    'app',
    pkg('app') +
      '[dependencies]\nhio_buf = "1"\norphan_dep = { path = "../orphan_dep" }\n'
  )
  put('orphan_dep', pkg('orphan_dep') + '[dependencies]\nhio_buf = "1"\n')
  const res3 = await verify(root, { noCargo: true })
  expect(res3).toEqual([
    [
      JSON.stringify([
        'hio_buf',
        HIO + '/kernel/buf',
        'orphan_dep/Cargo.toml',
        'dependencies',
        'hio_buf',
        false
      ]),
      1
    ]
  ])
})
