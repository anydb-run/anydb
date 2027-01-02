import { afterEach, beforeEach, expect, test } from 'bun:test'
import {
  copyFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  rmSync,
  symlinkSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'

let temp, root
const MANIFEST =
    '[workspace]\nmembers = []\nexclude = ["alg", "hio", "worker"]\n' +
    '[workspace.package]\nversion = "0.3.0"\nedition = "2024"\n[workspace.lints.rust]\nunused = "deny"\n',
  MODULE =
    '[workspace]\nmembers = [\n  "core", # keep this comment\n]\n' +
    '[workspace.package]\nedition = "2024"\nlicense = "MIT"\n',
  HELPER =
    'export const buildBadgeLine = (repo, path) => repo + "/" + path, ' +
    'buildLangBar = () => "nav", updateMdt = (text, badge) => badge + "\\n" + text',
  put = (path, text) => {
    const file = join(root, path)
    mkdirSync(dirname(file), { recursive: true })
    writeFileSync(file, text)
  },
  read = (path) => readFileSync(join(root, path), 'utf8'),
  spec = (path) => Bun.TOML.parse(read(path)),
  run = (...arg_li) => {
    const result = Bun.spawnSync(
      [process.execPath, '--no-env-file', '--no-install', 'new.js', ...arg_li],
      { cwd: root }
    )
    return [result.exitCode, result.stderr.toString()]
  },
  snapshot = (dir = temp) =>
    readdirSync(dir)
      .sort()
      .map((name) => {
        const file = join(dir, name),
          stat = lstatSync(file)
        if (stat.isDirectory()) return [name, snapshot(file)]
        return [
          name,
          stat.isSymbolicLink()
            ? readlinkSync(file)
            : readFileSync(file, 'utf8')
        ]
      }),
  reject = (...arg_li) => {
    const old = snapshot(),
      [code, err] = run(...arg_li)
    expect(code).toBe(1)
    expect(err.length).toBeGreaterThan(0)
    expect(snapshot()).toEqual(old)
    return err
  }

beforeEach(() => {
  temp = mkdtempSync(join(tmpdir(), 'anydb-new-'))
  root = join(temp, 'anydb')
  mkdirSync(root)
  copyFileSync(resolve(import.meta.dirname, '../new.js'), join(root, 'new.js'))
  put('tool/readme.js', HELPER)
  put('conf/tmpl/src/lib.rs', 'pub mod sub;')
  put('conf/tmpl/src/sub/mod.rs', '// module')
  put('conf/modules.js', "export default ['hio', 'hio/net', 'worker']")
  put('Cargo.toml', MANIFEST)
  put('hio/Cargo.toml', '[workspace]\nmembers = []\n')
  put('hio/net/Cargo.toml', MODULE)
  put('hio/net/core/Cargo.toml', '[package]\nname = "existing"\n')
  put('worker/Cargo.toml', '[workspace]\nmembers = []\nexclude = ["workerd"]\n')
})
afterEach(() => rmSync(temp, { recursive: true, force: true }))

test('root registration preserves workspace metadata, template and existing documentation', () => {
  put('../doc/anydb/spi/demo/i18n/zh/README.md', 'keep')
  expect(run('spi/demo')).toEqual([0, ''])
  const { workspace } = spec('Cargo.toml'),
    pkg = spec('spi/demo/Cargo.toml')
  expect(workspace.members).toEqual(['spi/demo'])
  expect(workspace.dependencies.anydb_spi_demo).toEqual({
    path: 'spi/demo',
    version: '0.3.0'
  })
  expect(pkg.package.version.workspace).toBe(true)
  expect(pkg.lints.workspace).toBe(true)
  expect(read('spi/demo/src/sub/mod.rs')).toBe('// module')
  expect(read('spi/demo/i18n/zh/README.md')).toBe('keep')
  expect(read('spi/demo/README.mdt')).toContain('anydb/spi/demo')
  expect(read('spi/demo/tests/main.rs')).toContain('fn smoke()')
  reject('spi/demo')
  reject('other', 'anydb_spi_demo')
})

test('deepest workspace owns relative paths and inherits only available fields', () => {
  expect(run('hio/net/new_pkg', 'example')).toEqual([0, ''])
  const ws = spec('hio/net/Cargo.toml').workspace,
    pkg = spec('hio/net/new_pkg/Cargo.toml')
  expect(read('Cargo.toml')).toBe(MANIFEST)
  expect(read('hio/Cargo.toml')).toBe('[workspace]\nmembers = []\n')
  expect(read('hio/net/Cargo.toml')).toContain('# keep this comment')
  expect(ws.members).toEqual(['new_pkg', 'core'])
  expect(ws.dependencies.example).toEqual({ path: 'new_pkg', version: '0.1.0' })
  expect(pkg.package.version).toBe('0.1.0')
  expect(pkg.package.edition.workspace).toBe(true)
  expect(pkg.package.homepage).toBeUndefined()
  expect(pkg.lints).toBeUndefined()
  expect(read('../doc/anydb/hio/net/new_pkg/i18n/zh/README.md')).toBe(
    '# example\n'
  )
  expect(read('hio/net/new_pkg/i18n/zh/README.md')).toBe('# example\n')
})

test('invalid paths, nested repositories, unregistered workspaces and links are rejected', () => {
  put('other/Cargo.toml', '[workspace]\nmembers = []')
  put('nested/.git', 'gitdir: elsewhere')
  put('existing_dir/old', 'preserve')
  symlinkSync(temp, join(root, 'escape'))
  symlinkSync('missing', join(root, 'dangling'))
  for (const path of [
    '../escape',
    '/absolute',
    'x/../z',
    'x/./y',
    'issue/todo',
    'nested/pkg',
    'escape/pkg',
    'dangling',
    'other/pkg',
    'existing_dir',
    'alg/other',
    'worker/workerd/new'
  ])
    reject(path)
  put('hio/.git/config', 'nested repo')
  reject('hio/net/new_pkg')
})

test('document and template links, missing template and failed writes cannot leave partial files', () => {
  symlinkSync(root, join(temp, 'doc'))
  reject('new/pkg')
  rmSync(join(temp, 'doc'))
  put('../doc/anydb/other.txt', 'preserve')
  symlinkSync(temp, join(temp, 'doc/anydb/new'))
  reject('new/pkg')
  symlinkSync('missing', join(root, 'conf/tmpl/src/link'))
  reject('another/pkg')
  rmSync(join(root, 'conf/tmpl/src/link'))
  put(
    'tool/readme.js',
    'export const buildBadgeLine = () => "", buildLangBar = () => "", updateMdt = () => undefined'
  )
  reject('another/pkg')
  put('tool/readme.js', HELPER)
  expect(run('another/pkg')).toEqual([0, ''])
  rmSync(join(root, 'conf/tmpl/src/lib.rs'))
  reject('again')
})

test('conflicting identities, invalid manifests and existing pending files never create output', () => {
  reject('new', 'existing')
  reject('new', 'x"')
  for (const body of [
    '[workspace]\nmembers = [',
    '[workspace]\nmembers = "invalid"',
    '[workspace]\nmembers = ["new"]',
    '[workspace]\nmembers = ["bad", "bad"]',
    MANIFEST + '[workspace.dependencies.anydb_new]\npath = "different"',
    MANIFEST + '[workspace.dependencies.alias]\npath = "new"',
    MANIFEST + '[workspace.dependencies.anydb_new]\nversion = "9"'
  ]) {
    put('Cargo.toml', body)
    reject('new')
  }
  put('Cargo.toml', MANIFEST)
  put('Cargo.toml.new', 'owned by a different process')
  reject('new')
  expect(existsSync(join(root, 'new'))).toBe(false)
})

test('registration rejects symlinked manifest and template parent or untrusted module boundary', () => {
  put('../shadow/src/lib.rs', '// outside')
  rmSync(join(root, 'conf/tmpl'), { recursive: true })
  symlinkSync(join(temp, 'shadow'), join(root, 'conf/tmpl'))
  reject('another')
  rmSync(join(root, 'conf/tmpl'))
  put('conf/tmpl/src/lib.rs', '// restored')
  put('../shadow/Cargo.toml', MANIFEST)
  rmSync(join(root, 'Cargo.toml'))
  symlinkSync(join(temp, 'shadow/Cargo.toml'), join(root, 'Cargo.toml'))
  reject('other')
  rmSync(join(root, 'Cargo.toml'))
  put('Cargo.toml', MANIFEST)
  put('conf/modules.js', "export default ['hio', 'hio', 'worker']")
  reject('other')
  put('conf/modules.js', "export default ['hio', 'worker']")
  reject('hio/net/extra')
})
