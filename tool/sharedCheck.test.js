import { afterEach, beforeEach, expect, test } from 'bun:test'
import {
  chmod,
  copyFile,
  mkdir,
  mkdtemp,
  realpath,
  rm,
  symlink,
  writeFile
} from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import sharedCheck from './lib/sharedCheck.js'

const MODULE_LI = ['alg/cache', 'app', 'hio', 'hio/core'],
  SOURCE_LI = [
    ['alg/cache', '1'.repeat(40)],
    ['hio', '2'.repeat(40)],
    ['hio/core', '3'.repeat(40)]
  ],
  blob = (text) =>
    new Bun.CryptoHasher('sha1')
      .update('blob ' + Buffer.byteLength(text) + '\0' + text)
      .digest('hex'),
  row = (name, value, mode = '100644') =>
    mode + ' blob ' + blob(value) + '\t' + name + '\0',
  PATCH_LI = [
    ['alg/cache/Cargo.lock', '', blob('local lock'), '锁定依赖'],
    ['hio/.gitignore', blob('/core/\n'), blob('/target/\n'), '包含嵌套模块']
  ]

let root, external, tree, head, extra, staged, ancestor, dirty
const put = async (name, text) => {
    const path = join(root, name)
    await mkdir(dirname(path), { recursive: true })
    await writeFile(path, Buffer.from(text))
  },
  // Supply only read operations. These fixtures require no real Git repository.
  read = (cwd, cmd, ...arg_li) => {
    const [first, second] = arg_li
    if (cmd === 'rev-parse') {
      if (first === '--show-toplevel') return cwd
      if (first === 'HEAD')
        return SOURCE_LI.find(
          ([name]) => cwd === join(root, 'release', name)
        )[1]
    }
    if (cmd === 'status') return dirty
    if (cmd === 'merge-base') {
      if (!ancestor) throw new Error('missing ancestor')
      return ''
    }
    if (cmd === 'cat-file') {
      const [name] = SOURCE_LI.find(([, tip]) => second === tip + ':Cargo.toml')
      return (
        '[workspace.package]\nrepository = "https://atomgit.com/anydb/' +
        name.replaceAll('/', '-') +
        '"'
      )
    }
    if (cmd === 'ls-tree' && first === '-rz')
      return second === 'HEAD' ? head : tree.get(second)
    if (cmd === 'ls-files') return extra
    if (cmd === 'diff' && first === '--cached') return staged
    throw new Error('unexpected command ' + cmd)
  },
  check = (
    worktree = false,
    patch_li = PATCH_LI,
    source_root = '',
    link_li = []
  ) =>
    sharedCheck(
      root,
      MODULE_LI,
      SOURCE_LI,
      patch_li,
      worktree,
      source_root,
      read,
      link_li
    )

beforeEach(async () => {
  root = await realpath(await mkdtemp(join(tmpdir(), 'shared-')))
  external = await realpath(await mkdtemp(join(tmpdir(), 'shared-ext-')))
  tree = new Map()
  head = ''
  extra = ''
  staged = ''
  dirty = ''
  ancestor = true
  for (const [name, tip] of SOURCE_LI) {
    await mkdir(join(root, 'release', name), { recursive: true })
    const manifest = read(root, 'cat-file', 'blob', tip + ':Cargo.toml')
    await put(name + '/Cargo.toml', manifest)
    tree.set(tip, row('Cargo.toml', manifest))
    head += row(name + '/Cargo.toml', manifest)
  }
  const [, hio] = SOURCE_LI[1],
    [, core] = SOURCE_LI[2]
  tree.set(
    hio,
    tree.get(hio) +
      row('.gitignore', '/core/\n') +
      row('skill/test.md', '../sh/test.md', '120000')
  )
  tree.set(
    core,
    tree.get(core) +
      row('Cargo.lock', 'original lock') +
      row('test.sh', 'test', '100755')
  )
  head +=
    row('hio/.gitignore', '/target/\n') +
    row('hio/skill/test.md', '../sh/test.md', '120000') +
    row('hio/core/Cargo.lock', 'original lock') +
    row('hio/core/test.sh', 'test', '100755') +
    row('alg/cache/Cargo.lock', 'local lock')
  await put('hio/.gitignore', '/target/\n')
  await put('alg/cache/Cargo.lock', 'local lock')
  await put('hio/core/Cargo.lock', 'original lock')
  await put('hio/core/test.sh', 'test')
  await chmod(join(root, 'hio/core/test.sh'), 0o755)
  await mkdir(join(root, 'hio/skill'))
  await symlink('../sh/test.md', join(root, 'hio/skill/test.md'))
})
afterEach(async () => {
  await rm(root, { recursive: true })
  await rm(external, { recursive: true })
})

test('independent histories, nested snapshots, modes and unresolved relative links match', () => {
  expect(check(false, PATCH_LI, join(root, 'release'))).toBe(8)
})

test('a parent cannot own files from a nested workspace', () => {
  const [, tip] = SOURCE_LI[1]
  tree.set(tip, tree.get(tip) + row('core/file', 'unexpected'))
  expect(() => check()).toThrow('核对来源')
})

test('a stale patch or a conflicting second patch cannot waive drift', () => {
  const [path, before, after, reason] = PATCH_LI[1]
  expect(() => check(false, [[path, blob('old'), after, reason]])).toThrow(
    '已过期'
  )
  expect(() => check(false, [[path, before, before, reason]])).toThrow('已过期')
  expect(() => check(false, [...PATCH_LI, PATCH_LI[1]])).toThrow('已过期')
  expect(() => check(false, [['hio/Cargo.toml', '', after, reason]])).toThrow(
    '已过期'
  )
})

test('unregistered additions and index-only changes are detected', () => {
  extra = 'hio/core/src/extra.rs\0'
  expect(() => check()).toThrow('未登记')
  extra = ''
  staged = 'alg/cache/Cargo.toml'
  expect(() => check()).toThrow('暂存')
})

for (const file of [
  'alg/cache/Cargo.lock',
  'hio/core/Cargo.lock',
  'hio/.gitignore',
  'hio/Cargo.toml'
]) {
  test('check the exact contents of ' + file, async () => {
    await put(file, 'changed')
    expect(() => check()).toThrow(file)
  })
}

test('executable bits and link destinations participate in file identity', async () => {
  await chmod(join(root, 'hio/core/test.sh'), 0o644)
  expect(() => check()).toThrow('hio/core/test.sh')
  await chmod(join(root, 'hio/core/test.sh'), 0o755)
  const link = join(root, 'hio/skill/test.md')
  await rm(link)
  await symlink('../sh/new.md', link)
  expect(() => check()).toThrow('hio/skill/test.md')
})

test('a missing tracked file is not hidden by ignored lock patterns', async () => {
  await rm(join(root, 'alg/cache/Cargo.lock'))
  expect(() => check()).toThrow('缺失')
})

test('worktree mode does not claim a pending import is already in HEAD', () => {
  ancestor = false
  expect(() => check()).toThrow('历史')
  ancestor = true
  head = ''
  expect(() => check()).toThrow('主仓提交')
  expect(check(true)).toBe(8)
})

test('an accidentally nested checkout is rejected', async () => {
  await put('hio/core/.git', 'not a snapshot')
  expect(() => check()).toThrow('独立检出')
})

test('a dirty release source is distinct from snapshot drift', () => {
  dirty = ' M source.rs\0'
  expect(() => check(false, PATCH_LI, join(root, 'release'))).toThrow(
    '发布仓工作区有改动'
  )
  expect(check()).toBe(8)
})

test('declared i18n directory link passes offline with existing or missing external target', async () => {
  const [, hio] = SOURCE_LI[1]
  tree.set(hio, tree.get(hio) + row('i18n/zh/README.md', 'old doc'))
  const existingTarget = join(external, 'existing-doc'),
    missingTarget = join(external, 'missing-doc')
  await mkdir(join(existingTarget, 'zh'), { recursive: true })
  await writeFile(join(existingTarget, 'zh/README.md'), 'different external doc')

  for (const target of [existingTarget, missingTarget]) {
    const baseHead = head
    head = baseHead + row('hio/i18n', target, '120000')
    await rm(join(root, 'hio/i18n'), { recursive: true, force: true })
    await symlink(target, join(root, 'hio/i18n'))
    const link_li = [['hio/i18n', '120000', blob(target), '文档迁移到独立仓']]
    expect(check(false, PATCH_LI, '', link_li)).toBe(9)
    expect(check(true, PATCH_LI, '', link_li)).toBe(9)
    head = baseHead
  }
})

test('exact link declarations do not exclude real i18n source or skill markdown files', async () => {
  const [, hio] = SOURCE_LI[1],
    target = join(external, 'missing-doc')
  tree.set(
    hio,
    tree.get(hio) +
      row('i18n/zh/README.md', 'old doc') +
      row('src/i18n/mod.rs', 'pub fn greet() {}') +
      row('skill/bench.md', '# bench')
  )
  head +=
    row('hio/i18n', target, '120000') +
    row('hio/src/i18n/mod.rs', 'pub fn greet() {}') +
    row('hio/skill/bench.md', '# bench')
  await symlink(target, join(root, 'hio/i18n'))
  await put('hio/src/i18n/mod.rs', 'pub fn greet() {}')
  await put('hio/skill/bench.md', '# bench')
  const link_li = [['hio/i18n', '120000', blob(target), '文档迁移到独立仓']]
  expect(check(false, PATCH_LI, '', link_li)).toBe(11)

  await put('hio/src/i18n/mod.rs', 'tampered')
  expect(() => check(false, PATCH_LI, '', link_li)).toThrow(
    'hio/src/i18n/mod.rs'
  )
  await put('hio/src/i18n/mod.rs', 'pub fn greet() {}')

  await put('hio/skill/bench.md', 'tampered')
  expect(() => check(false, PATCH_LI, '', link_li)).toThrow(
    'hio/skill/bench.md'
  )
})

test('undeclared directory replacement fails whether external target exists or not', async () => {
  const [, hio] = SOURCE_LI[1]
  tree.set(hio, tree.get(hio) + row('i18n/zh/README.md', 'old doc'))
  head += row('hio/i18n/zh/README.md', 'old doc')
  const existingTarget = join(external, 'existing-doc'),
    missingTarget = join(external, 'missing-doc')
  await mkdir(join(existingTarget, 'zh'), { recursive: true })
  await writeFile(join(existingTarget, 'zh/README.md'), 'old doc')

  await symlink(existingTarget, join(root, 'hio/i18n'))
  expect(() => check()).toThrow('快照目录被替换')

  await rm(join(root, 'hio/i18n'))
  await symlink(missingTarget, join(root, 'hio/i18n'))
  expect(() => check()).toThrow('快照目录被替换')
})

test('tampered declared links and invalid or stale link declarations fail', async () => {
  const [, hio] = SOURCE_LI[1],
    target = join(external, 'doc-target'),
    wrong = join(external, 'doc-wrong')
  tree.set(hio, tree.get(hio) + row('i18n/zh/README.md', 'old doc'))
  const link_li = [['hio/i18n', '120000', blob(target), '文档迁移到独立仓']]
  head += row('hio/i18n', target, '120000')
  await symlink(wrong, join(root, 'hio/i18n'))
  expect(() => check(false, PATCH_LI, '', link_li)).toThrow('hio/i18n')

  await rm(join(root, 'hio/i18n'))
  await symlink(target, join(root, 'hio/i18n'))
  expect(check(false, PATCH_LI, '', link_li)).toBe(9)

  // Stale declarations: no child files replaced, or matches existing symlink.
  expect(() =>
    check(false, PATCH_LI, '', [['hio/absent', '120000', blob(target), '过期']])
  ).toThrow('已过期')
  expect(() =>
    check(false, PATCH_LI, '', [
      ['hio/skill/test.md', '120000', blob('../sh/test.md'), '与原条目一致']
    ])
  ).toThrow('已过期')
  expect(() =>
    check(false, PATCH_LI, '', [
      ['hio/.gitignore', '120000', blob(target), '普通文件']
    ])
  ).toThrow('已过期')

  // Invalid declarations.
  for (const bad of [
    ['hio/i18n', '100644', blob(target), '错误模式'],
    ['hio/i18n', '120000', 'not-a-sha1', '错误哈希'],
    ['hio/i18n', '120000', blob(target), '   '],
    ['hio/../app/i18n', '120000', blob(target), '越界路径'],
    ['hio/i18n/', '120000', blob(target), '尾斜杠'],
    ['app/i18n', '120000', blob(target), '非共享库'],
    ['hio/core', '120000', blob(target), '覆盖嵌套库']
  ])
    expect(() => check(false, PATCH_LI, '', [bad])).toThrow('无效')

  // Duplicate and nested conflicts.
  expect(() => check(false, PATCH_LI, '', [link_li[0], link_li[0]])).toThrow(
    '无效'
  )
  expect(() =>
    check(false, PATCH_LI, '', [
      link_li[0],
      ['hio/i18n/zh', '120000', blob(target), '嵌套子项']
    ])
  ).toThrow('无效')
  expect(() =>
    check(false, PATCH_LI, '', [
      ['hio/i18n/zh', '120000', blob(target), '嵌套子项'],
      link_li[0]
    ])
  ).toThrow('无效')

  // Patch overlapping a declared link directory is rejected.
  expect(() =>
    check(
      false,
      [...PATCH_LI, ['hio/i18n/zh/README.md', blob('old doc'), blob('new'), '冲突']],
      '',
      link_li
    )
  ).toThrow('无效或已过期')
})

test('CLI forwards optional LINK_LI and defaults to [] when conf omits it', async () => {
  const cliRoot = await realpath(await mkdtemp(join(tmpdir(), 'shared-cli-')))
  const runCli = async (sharedSource, arg_li = []) => {
    await writeFile(join(cliRoot, 'conf/shared.js'), sharedSource)
    const proc = Bun.spawnSync(
      [process.execPath, join(cliRoot, 'tool/sharedCheck.js'), ...arg_li],
      { stdout: 'pipe', stderr: 'pipe' }
    )
    return {
      code: proc.exitCode,
      stdout: proc.stdout.toString().trim().split('\n'),
      stderr: proc.stderr.toString().trim()
    }
  }
  try {
    await mkdir(join(cliRoot, 'conf'), { recursive: true })
    await mkdir(join(cliRoot, 'tool/lib'), { recursive: true })
    await copyFile(
      join(import.meta.dirname, 'sharedCheck.js'),
      join(cliRoot, 'tool/sharedCheck.js')
    )
    await writeFile(
      join(cliRoot, 'conf/modules.js'),
      `export default ${JSON.stringify(MODULE_LI)}\n`
    )
    await writeFile(
      join(cliRoot, 'tool/lib/sharedCheck.js'),
      `export default (...arg_li) => {
  console.log(JSON.stringify({
    count: arg_li.length,
    base: arg_li[0],
    module_li: arg_li[1],
    source_li: arg_li[2],
    patch_li: arg_li[3],
    worktree: arg_li[4],
    source_root: arg_li[5],
    readIsUndefined: arg_li[6] === undefined,
    link_li: arg_li[7]
  }))
  return 8
}
`
    )

    const omitted = await runCli(
      `export const SOURCE_LI = ${JSON.stringify(SOURCE_LI)}\nexport const PATCH_LI = ${JSON.stringify(PATCH_LI)}\n`
    )
    expect(omitted.code).toBe(0)
    expect(omitted.stderr).toBe('')
    expect(JSON.parse(omitted.stdout[0])).toEqual({
      count: 8,
      base: cliRoot,
      module_li: MODULE_LI,
      source_li: SOURCE_LI,
      patch_li: PATCH_LI,
      worktree: false,
      source_root: '',
      readIsUndefined: true,
      link_li: []
    })
    expect(omitted.stdout[1]).not.toContain('处已登记链接迁移')

    const link_li = [['hio/i18n', '120000', blob('/ext/doc'), '文档迁移']],
      provided = await runCli(
        `export const SOURCE_LI = ${JSON.stringify(SOURCE_LI)}\nexport const PATCH_LI = ${JSON.stringify(PATCH_LI)}\nexport const LINK_LI = ${JSON.stringify(link_li)}\n`,
        ['--worktree', '--source-root', '/tmp/rel']
      )
    expect(provided.code).toBe(0)
    expect(provided.stderr).toBe('')
    expect(JSON.parse(provided.stdout[0])).toEqual({
      count: 8,
      base: cliRoot,
      module_li: MODULE_LI,
      source_li: SOURCE_LI,
      patch_li: PATCH_LI,
      worktree: true,
      source_root: '/tmp/rel',
      readIsUndefined: true,
      link_li
    })
    expect(provided.stdout[1]).toContain('1 处已登记链接迁移')
  } finally {
    await rm(cliRoot, { recursive: true, force: true })
  }
})
