// Compare file names, executable bits, symlink contents and Git blob identities.
// No index refresh, network fallback, clean filters or Git object writes.
import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { lstatSync, readFileSync, readlinkSync, realpathSync } from 'node:fs'
import { join } from 'node:path'

const ID = /^[0-9a-f]{40}$/,
  PATH_LI = ['--', 'alg', 'hio'],
  git = (root, ...arg_li) =>
    execFileSync(
      'git',
      [
        '--no-optional-locks',
        '--no-replace-objects',
        '--literal-pathspecs',
        '-c',
        'core.fsmonitor=false',
        '-C',
        root,
        ...arg_li
      ],
      {
        maxBuffer: 32 * 1024 * 1024,
        encoding: 'utf8',
        env: {
          ...process.env,
          GIT_NO_LAZY_FETCH: '1',
          GIT_ALLOW_PROTOCOL: '',
          GIT_TERMINAL_PROMPT: '0'
        }
      }
    ),
  split = (text) => text.split('\0').filter(Boolean),
  safe = (path) =>
    !path
      .split('/')
      .some(
        (part) => !part || part === '.' || part === '..' || part === '.git'
      ),
  treeRead = (text, prefix = '') => {
    const tree = new Map()
    for (const line of split(text)) {
      const tab = line.indexOf('\t'),
        path = prefix + line.slice(tab + 1),
        [mode, type, oid] = line.slice(0, tab).split(' ')
      if (type !== 'blob' || !safe(path) || tree.has(path))
        throw new Error('无效的快照文件  ' + path)
      tree.set(path, mode + ' ' + oid)
    }
    return tree
  },
  owner = (name_li, path) =>
    name_li.findLast((name) => path.startsWith(name + '/')),
  expectedTree = (
    root,
    module_li,
    source_li,
    patch_li,
    worktree,
    read,
    link_li = []
  ) => {
    const tree = new Map(),
      name_li = module_li.filter(
        (name) =>
          name.startsWith('alg/') || name === 'hio' || name.startsWith('hio/')
      )
    if (!name_li.length || name_li.length !== source_li.length)
      throw new Error('共享库清单与模块登记不一致')
    for (const [i, [name, tip]] of source_li.entries()) {
      if (
        !safe(name) ||
        name_li[i] !== name ||
        !ID.test(tip) ||
        (i && name_li[i - 1] >= name)
      )
        throw new Error('共享库登记错误  ' + name)
      if (lstatSync(join(root, name, '.git'), { throwIfNoEntry: false }))
        throw new Error('主仓快照中存在独立检出  ' + name)
      try {
        if (!worktree) read(root, 'merge-base', '--is-ancestor', tip, 'HEAD')
        const spec = Bun.TOML.parse(
          read(root, 'cat-file', 'blob', tip + ':Cargo.toml')
        )
        if (
          spec.workspace?.package?.repository !==
          'https://atomgit.com/anydb/' + name.replaceAll('/', '-')
        )
          throw new Error('发布仓地址不匹配')
        const files = treeRead(read(root, 'ls-tree', '-rz', tip), name + '/')
        for (const [path, value] of files) {
          if (owner(name_li, path) !== name || tree.has(path))
            throw new Error('嵌套库路径冲突  ' + path)
          tree.set(path, value)
        }
      } catch (cause) {
        throw new Error('核对来源提交和历史失败  ' + name + '  ' + tip, {
          cause
        })
      }
    }
    const seenLink = new Set()
    for (const [path, mode, oid, reason] of link_li) {
      const prefix = typeof path === 'string' ? path + '/' : ''
      if (
        typeof path !== 'string' ||
        !safe(path) ||
        !owner(name_li, path) ||
        name_li.some((name) => name === path || name.startsWith(prefix)) ||
        seenLink.has(path) ||
        [...seenLink].some(
          (prev) => path.startsWith(prev + '/') || prev.startsWith(prefix)
        ) ||
        mode !== '120000' ||
        typeof oid !== 'string' ||
        !ID.test(oid) ||
        typeof reason !== 'string' ||
        !reason.trim()
      )
        throw new Error('无效的链接迁移记录  ' + path)
      const expected = mode + ' ' + oid,
        child_li = [...tree.keys()].filter((item) => item.startsWith(prefix))
      if (!child_li.length || tree.get(path) === expected)
        throw new Error('已过期的链接迁移记录  ' + path)
      for (const item of child_li) tree.delete(item)
      seenLink.add(path)
      tree.set(path, expected)
    }
    const seen = new Set()
    for (const [path, before, after, reason] of patch_li) {
      const [mode, original] = tree.get(path)?.split(' ') ?? ['100644', '']
      if (
        !safe(path) ||
        !owner(name_li, path) ||
        seen.has(path) ||
        [...seenLink].some(
          (link) => path === link || path.startsWith(link + '/')
        ) ||
        path.endsWith('/Cargo.toml') ||
        path.endsWith('/.dist.hash') ||
        original !== before ||
        !ID.test(after) ||
        after === before ||
        !reason?.trim()
      )
        throw new Error('无效或已过期的差异记录  ' + path)
      seen.add(path)
      tree.set(path, mode + ' ' + after)
    }
    return tree
  },
  // Verify every directory component from root before stating the entry so a
  // replaced directory never stats external targets or degrades to missing.
  // Read the link itself, including deliberately unresolved relative skill links.
  fileRead = (root, path, checked) => {
    let dir = root
    for (const part of path.split('/').slice(0, -1)) {
      dir = join(dir, part)
      if (checked.has(dir)) continue
      const dirStat = lstatSync(dir, { throwIfNoEntry: false })
      if (!dirStat) return ''
      if (dirStat.isSymbolicLink())
        throw new Error('快照目录被替换  ' + path)
      if (!dirStat.isDirectory()) return ''
      if (realpathSync.native(dir) !== dir)
        throw new Error('快照目录被替换  ' + path)
      checked.add(dir)
    }
    const file = join(root, path),
      stat = lstatSync(file, { throwIfNoEntry: false })
    if (!stat) return ''
    const link = stat.isSymbolicLink()
    if (!link && !stat.isFile()) return ''
    const mode = link ? '120000' : stat.mode & 0o111 ? '100755' : '100644',
      data = link
        ? readlinkSync(file, { encoding: 'buffer' })
        : readFileSync(file),
      oid = createHash('sha1')
        .update('blob ' + data.length + '\0')
        .update(data)
        .digest('hex')
    return mode + ' ' + oid
  },
  report = (difference, title) => {
    if (difference.length)
      throw new Error(
        title +
          '  ' +
          difference.length +
          '\n' +
          difference.slice(0, 25).join('\n')
      )
  },
  treeCheck = (tree, actual, title) => {
    const difference = []
    for (const [path, expected] of tree) {
      const value = actual.get(path)
      if (value !== expected)
        difference.push(path + '  ' + expected + ' -> ' + (value || '缺失'))
      actual.delete(path)
    }
    for (const path of actual.keys()) difference.push('未登记  ' + path)
    report(difference, title)
  },
  sourceCheck = (root, source_li, read) => {
    const difference = []
    for (const [name, tip] of source_li) {
      const dir = realpathSync.native(join(root, name))
      if (read(dir, 'rev-parse', '--show-toplevel').trim() !== dir)
        throw new Error('需要独立发布仓  ' + name)
      const head = read(dir, 'rev-parse', 'HEAD').trim()
      if (head !== tip) difference.push(name + '  ' + tip + ' -> ' + head)
      if (
        read(dir, 'status', '--porcelain=v1', '-z', '--untracked-files=normal')
      )
        difference.push('发布仓工作区有改动  ' + name)
    }
    report(difference, '独立发布仓有差异')
  }

export default (
  base,
  module_li,
  source_li,
  patch_li,
  worktree = false,
  source_root = '',
  read = git,
  link_li = []
) => {
  const root = realpathSync.native(base)
  if (read(root, 'rev-parse', '--show-toplevel').trim() !== root)
    throw new Error('请在主仓下检查共享库')
  const tree = expectedTree(
    root,
    module_li,
    source_li,
    patch_li,
    worktree,
    read,
    link_li
  )
  if (!worktree) {
    treeCheck(
      tree,
      treeRead(read(root, 'ls-tree', '-rz', 'HEAD', ...PATH_LI)),
      '主仓提交有差异'
    )
    if (
      read(
        root,
        'diff',
        '--cached',
        '--no-ext-diff',
        '--no-textconv',
        '--name-only',
        ...PATH_LI
      )
    )
      throw new Error('共享库存在尚未提交的暂存改动')
  }
  const actual = new Map(),
    checked = new Set()
  for (const path of tree.keys())
    actual.set(path, fileRead(root, path, checked))
  for (const path of split(
    read(
      root,
      'ls-files',
      '-z',
      '--cached',
      '--others',
      '--exclude-standard',
      ...PATH_LI
    )
  ))
    if (!actual.has(path)) actual.set(path, '')
  treeCheck(tree, actual, '工作区文件有差异')
  if (source_root) sourceCheck(source_root, source_li, read)
  return tree.size
}
