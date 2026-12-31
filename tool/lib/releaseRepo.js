import {
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  realpathSync,
  renameSync,
  rmSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import module_li from '../../conf/modules.js'
import repo_li from '../../conf/repo.js'

const ROOT = resolve(import.meta.dirname, '../..'),
  WORKERD = 'worker/workerd',
  MODULES = 'conf/modules.js',
  PATH_RE = /^[a-z0-9_-]+(\/[a-z0-9_-]+)*$/,
  run = (...arg) => {
    const result = Bun.spawnSync(arg)
    if (result.exitCode !== 0)
      throw new Error(result.stderr.toString().trim() || arg[0] + ' failed')
    return result.stdout.toString()
  },
  git = (root, ...arg) => run('git', '-C', root, ...arg).trim(),
  rootMemberList = (root, revision) => {
    // Use the same immutable tree as git archive, not an edited local manifest.
    const spec = Bun.TOML.parse(git(root, 'show', revision + ':Cargo.toml')),
      member_li = spec.workspace?.members
    if (
      !Array.isArray(member_li) ||
      new Set(member_li).size !== member_li.length
    )
      throw new Error('根工作区成员清单错误')
    for (const path of member_li) {
      if (
        typeof path !== 'string' ||
        !PATH_RE.test(path) ||
        path === WORKERD ||
        path.startsWith(WORKERD + '/')
      )
        throw new Error('根工作区成员路径无效 ' + path)
    }
    return member_li
  },
  revisionCheck = (revision) => {
    if (typeof revision !== 'string' || !/^[0-9a-f]{40}$/.test(revision))
      throw new Error('缺少有效提交')
    return revision
  },
  head = (root) => {
    if (
      realpathSync(git(root, 'rev-parse', '--show-toplevel')) !==
      realpathSync(root)
    )
      throw new Error('仓库根目录不匹配 ' + root)
    return revisionCheck(git(root, 'rev-parse', '--verify', 'HEAD^{commit}'))
  },
  externalName = (list) => {
    if (
      list.length !== 1 ||
      list[0][0] !== WORKERD ||
      list[0][1] !== 'anydb-workerd'
    )
      throw new Error('仅允许独立 workerd 仓')
    return list[0][1]
  },
  checkoutCheck = (root, path, revision) => {
    const dir = join(root, path)
    if (
      !existsSync(dir) ||
      !lstatSync(dir, { throwIfNoEntry: false })?.isDirectory() ||
      realpathSync(dir) !== join(realpathSync(root), path)
    )
      throw new Error(
        '检出目录缺失或路径不匹配 ' + path + (revision ? ' @ ' + revision : '')
      )
    return dir
  },
  workerdHead = (root, revision) => {
    const dir = checkoutCheck(root, WORKERD, revision)
    if (!revision) return head(dir)
    if (!existsSync(join(dir, '.git')) || head(dir) !== revision)
      throw new Error('workerd 提交不匹配 ' + WORKERD + ' @ ' + revision)
    return revision
  },
  privatePath =
    /(^|\/)(issue|board|boards|\.ssh|\.env\.sh|\.env(\.[^/]*)?\.local|local\.override\.env|\.git-credentials|\.cargo\/credentials(\.toml)?)(\/|$)/,
  treeCheck = (root, revision, expected) => {
    // Inspect the committed tree, not an ignored local overlay or a submodule.
    const pending = new Set(expected)
    for (const entry of run(
      'git',
      '-C',
      root,
      'ls-tree',
      '-rz',
      '--full-tree',
      revision
    ).split('\0')) {
      if (!entry) continue
      const path = entry.slice(entry.indexOf('\t') + 1)
      if (releasePathBlocked(path) || entry.startsWith('160000 '))
        throw new Error('发布树含私有路径或嵌套仓 ' + path)
      if (entry.startsWith('100')) pending.delete(path)
    }
    if (pending.size)
      throw new Error(
        '主仓提交缺少文件 ' + [...pending].join(', ') + ' @ ' + revision
      )
  },
  archive = (root, revision, destination, file, path_li = []) => {
    mkdirSync(destination, { recursive: true })
    git(
      root,
      'archive',
      '--format=tar',
      '--output=' + file,
      revision,
      '--',
      ...path_li
    )
    run(
      'tar',
      '--exclude=.env',
      '--exclude=.env.*',
      '--exclude=.npmrc',
      '--exclude=.netrc',
      '-xf',
      file,
      '-C',
      destination
    )
  }

export const RELEASE_FILE = 'conf/release.json',
  releasePathBlocked = (path) => {
    const lower = path.toLowerCase()
    return (
      privatePath.test(lower) ||
      lower === WORKERD ||
      lower.startsWith(WORKERD + '/')
    )
  },
  moduleRevisionList = (root = ROOT, list = module_li, expected = '') => {
    const revision = head(root)
    if (expected && revision !== revisionCheck(expected))
      throw new Error('主仓提交不匹配')
    if (!list.length || new Set(list).size !== list.length)
      throw new Error('模块清单错误')
    for (const path of list) {
      if (typeof path !== 'string' || !PATH_RE.test(path) || path === WORKERD)
        throw new Error('无效模块路径 ' + path)
      const dir = checkoutCheck(root, path, revision)
      if (existsSync(join(dir, '.git')))
        throw new Error('模块不是主仓目录 ' + path + ' @ ' + revision)
    }
    treeCheck(root, revision, [
      'Cargo.toml',
      MODULES,
      ...rootMemberList(root, revision).map((path) => path + '/Cargo.toml'),
      ...list.map((path) => path + '/Cargo.toml')
    ])
    return list.map((path) => [path, revision])
  },
  revisionList = (root = ROOT, list = repo_li) => {
    externalName(list)
    return [[WORKERD, workerdHead(root)]]
  },
  releasePin = (pin_li, list = repo_li) => {
    externalName(list)
    if (
      !Array.isArray(pin_li) ||
      pin_li.length !== 1 ||
      !Array.isArray(pin_li[0]) ||
      pin_li[0].length !== 2 ||
      pin_li[0][0] !== WORKERD
    )
      throw new Error('发布清单只应包含 worker/workerd')
    return revisionCheck(pin_li[0][1])
  },
  committedPin = (root = ROOT) =>
    releasePin(JSON.parse(git(root, 'show', 'HEAD:' + RELEASE_FILE))),
  releaseCheckout = (
    pin_li,
    root = ROOT,
    list = repo_li,
    remote = 'https://atomgit.com/anydb/'
  ) => {
    const revision = releasePin(pin_li, list),
      parent = join(root, 'worker'),
      dir = join(root, WORKERD),
      targetCheck = () => {
        if (
          !lstatSync(parent, { throwIfNoEntry: false })?.isDirectory() ||
          lstatSync(dir, { throwIfNoEntry: false })
        )
          throw new Error(
            '目标目录已存在或路径不匹配 ' + WORKERD + ' @ ' + revision
          )
      }
    targetCheck()
    // Fetch into a private sibling so readers never observe a partial checkout.
    const stage = mkdtempSync(join(parent, '.workerd-'))
    let published = false
    try {
      git(stage, 'init', '--quiet')
      git(
        stage,
        'fetch',
        '--quiet',
        '--depth=1',
        remote + externalName(list) + '.git',
        revision
      )
      git(stage, 'checkout', '--quiet', '--detach', revision)
      if (head(stage) !== revision) throw new Error('发布提交不匹配 ' + WORKERD)
      targetCheck()
      renameSync(stage, dir)
      published = true
    } catch (cause) {
      throw new Error('检出失败 ' + WORKERD + ' @ ' + revision, { cause })
    } finally {
      if (!published) rmSync(stage, { recursive: true, force: true })
    }
  },
  releaseTag = (tag, root = ROOT) => {
    if (!/^(?:pg-)?v\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/.test(tag))
      throw new Error('无效发布标签')
    const revision = git(
      root,
      'rev-parse',
      '--verify',
      'refs/tags/' + tag + '^{commit}'
    )
    moduleRevisionList(root, module_li, revision)
    committedPin(root)
    return revision
  },
  // Export only committed build inputs. Docker never sees .git, ignored local
  // overrides, task directories, or the rest of the developer's checkout.
  withReleaseSource = async (
    build,
    include_workerd = true,
    root = ROOT,
    list = module_li
  ) => {
    const [[, revision]] = moduleRevisionList(root, list),
      external = include_workerd ? committedPin(root) : ''
    if (external) {
      workerdHead(root, external)
      treeCheck(join(root, WORKERD), external, [])
    }
    const dir = mkdtempSync(join(tmpdir(), 'anydb-release-')),
      source = join(dir, 'src'),
      file = join(dir, 'src.tar')
    try {
      const dir_li = [...rootMemberList(root, revision), ...list]
      archive(root, revision, source, file, [
        '.cargo/config.toml',
        'Cargo.toml',
        'Cargo.lock',
        'rust-toolchain.toml',
        MODULES,
        ...dir_li.filter(
          (path) => !dir_li.some((parent) => path.startsWith(parent + '/'))
        )
      ])
      if (external)
        archive(join(root, WORKERD), external, join(source, WORKERD), file)
      return await build(source)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  }
