#!/usr/bin/env -S bun
import {
  closeSync,
  constants,
  copyFileSync,
  lstatSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmdirSync,
  symlinkSync,
  unlinkSync,
  writeFileSync
} from 'node:fs'
import { dirname, join, relative, resolve } from 'node:path'
import { isDeepStrictEqual } from 'node:util'
import { buildBadgeLine, buildLangBar, updateMdt } from './tool/readme.js'

const ROOT = import.meta.dirname,
  DOC = resolve(ROOT, '../doc'),
  TEMPLATE = join(ROOT, 'sh/_tmpl/src'),
  PATH_RE = /^[a-z0-9_-]+(\/[a-z0-9_-]+)*$/,
  RESERVED = new Set([
    'issue',
    'boards',
    'target',
    'node_modules',
    'sh',
    'i18n'
  ]),
  info = (path) => lstatSync(path, { throwIfNoEntry: false }),
  read = (file) => readFileSync(file, 'utf8'),
  requireFile = (file) => {
    if (!info(file)?.isFile()) throw new Error('需要普通文件 ' + file)
    return file
  },
  // Inspect each existing component without following links, including dangling links.
  pathCheck = (root, path) => {
    let dir = root
    for (const part of path.split('/')) {
      dir = join(dir, part)
      const stat = info(dir)
      if (!stat) return
      if (!stat.isDirectory() || info(join(dir, '.git')))
        throw new Error('路径含链接、文件或嵌套仓 ' + dir)
    }
  },
  manifestRead = (dir) =>
    Bun.TOML.parse(read(requireFile(join(dir, 'Cargo.toml')))),
  workspaceSelect = async (path, name) => {
    pathCheck(ROOT, 'conf')
    requireFile(join(ROOT, 'conf/modules.js'))
    const { default: module_li } = await import('./conf/modules.js')
    if (!Array.isArray(module_li) || !module_li.length)
      throw new Error('模块清单无效')
    let owner = '',
      prev = ''
    for (const entry of module_li) {
      if (
        typeof entry !== 'string' ||
        !PATH_RE.test(entry) ||
        entry <= prev ||
        entry === 'worker/workerd' ||
        entry.startsWith('worker/workerd/')
      )
        throw new Error('模块清单无效或重复 ' + entry)
      prev = entry
      if (path.startsWith(entry + '/')) owner = entry
    }
    for (const entry of ['', ...module_li]) {
      if (entry) pathCheck(ROOT, entry)
      const dir = join(ROOT, entry),
        { workspace, package: pkg } = manifestRead(dir),
        member_li = workspace?.members,
        exclude_li = workspace?.exclude ?? []
      if (
        !Array.isArray(member_li) ||
        new Set(member_li).size !== member_li.length ||
        !Array.isArray(exclude_li) ||
        exclude_li.some(
          (item) => typeof item !== 'string' || !PATH_RE.test(item)
        )
      )
        throw new Error('工作区成员或排除项无效 ' + dir)
      if (entry === owner) {
        for (const key of ['package', 'dependencies', 'lints']) {
          const table = workspace[key]
          if (
            table !== undefined &&
            (typeof table !== 'object' || Array.isArray(table))
          )
            throw new Error('工作区表无效 ' + key)
        }
        const local = relative(dir, join(ROOT, path))
        if (
          exclude_li.some(
            (item) => local === item || local.startsWith(item + '/')
          )
        )
          throw new Error('路径已被工作区排除 ' + path)
        if (
          Object.hasOwn(workspace.dependencies ?? {}, name) ||
          Object.values(workspace.dependencies ?? {}).some(
            (dep) => dep.path && resolve(dir, dep.path) === join(ROOT, path)
          )
        )
          throw new Error('工作区依赖已登记 ' + name)
      }
      if (pkg?.name === name) throw new Error('包名已存在 ' + name)
      for (const member of member_li) {
        if (typeof member !== 'string' || !PATH_RE.test(member))
          throw new Error('工作区成员路径无效 ' + member)
        pathCheck(dir, member)
        const member_dir = join(dir, member)
        if (member_dir === join(ROOT, path))
          throw new Error('成员已登记 ' + path)
        const existing = manifestRead(member_dir).package?.name
        if (!existing || existing === name)
          throw new Error('包名缺失或重复 ' + member_dir)
      }
    }
    const dir = join(ROOT, owner)
    for (
      let parent = dirname(join(ROOT, path));
      parent !== dir;
      parent = dirname(parent)
    ) {
      if (info(join(parent, 'Cargo.toml')) && manifestRead(parent).workspace)
        throw new Error('未登记工作区 ' + parent)
    }
    return dir
  },
  manifestUpdate = (text, local, name) => {
    const spec = Bun.TOML.parse(text),
      ws = spec.workspace,
      version = ws.package?.version ?? '0.1.0',
      header = /^\[workspace\][ \t]*(?:#.*)?\r?$/m.exec(text)
    if (!header || typeof version !== 'string')
      throw new Error('工作区声明无效')
    const rest = text.slice(header.index + header[0].length),
      start = /^[ \t]*members[ \t]*=[ \t]*\[/m.exec(rest)
    if (!start) throw new Error('找不到工作区成员声明')
    // Insert at the opening bracket so comments, trailing commas and formatting survive.
    const index = text.length - rest.length + start.index + start[0].length,
      nl = text.includes('\r\n') ? '\r\n' : '\n',
      space = text[index] === '\n' || text[index] === '\r' ? nl + '  ' : '',
      item =
        space +
        JSON.stringify(local) +
        (ws.members.length ? (space ? ',' : ', ') : ''),
      updated =
        text.slice(0, index) +
        item +
        text.slice(index) +
        [
          '',
          '',
          '[workspace.dependencies.' + name + ']',
          'path = ' + JSON.stringify(local),
          'version = ' + JSON.stringify(version),
          ''
        ].join(nl)
    ws.members.unshift(local)
    ws.dependencies ??= {}
    ws.dependencies[name] = { path: local, version }
    if (!isDeepStrictEqual(Bun.TOML.parse(updated), spec))
      throw new Error('工作区清单变更校验失败')
    return updated
  },
  packageText = (workspace, name) => {
    const pkg = workspace.package ?? {},
      field_li = [
        'version',
        'edition',
        'rust-version',
        'license',
        'repository',
        'homepage'
      ],
      line_li = [
        '[package]',
        'name = "' + name + '"',
        'description = "' + name + '"',
        'keywords = ["anydb"]',
        'categories = ["database"]'
      ]
    for (const field of field_li) {
      if (Object.hasOwn(pkg, field)) {
        if (typeof pkg[field] !== 'string')
          throw new Error('工作区属性无效 ' + field)
        line_li.push(field + '.workspace = true')
      } else if (field === 'version') line_li.push('version = "0.1.0"')
      else if (field === 'edition') line_li.push('edition = "2024"')
    }
    if (workspace.lints) line_li.push('', '[lints]', 'workspace = true')
    return [...line_li, '', '[dependencies]', 'thiserror = "2.0.21"', ''].join(
      '\n'
    )
  },
  templateList = (dir, prefix = '') => {
    if (!info(dir)?.isDirectory()) throw new Error('模板目录无效 ' + dir)
    const file_li = []
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const path = join(dir, entry.name),
        local = join(prefix, entry.name)
      if (entry.name === '.git') throw new Error('模板含嵌套仓')
      if (entry.isDirectory()) file_li.push(...templateList(path, local))
      else if (entry.isFile()) file_li.push(local)
      else throw new Error('模板含链接或特殊文件 ' + path)
    }
    return file_li
  },
  create = async (raw, custom) => {
    const path = raw?.replaceAll('\\', '/').replace(/\/+$/, '')
    if (
      !path ||
      !PATH_RE.test(path) ||
      path.split('/').some((part) => RESERVED.has(part)) ||
      path === 'worker/workerd' ||
      path.startsWith('worker/workerd/')
    )
      throw new Error('用法  ./new.js <rel_path> [crate_name]')
    const name = custom ?? 'anydb_' + path.replaceAll('/', '_')
    if (!/^[a-z][a-z0-9_]*$/.test(name)) throw new Error('包名无效 ' + name)
    const target = join(ROOT, path),
      docs = join(DOC, 'anydb', path, 'i18n'),
      zh = join(docs, 'zh/README.md')
    pathCheck(ROOT, path)
    if (info(target)) throw new Error('目标目录已存在 ' + path)
    if (info(DOC) && !info(DOC).isDirectory())
      throw new Error('文档根目录含链接或文件')
    pathCheck(DOC, 'anydb/' + path + '/i18n/zh')
    if (info(zh)) requireFile(zh)
    // sh itself may be the shared tools link installed by init.sh.
    pathCheck(join(ROOT, 'sh'), '_tmpl/src')
    const dir = await workspaceSelect(path, name),
      file = join(dir, 'Cargo.toml'),
      original = read(file),
      updated = manifestUpdate(original, relative(dir, target), name),
      cargo = packageText(Bun.TOML.parse(original).workspace, name),
      template_li = templateList(TEMPLATE)
    if (!template_li.includes('lib.rs')) throw new Error('模板缺少 lib.rs')
    const link = relative(target, docs),
      badge = buildBadgeLine('anydb', path, name),
      nav = buildLangBar('anydb', path),
      mdt = updateMdt('${ ./i18n/en/README.md }', badge, nav),
      pending = file + '.new',
      undo_li = [],
      mkdir = (dest, exclusive = false) => {
        if (!exclusive && info(dest)?.isDirectory()) return
        if (!info(dirname(dest))) mkdir(dirname(dest))
        mkdirSync(dest)
        undo_li.push(() => rmdirSync(dest))
      },
      write = (dest, content) => {
        const fd = openSync(dest, 'wx')
        undo_li.push(() => unlinkSync(dest))
        try {
          writeFileSync(fd, content)
        } finally {
          closeSync(fd)
        }
      }
    try {
      write(pending, updated)
      mkdir(target, true)
      for (const local of template_li) {
        const dest = join(target, 'src', local)
        mkdir(dirname(dest))
        copyFileSync(join(TEMPLATE, local), dest, constants.COPYFILE_EXCL)
        undo_li.push(() => unlinkSync(dest))
      }
      mkdir(join(target, 'tests'))
      write(join(target, 'tests/main.rs'), '#[test]\nfn smoke() {}\n')
      write(join(target, 'Cargo.toml'), cargo)
      write(join(target, 'README.mdt'), mdt)
      mkdir(dirname(zh))
      if (!info(zh)) write(zh, '# ' + name + '\n')
      symlinkSync(link, join(target, 'i18n'))
      undo_li.push(() => unlinkSync(join(target, 'i18n')))
      if (read(requireFile(file)) !== original)
        throw new Error('工作区清单已被修改')
      renameSync(pending, file)
    } catch (error) {
      // Never recursively remove a directory that another writer could have populated.
      const failure_li = []
      for (const undo of undo_li.reverse()) {
        try {
          undo()
        } catch (failure) {
          failure_li.push(failure.message)
        }
      }
      if (failure_li.length)
        throw new Error([error.message, ...failure_li].join('\n'))
      throw error
    }
    console.log('created ' + path + ' (' + name + ') -> i18n -> ' + link)
  }

try {
  await create(Bun.argv[2], Bun.argv[3])
} catch (error) {
  console.error(error.message)
  process.exitCode = 1
}
