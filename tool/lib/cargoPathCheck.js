import { lstatSync, readdirSync, realpathSync, statSync } from 'node:fs'
import { dirname, join, relative, resolve, sep, win32 } from 'node:path'
import { pathToFileURL } from 'node:url'

const ROOT = resolve(import.meta.dirname, '../..'),
  SKIP = new Set(['.git', '.codegraph', 'node_modules', 'target', 'issue']),
  KIND_LI = ['dependencies', 'dev-dependencies', 'build-dependencies'],
  EXTERNAL = 'worker/workerd',
  ADAPTER = EXTERNAL + '/anydb/rs',
  OPTIONAL = new Set(['app/srv', 'app/demo/ops_cert']),
  inside = (root, path) => path === root || path.startsWith(root + sep),
  localPath = (root, path) => relative(root, path).replaceAll(sep, '/'),
  manifestList = function* (root, dir) {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const path = join(dir, entry.name)
      if (entry.name === 'Cargo.toml') yield path
      if (!entry.isDirectory() || SKIP.has(entry.name)) continue
      if (dir === join(root, EXTERNAL) && entry.name !== 'anydb') continue
      yield* manifestList(root, path)
    }
  },
  tableList = function* (spec) {
    yield spec.workspace?.dependencies
    yield spec.replace
    yield* Object.values(spec.patch ?? {})
    for (const section of [spec, ...Object.values(spec.target ?? {})]) {
      for (const kind of KIND_LI) yield section[kind]
    }
  },
  targetCheck = (root, file, name, path, local = false) => {
    const label = relative(root, file) + '  ' + name + '  ' + String(path)
    if (typeof path !== 'string' || !path || win32.isAbsolute(path))
      throw new Error(label + '  需要相对路径')
    const dir = dirname(file),
      target = resolve(dir, path)
    if (!inside(root, target)) throw new Error(label + '  超出项目目录')
    // Only the two optional host bindings may be absent in a local checkout.
    if (
      name === 'anydb_worker_workerd' &&
      OPTIONAL.has(localPath(root, dir)) &&
      path === localPath(dir, join(root, ADAPTER)) &&
      !lstatSync(join(root, EXTERNAL), { throwIfNoEntry: false })
    ) {
      if (local) return
      throw new Error(label + '  缺少独立 workerd，请先同步 worker/workerd')
    }
    // Preserve ".." until the filesystem has resolved intermediate links.
    const manifest = dir + sep + path + sep + 'Cargo.toml'
    if (!statSync(manifest, { throwIfNoEntry: false })?.isFile())
      throw new Error(label + '  缺少 Cargo.toml')
    if (!inside(root, realpathSync.native(manifest)))
      throw new Error(label + '  符号链接超出项目目录')
  },
  workspaceList = async (root) => {
    const path = join(root, 'conf/modules.js')
    if (!inside(root, realpathSync.native(path)))
      throw new Error('conf/modules.js 超出项目目录')
    const { default: module_li } = await import(pathToFileURL(path).href)
    if (!Array.isArray(module_li) || !module_li.length)
      throw new Error('conf/modules.js 需要非空路径列表')
    let prev = ''
    for (const name of module_li) {
      if (
        typeof name !== 'string' ||
        !/^[a-z0-9_-]+(\/[a-z0-9_-]+)*$/.test(name) ||
        name <= prev ||
        inside(join(root, EXTERNAL), join(root, name))
      )
        throw new Error('模块路径无效、重复或未排序  ' + String(name))
      targetCheck(root, join(root, 'Cargo.toml'), 'conf/modules.js', name)
      prev = name
    }
    return ['.', ...module_li]
  }

export default async (base = ROOT, local = false) => {
  const root = realpathSync.native(base)
  if (!statSync(join(root, 'Cargo.toml'), { throwIfNoEntry: false })?.isFile())
    throw new Error('缺少根 Cargo.toml')
  const workspace_li = await workspaceList(root),
    missing = new Set(workspace_li)
  for (const file of manifestList(root, root)) {
    if (!inside(root, realpathSync.native(file)))
      throw new Error(relative(root, file) + '  清单超出项目目录')
    const spec = Bun.TOML.parse(await Bun.file(file).text())
    if (spec.workspace) {
      const name = localPath(root, dirname(file)) || '.'
      // pgext is an explicitly excluded standalone pgrx workspace.
      if (!missing.delete(name) && name !== 'plugin/pgext')
        throw new Error('未登记工作区  ' + name)
      for (const member of spec.workspace.members ?? [])
        targetCheck(root, file, 'workspace.members', member)
    }
    if (spec.package?.workspace !== undefined)
      targetCheck(root, file, 'package.workspace', spec.package.workspace)
    for (const table of tableList(spec)) {
      for (const [name, dep] of Object.entries(table ?? {})) {
        if (dep.path !== undefined)
          targetCheck(
            root,
            file,
            name,
            dep.path,
            local && dep.optional === true && table === spec.dependencies
          )
      }
    }
  }
  if (missing.size)
    throw new Error('缺少工作区声明  ' + [...missing].join(', '))
  return workspace_li
}
