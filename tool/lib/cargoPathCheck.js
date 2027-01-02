import { lstatSync, readdirSync, realpathSync, statSync } from 'node:fs'
import { dirname, join, relative, resolve, sep, win32 } from 'node:path'
import { pathToFileURL } from 'node:url'

const ROOT = resolve(import.meta.dirname, '../..'),
  // Skip external cargo_sh symlink (`sh -> ~/.local/share/cargo_sh`) so `sh/{init,quality}/Cargo.toml` are never treated as unregistered workspaces.
  SKIP = new Set([
    '.git',
    '.codegraph',
    'node_modules',
    'target',
    'issue',
    'sh'
  ]),
  KIND_LI = ['dependencies', 'dev-dependencies', 'build-dependencies'],
  EXTERNAL = 'worker/workerd',
  ADAPTER = EXTERNAL + '/anydb/rs',
  OPTIONAL = new Set(['app/srv', 'app/demo/ops_cert']),
  // Standalone pgrx extension and upstream workerd WASM example manage lints independently.
  LINTS_EXEMPT = new Set([
    'plugin/pgext',
    'worker/workerd/site/docs-site/content/examples/wasm'
  ]),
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
  isOptionalWorkerdRef = (root, file, name, path) => {
    const dir = dirname(file)
    if (
      name === 'anydb_worker_workerd' &&
      OPTIONAL.has(localPath(root, dir)) &&
      path === localPath(dir, join(root, ADAPTER))
    ) {
      return true
    }
    return (
      localPath(root, file) === 'worker/Cargo.toml' &&
      name === 'workspace.members' &&
      path === 'workerd/anydb/rs'
    )
  },
  targetCheck = (root, file, name, path, local = false) => {
    const label = relative(root, file) + '  ' + name + '  ' + String(path)
    if (typeof path !== 'string' || !path || win32.isAbsolute(path))
      throw new Error(label + '  需要相对路径')
    const dir = dirname(file),
      target = resolve(dir, path)
    if (!inside(root, target)) throw new Error(label + '  超出项目目录')
    // Only the optional workerd adapter bindings may be absent in a local checkout.
    if (
      isOptionalWorkerdRef(root, file, name, path) &&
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
  },
  findOwnerWorkspace = (root, file, spec, workspaceMap) => {
    if (typeof spec.package?.workspace === 'string') {
      return workspaceMap.get(resolve(dirname(file), spec.package.workspace))
    }
    let cur = dirname(file)
    while (inside(root, cur)) {
      if (workspaceMap.has(cur)) return workspaceMap.get(cur)
      const parent = dirname(cur)
      if (parent === cur) break
      cur = parent
    }
    return null
  }

export { LINTS_EXEMPT, SKIP }

export default async (base = ROOT, local = false, opt = {}) => {
  const root = realpathSync.native(base)
  if (!statSync(join(root, 'Cargo.toml'), { throwIfNoEntry: false })?.isFile())
    throw new Error('缺少根 Cargo.toml')
  const workspace_li = await workspaceList(root),
    missing = new Set(workspace_li),
    manifests = [],
    workspaceMap = new Map()
  for (const file of manifestList(root, root)) {
    if (!inside(root, realpathSync.native(file)))
      throw new Error(relative(root, file) + '  清单超出项目目录')
    const spec = Bun.TOML.parse(await Bun.file(file).text())
    manifests.push({ file, spec })
    if (spec.workspace) {
      const dir = dirname(file),
        name = localPath(root, dir) || '.'
      // pgext is an explicitly excluded standalone pgrx workspace.
      if (!missing.delete(name) && name !== 'plugin/pgext')
        throw new Error('未登记工作区  ' + name)
      workspaceMap.set(dir, spec)
      for (const member of spec.workspace.members ?? [])
        targetCheck(root, file, 'workspace.members', member, local)
    }
    if (spec.package?.workspace !== undefined)
      targetCheck(
        root,
        file,
        'package.workspace',
        spec.package.workspace,
        local
      )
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
  for (const { file, spec } of manifests) {
    if (!spec.package) continue
    const pkgDir = localPath(root, dirname(file)) || '.'
    if (LINTS_EXEMPT.has(pkgDir)) continue
    const owner = findOwnerWorkspace(root, file, spec, workspaceMap)
    if (
      (opt.checkLints || owner?.workspace?.lints) &&
      spec.lints?.workspace !== true
    ) {
      throw new Error(relative(root, file) + '  缺少 [lints] workspace = true')
    }
  }
  return workspace_li
}
