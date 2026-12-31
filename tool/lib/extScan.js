import read from '@1-/read'
import walk, { DIR } from '@1-/walk'
import { $ } from 'bun'
import { realpath } from 'node:fs/promises'
import { basename, dirname, relative, resolve, sep } from 'node:path'

const SKIP = new Set(['.git', '.codegraph', 'target', 'node_modules', 'issue']),
  EXTERNAL = '../../../i18n/rs',
  FORK = 'worker/workerd',
  ADAPTER = FORK + '/anydb/rs',
  localPath = (root, path) => relative(root, path).replaceAll(sep, '/'),
  shared = (root, dir) => /^(alg|hio)(\/|$)/.test(localPath(root, dir)),
  KIND_LI = ['dependencies', 'build-dependencies', 'dev-dependencies'],
  manifestRead = async (root, rel = '.') => {
    const dir = resolve(root, rel)
    if (!(await Bun.file(resolve(dir, 'Cargo.toml')).exists())) {
      throw new Error('缺少 ' + rel + '/Cargo.toml')
    }
    const manifest = new Map()
    await walk(dir, async (type, path) => {
      if (type === DIR) {
        if (dirname(path) === resolve(root, FORK))
          return basename(path) === 'anydb'
        return !SKIP.has(basename(path))
      }
      if (basename(path) !== 'Cargo.toml') return
      try {
        manifest.set(dirname(path), Bun.TOML.parse(await read(path)))
      } catch (cause) {
        throw new Error('无法解析 ' + localPath(root, path), { cause })
      }
    })
    return manifest
  },
  workspaceDir = (manifest, dir, pkg) => {
    if (pkg?.workspace) return resolve(dir, pkg.workspace)
    while (manifest.get(dir)?.workspace === undefined) {
      const parent = dirname(dir)
      if (parent === dir) return
      dir = parent
    }
    return dir
  },
  catalogRead = async (root, local) => {
    if (!local.has(resolve(root, 'hio'))) throw new Error('缺少 hio/Cargo.toml')
    const catalog = new Map()
    for (const manifest of [local, await manifestRead(root, EXTERNAL)]) {
      for (const [dir, { package: pkg }] of manifest) {
        if (!pkg || (manifest === local && !shared(root, dir))) continue
        const prev = catalog.get(pkg.name)
        if (prev) {
          throw new Error(
            '外部包重名 ' +
              pkg.name +
              '  ' +
              localPath(root, prev) +
              '  ' +
              localPath(root, dir)
          )
        }
        catalog.set(pkg.name, dir)
      }
    }
    return catalog
  }

export const CRATE = 0,
  PROVIDER = 1,
  MANIFEST = 2,
  SECTION = 3,
  ALIAS = 4,
  VERSION = 5,
  SOURCE = 6,
  OPTIONAL = 7,
  DECLARATION = 8

const order = (a, b) => (a < b ? -1 : a > b ? 1 : 0),
  rowOrder = (a, b) =>
    order(a[CRATE], b[CRATE]) ||
    order(a[MANIFEST], b[MANIFEST]) ||
    order(a[SECTION], b[SECTION]) ||
    order(a[ALIAS], b[ALIAS])

const scan = async (root) => {
  const manifest = await manifestRead(root)
  return scanManifest(root, manifest)
}

const scanManifest = async (root, manifest) => {
  const catalog = await catalogRead(root, manifest),
    row_li = [],
    file = (dir) => localPath(root, resolve(dir, 'Cargo.toml'))
  for (const [dir, spec] of manifest) {
    const workspace = workspaceDir(manifest, dir, spec.package),
      shared = manifest.get(workspace)?.workspace?.dependencies,
      consumer = file(dir),
      scan = (dep, section) => {
        for (const [alias, entry] of Object.entries(dep ?? {})) {
          const base = entry.workspace ? workspace : dir,
            value = entry.workspace ? shared?.[alias] : entry
          if (value == null)
            throw new Error(consumer + ' 缺少工作区依赖 ' + alias)
          const name = value.package ?? alias,
            provider = catalog.get(name)
          if (!provider) continue
          if (value.path && resolve(base, value.path) !== provider) continue
          row_li.push([
            name,
            localPath(root, provider),
            consumer,
            section,
            alias,
            typeof value === 'string' ? value : (value.version ?? '*'),
            value.path ? 'path' : (value.git ?? value.registry ?? 'crates.io'),
            entry.optional === true,
            file(base)
          ])
        }
      }
    scan(spec.workspace?.dependencies, 'workspace.dependencies')
    for (const kind of KIND_LI) scan(spec[kind], kind)
    for (const [target, group] of Object.entries(spec.target ?? {})) {
      for (const kind of KIND_LI)
        scan(group[kind], 'target.' + target + '.' + kind)
    }
  }
  return row_li.sort(rowOrder)
}

export default scan

export const dependencyText = ([
  ,
  provider,
  manifest,
  section,
  alias,
  version,
  source,
  optional
]) =>
  '  ' +
  manifest +
  '  ' +
  section +
  '  ' +
  alias +
  ' ' +
  version +
  ' ' +
  (source === 'path' ? '⚠️ ' + provider : source) +
  (optional ? ' 可选' : '')

const packages = async (root, dir) => {
  const meta =
    await $`cargo metadata --offline --locked --format-version 1 --no-deps`
      .cwd(resolve(root, dir))
      .quiet()
      .json()
  return meta.packages
}

// Keep the metadata projection independent of the TOML reader and compare multisets.
export const verify = async (dir) => {
  const root = await realpath(dir)
  const manifest = await manifestRead(root),
    rows = await scanManifest(root, manifest),
    provider = await packages(root, EXTERNAL),
    member = new Map()
  for (const [path, spec] of manifest) {
    if (!spec.workspace && path !== resolve(root, ADAPTER)) continue
    // Cargo includes nested hio path dependencies in the parent workspace too.
    for (const pkg of await packages(root, path))
      member.set(pkg.manifest_path, pkg)
  }
  const catalog = new Map(
      [
        ...provider,
        ...member
          .values()
          .filter((pkg) => shared(root, dirname(pkg.manifest_path)))
      ].map((pkg) => [pkg.name, dirname(pkg.manifest_path)])
    ),
    changes = new Map(),
    adjust = (n, ...fields) => {
      const key = JSON.stringify(fields)
      changes.set(key, (changes.get(key) ?? 0) + n)
    }
  for (const row of rows) {
    if (row[SECTION] === 'workspace.dependencies') continue
    adjust(
      1,
      row[CRATE],
      row[PROVIDER],
      row[MANIFEST],
      row[SECTION],
      row[ALIAS],
      row[OPTIONAL]
    )
  }
  for (const pkg of member.values()) {
    for (const dep of pkg.dependencies) {
      const source = catalog.get(dep.name)
      if (!source || (dep.path && dep.path !== source)) continue
      const section =
        (dep.target ? 'target.' + dep.target + '.' : '') +
        (dep.kind ? dep.kind + '-' : '') +
        'dependencies'
      adjust(
        -1,
        dep.name,
        localPath(root, source),
        localPath(root, pkg.manifest_path),
        section,
        dep.rename ?? dep.name,
        dep.optional
      )
    }
  }
  return [...changes].filter(([, n]) => n).sort(([a], [b]) => order(a, b))
}

// Mask literals and comments while preserving source locations.
const MASK =
    /\/\/[^\n]*|\/\*[\s\S]*?\*\/|(?:b|c)?r(#*)"[\s\S]*?"\1|'(?:\\.|[^\\'])'|"(?:\\[\s\S]|[^"\\])*"/g,
  PUBLIC =
    /\bpub\s+(?:use\s+([^;]+)|type\s+(?:r#)?\w+\s*(?:<[^;{}]*?>\s*)?(?:where\s+[^;{}]*?)?=\s*(?:::)?(?:r#)?(\w+)\s*(?:::|(?=;))[^;]*);/g

// Only the first segment of each absolute path names a possible dependency.
// Once inside a named group, children are relative to that parent.
function* roots(tree) {
  let depth = 0,
    named = false
  for (const [token] of tree.matchAll(/(?:r#)?\w+|[{},]/g)) {
    if (token === '{') {
      if (named) ++depth
    } else if (depth) {
      if (token === '}') --depth
    } else if (token === ',') {
      named = false
    } else if (!named && token !== '}') {
      named = true
      yield token.replace(/^r#/, '')
    }
  }
}

// Report direct external imports and type aliases exposed by a package's public API.
// This source-level check also covers branches disabled by the current target.
export const reexportScan = async (root) => {
  const manifest = await manifestRead(root),
    row_li = []
  for (const [dir, spec] of manifest) {
    if (!spec.package) continue
    const dep = new Set(),
      src = resolve(dir, 'src')
    for (const group of [spec, ...Object.values(spec.target ?? {})]) {
      for (const key of Object.keys(group.dependencies ?? {}))
        dep.add(key.replaceAll('-', '_'))
    }
    if (!dep.size) continue
    const glob = new Bun.Glob('src/**/*.rs')
    for await (const file of glob.scan(dir)) {
      const path = resolve(dir, file)
      let owner = dirname(path)
      while (owner !== src && !manifest.has(owner)) owner = dirname(owner)
      if (owner !== src) continue
      const code = (await read(path)).replace(MASK, (s) =>
        s.replace(/[^\n]/g, ' ')
      )
      let line = 1,
        offset = 0
      for (const match of code.matchAll(PUBLIC)) {
        for (; offset < match.index; ++offset)
          if (code.charCodeAt(offset) === 10) ++line
        const names = match[2] ? [match[2]] : new Set(roots(match[1]))
        for (const name of names) {
          if (dep.has(name)) row_li.push([localPath(root, path), line, name])
        }
      }
    }
  }
  return row_li.sort((a, b) => order(a[0], b[0]) || a[1] - b[1])
}
