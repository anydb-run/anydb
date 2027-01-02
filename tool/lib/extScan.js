import { $ } from 'bun'
import { access, readdir, readFile, realpath } from 'node:fs/promises'
import { dirname, join, relative, resolve, sep } from 'node:path'

const SKIP = new Set([
    '.git',
    '.codegraph',
    'target',
    'node_modules',
    'issue',
    'sh'
  ]),
  FORK = 'worker/workerd',
  ADAPTER = FORK + '/anydb/rs',
  localPath = (root, path) => relative(root, path).replaceAll(sep, '/'),
  shared = (root, dir) => /^(alg|hio)(\/|$)/.test(localPath(root, dir)),
  KIND_LI = ['dependencies', 'build-dependencies', 'dev-dependencies'],
  exists = async (path) => {
    try {
      await access(path)
      return true
    } catch (err) {
      if (err?.code === 'ENOENT' || err?.code === 'ENOTDIR') return false
      throw err
    }
  },
  walkManifests = async (root, dir, manifest, workerdRoot) => {
    let entries
    try {
      entries = await readdir(dir, { withFileTypes: true })
    } catch (err) {
      if (err?.code === 'ENOENT') return
      throw err
    }
    const workerdAnydb = join(workerdRoot, 'anydb')
    for (const entry of entries) {
      const full = join(dir, entry.name)
      if (entry.isDirectory()) {
        if (SKIP.has(entry.name)) continue
        if (dir === workerdRoot && entry.name !== 'anydb') continue
        if (dir === workerdAnydb && entry.name !== 'rs') continue
        await walkManifests(root, full, manifest, workerdRoot)
      } else if (entry.isFile() && entry.name === 'Cargo.toml') {
        try {
          manifest.set(dir, Bun.TOML.parse(await readFile(full, 'utf8')))
        } catch (cause) {
          throw new Error('无法解析 ' + localPath(root, full), { cause })
        }
      }
    }
  },
  manifestRead = async (root, rel = '.') => {
    const dir = resolve(root, rel)
    if (!(await exists(resolve(dir, 'Cargo.toml')))) {
      throw new Error('缺少 ' + rel + '/Cargo.toml')
    }
    const manifest = new Map()
    await walkManifests(root, dir, manifest, resolve(root, FORK))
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
  catalogRead = async (root, local, externalRoot = '') => {
    if (!local.has(resolve(root, 'hio'))) throw new Error('缺少 hio/Cargo.toml')
    const catalog = new Map()
    const sources = [local]
    if (externalRoot) {
      sources.push(await manifestRead(root, externalRoot))
    }
    for (const manifest of sources) {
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

const scan = async (root, opt = {}) => {
  const manifest = await manifestRead(root)
  return scanManifest(root, manifest, opt.externalRoot ?? '')
}

const scanManifest = async (root, manifest, externalRoot = '') => {
  const catalog = await catalogRead(root, manifest, externalRoot),
    row_li = [],
    file = (dir) => localPath(root, resolve(dir, 'Cargo.toml'))
  for (const [dir, spec] of manifest) {
    const workspace = workspaceDir(manifest, dir, spec.package),
      sharedDeps = manifest.get(workspace)?.workspace?.dependencies,
      consumer = file(dir),
      scanDeps = (dep, section) => {
        for (const [alias, entry] of Object.entries(dep ?? {})) {
          const base = entry.workspace ? workspace : dir,
            value = entry.workspace ? sharedDeps?.[alias] : entry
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
    scanDeps(spec.workspace?.dependencies, 'workspace.dependencies')
    for (const kind of KIND_LI) scanDeps(spec[kind], kind)
    for (const [target, group] of Object.entries(spec.target ?? {})) {
      for (const kind of KIND_LI)
        scanDeps(group[kind], 'target.' + target + '.' + kind)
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

const normalizeWsPattern = (pattern) =>
  pattern.replace(/^\.\//, '').replace(/\/+$/, '')

const globMatch = (pattern, relPath) =>
  new Bun.Glob(normalizeWsPattern(pattern)).match(relPath)

// Pure-TOML package resolver used by `--no-cargo` to avoid spawning cargo.
const tomlPackages = async (root, dir, cachedManifest) => {
  const baseDir = resolve(root, dir)
  const localManifest =
    cachedManifest && cachedManifest.has(baseDir)
      ? cachedManifest
      : await manifestRead(root, dir)
  const rootSpec = localManifest.get(baseDir)
  if (!rootSpec) return []

  const visited = new Set()
  const queue = []
  const enqueue = (pkgDir) => {
    const abs = resolve(pkgDir)
    if (!visited.has(abs) && localManifest.get(abs)?.package) {
      visited.add(abs)
      queue.push(abs)
    }
  }

  if (rootSpec.package) enqueue(baseDir)
  if (rootSpec.workspace) {
    const excludes = (rootSpec.workspace.exclude ?? []).map(normalizeWsPattern)
    const isExcluded = (relDir) =>
      excludes.some(
        (pat) =>
          relDir === pat ||
          relDir.startsWith(pat + '/') ||
          globMatch(pat, relDir)
      )
    for (const memberPat of rootSpec.workspace.members ?? []) {
      const clean = normalizeWsPattern(memberPat)
      if (clean === '.' || clean === '') {
        if (!isExcluded('.')) enqueue(baseDir)
        continue
      }
      const glob = new Bun.Glob(clean + '/Cargo.toml')
      for await (const match of glob.scan({ cwd: baseDir, onlyFiles: true })) {
        const pkgDir = resolve(baseDir, dirname(match))
        const relDir = localPath(baseDir, pkgDir)
        if (!isExcluded(relDir)) enqueue(pkgDir)
      }
    }
  }

  const out = []
  for (let i = 0; i < queue.length; i++) {
    const pkgDir = queue[i]
    const spec = localManifest.get(pkgDir)
    const pkg = spec?.package
    if (!pkg) continue
    const ws = workspaceDir(localManifest, pkgDir, pkg)
    const sharedDeps = localManifest.get(ws)?.workspace?.dependencies
    const deps = []
    const collect = (depTable, kind, target) => {
      for (const [alias, entry] of Object.entries(depTable ?? {})) {
        const base = entry.workspace ? ws : pkgDir
        const value = entry.workspace ? sharedDeps?.[alias] : entry
        if (value == null) continue
        const name = value.package ?? alias
        const depPath = value.path ? resolve(base, value.path) : null
        deps.push({
          name,
          path: depPath,
          target: target ?? null,
          kind: kind ?? null,
          rename: alias !== name ? alias : null,
          optional: entry.optional === true
        })
      }
    }
    collect(spec.dependencies, null, null)
    collect(spec['build-dependencies'], 'build', null)
    collect(spec['dev-dependencies'], 'dev', null)
    for (const [target, group] of Object.entries(spec.target ?? {})) {
      collect(group.dependencies, null, target)
      collect(group['build-dependencies'], 'build', target)
      collect(group['dev-dependencies'], 'dev', target)
    }
    out.push({
      name: pkg.name,
      manifest_path: join(pkgDir, 'Cargo.toml'),
      dependencies: deps
    })
  }
  return out
}

// Keep the metadata projection independent of the TOML reader and compare multisets.
export const verify = async (dir, opt = {}) => {
  const root = await realpath(dir)
  const externalRoot = opt.externalRoot ?? ''
  const manifest = await manifestRead(root),
    rows = await scanManifest(root, manifest, externalRoot),
    loadPackages = (targetDir) =>
      opt.noCargo
        ? tomlPackages(root, targetDir, manifest)
        : packages(root, targetDir),
    provider = externalRoot ? await loadPackages(externalRoot) : [],
    member = new Map()
  for (const [path, spec] of manifest) {
    if (!spec.workspace && path !== resolve(root, ADAPTER)) continue
    // Cargo includes nested hio path dependencies in the parent workspace too.
    for (const pkg of await loadPackages(path))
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
      const code = (await readFile(path, 'utf8')).replace(MASK, (s) =>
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
