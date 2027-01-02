#!/usr/bin/env bun
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { dirname, join, relative, resolve } from 'node:path'
import { findOrphanFiles } from './lib/topoModScan.js'
import { stripRustCode } from './lib/rustScan.js'

const ROOT = resolve(import.meta.dirname, '..')
const SKIP_DIR_SET = new Set([
  '.git',
  '.codegraph',
  'node_modules',
  'target',
  'issue'
])
const EXTERNAL = 'worker/workerd'

// R01 repo/layer order (lower rank = lower layer; higher layers may depend on lower layers)
const DEFAULT_LAYERS_PATH = resolve(import.meta.dirname, '../conf/layers.json')
const DEFAULT_SPI_FORBIDDEN_HIO_LIST = ['hio', 'hio_exec']
const DEFAULT_SPI_ALLOWED_STD_NET_LIST = [
  'IpAddr',
  'Ipv4Addr',
  'Ipv6Addr',
  'SocketAddr',
  'SocketAddrV4',
  'SocketAddrV6'
]

const escapeRegExp = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')

export const loadLayersConfig = (root = ROOT) => {
  const candidate = join(resolve(root), 'conf/layers.json')
  const layersPath = existsSync(candidate) ? candidate : DEFAULT_LAYERS_PATH
  const {
    LAYER_SPEC_LI = [],
    FRONTEND_GROUP_SET: frontendGroupList = [],
    SPI_FORBIDDEN_EXT_SET: spiForbiddenExtList = [],
    SPI_FORBIDDEN_HIO_SET:
      spiForbiddenHioList = DEFAULT_SPI_FORBIDDEN_HIO_LIST,
    SPI_ALLOWED_STD_NET_TYPES:
      spiAllowedStdNetList = DEFAULT_SPI_ALLOWED_STD_NET_LIST
  } = JSON.parse(readFileSync(layersPath, 'utf8'))

  return {
    layerSpecLi: LAYER_SPEC_LI,
    frontendGroupSet: new Set(frontendGroupList),
    spiForbiddenExtSet: new Set(spiForbiddenExtList),
    spiForbiddenHioSet: new Set(spiForbiddenHioList),
    spiAllowedStdNetSet: new Set(spiAllowedStdNetList)
  }
}

const scanSpiSourcePurity = (root, crate, violations, layers) => {
  const { spiForbiddenHioSet, spiAllowedStdNetSet } = layers
  const hioNames = [...spiForbiddenHioSet].map(escapeRegExp)
  const hioImportRe =
    hioNames.length > 0
      ? new RegExp(
          `\\b(?:${hioNames.join('|')})::|use\\s+(?:${hioNames.join('|')})\\b`
        )
      : null

  for (const fp of crate.src_files) {
    const relFile = relative(root, fp).replaceAll('\\', '/')
    const raw = readFileSync(fp, 'utf8')
    const mayMentionHio = [...spiForbiddenHioSet].some((h) => raw.includes(h))
    if (
      !raw.includes('std::fs') &&
      !raw.includes('std::net') &&
      !mayMentionHio
    ) {
      continue
    }
    const stripped = stripRustCode(raw)
    if (/\bstd::fs\b/.test(stripped)) {
      violations.push({
        kind: 'spi_forbidden_std_io',
        from: crate.rel_dir,
        to: relFile,
        detail: `${relFile}: spi/* 禁止使用 std::fs`
      })
    }
    if (hioImportRe && hioImportRe.test(stripped)) {
      violations.push({
        kind: 'spi_forbidden_hio_import',
        from: crate.rel_dir,
        to: relFile,
        detail: `${relFile}: spi/* 禁止直接引用 hio 门面或 hio_exec`
      })
    }
    const netRe = /\bstd::net::(?:\{([^}]*)\}|(\*)|([A-Za-z_][A-Za-z0-9_]*))/g
    let m
    while ((m = netRe.exec(stripped)) !== null) {
      if (m[2] === '*') {
        violations.push({
          kind: 'spi_forbidden_std_net',
          from: crate.rel_dir,
          to: relFile,
          detail: `${relFile}: spi/* 禁止通配导入 std::net::*`
        })
        continue
      }
      const names = m[1]
        ? m[1]
            .split(',')
            .map((s) => s.trim().split(/\s+as\s+/)[0].trim())
            .filter(Boolean)
        : [m[3]]
      for (const name of names) {
        if (!spiAllowedStdNetSet.has(name)) {
          violations.push({
            kind: 'spi_forbidden_std_net',
            from: crate.rel_dir,
            to: relFile,
            detail: `${relFile}: spi/* 禁止使用非白名单 std::net::${name}`
          })
        }
      }
    }
  }
}

const matchLayer = (rel_dir, layerSpecLi) => {
  for (const [prefix, level, group] of layerSpecLi) {
    if (rel_dir === prefix || rel_dir.startsWith(prefix + '/')) {
      return { level, group }
    }
  }
  return { level: 12, group: rel_dir.split('/')[0] || 'root' }
}

const walkCargoFiles = (root, dir, out_li) => {
  let entries
  try {
    entries = readdirSync(dir, { withFileTypes: true })
  } catch (err) {
    if (err?.code === 'ENOENT') return
    throw err
  }
  const ext_root = join(root, EXTERNAL)
  const ext_anydb = join(ext_root, 'anydb')
  for (const entry of entries) {
    const full = join(dir, entry.name)
    if (entry.isDirectory()) {
      if (SKIP_DIR_SET.has(entry.name)) continue
      if (dir === ext_root && entry.name !== 'anydb') continue
      if (dir === ext_anydb && entry.name !== 'rs') continue
      walkCargoFiles(root, full, out_li)
    } else if (entry.isFile() && entry.name === 'Cargo.toml') {
      out_li.push(full)
    }
  }
}

const collectRsFiles = (dir, out_li) => {
  if (!existsSync(dir)) return
  let entries
  try {
    entries = readdirSync(dir, { withFileTypes: true })
  } catch (err) {
    if (err?.code === 'ENOENT') return
    throw err
  }
  for (const entry of entries) {
    if (entry.isDirectory()) {
      if (SKIP_DIR_SET.has(entry.name)) continue
      collectRsFiles(join(dir, entry.name), out_li)
    } else if (entry.isFile() && entry.name.endsWith('.rs')) {
      out_li.push(join(dir, entry.name))
    }
  }
}

const collectEntryRsPaths = (dir, doc) => {
  const out_set = new Set()
  const addIfExists = (p) => {
    const abs = resolve(dir, p)
    if (existsSync(abs)) out_set.add(abs)
  }
  if (doc.lib?.path) addIfExists(doc.lib.path)
  else addIfExists('src/lib.rs')
  if (Array.isArray(doc.bin)) {
    for (const b of doc.bin) {
      if (b?.path) addIfExists(b.path)
      else if (b?.name) {
        addIfExists(`src/bin/${b.name}.rs`)
        addIfExists(`src/bin/${b.name}/main.rs`)
      }
    }
  }
  addIfExists('src/main.rs')
  const bin_dir = join(dir, 'src/bin')
  if (existsSync(bin_dir)) {
    try {
      for (const entry of readdirSync(bin_dir, { withFileTypes: true })) {
        if (entry.isFile() && entry.name.endsWith('.rs')) {
          out_set.add(join(bin_dir, entry.name))
        } else if (entry.isDirectory()) {
          const main_rs = join(bin_dir, entry.name, 'main.rs')
          if (existsSync(main_rs)) out_set.add(main_rs)
        }
      }
    } catch (err) {
      if (err?.code !== 'ENOENT') throw err
    }
  }
  return [...out_set]
}

const collectWorkspaceMeta = (parsed_manifests) => {
  const ws_map = new Map()
  for (const { cargo_path, doc } of parsed_manifests) {
    if (!doc.workspace) continue
    const ws_dir = dirname(cargo_path)
    const dep_map = new Map()
    for (const [alias, spec] of Object.entries(
      doc.workspace.dependencies ?? {}
    )) {
      if (typeof spec === 'string') {
        dep_map.set(alias, { pkg: alias, path: '' })
      } else if (spec && typeof spec === 'object') {
        dep_map.set(alias, {
          pkg: spec.package ?? alias,
          path: spec.path ? resolve(ws_dir, spec.path) : ''
        })
      }
    }
    ws_map.set(ws_dir, { dir: ws_dir, dep_map })
  }
  return ws_map
}

const findNearestWorkspace = (crate_dir, ws_map) => {
  let cur = crate_dir
  while (true) {
    if (ws_map.has(cur)) return ws_map.get(cur)
    const parent = dirname(cur)
    if (parent === cur) break
    cur = parent
  }
  return null
}

const extractProdDeps = (doc, crate_dir, ws_meta) => {
  const out_li = []
  const pushTable = (table) => {
    if (!table || typeof table !== 'object') return
    for (const [alias, spec] of Object.entries(table)) {
      let pkg = alias
      let dep_path = ''
      if (spec && typeof spec === 'object') {
        if (spec.workspace) {
          const ws_entry = ws_meta?.dep_map.get(alias)
          pkg = spec.package ?? ws_entry?.pkg ?? alias
          dep_path = ws_entry?.path ?? ''
        } else {
          pkg = spec.package ?? alias
          if (spec.path) dep_path = resolve(crate_dir, spec.path)
        }
      }
      out_li.push({ pkg, dep_path })
    }
  }
  pushTable(doc.dependencies)
  if (doc.target && typeof doc.target === 'object') {
    for (const tcfg of Object.values(doc.target)) {
      if (tcfg && typeof tcfg === 'object') pushTable(tcfg.dependencies)
    }
  }
  return out_li
}

const tarjanScc = (nodes, adj) => {
  let idx = 0
  const index_map = new Map()
  const low_map = new Map()
  const on_stack = new Set()
  const stack = []
  const scc_li = []

  const strongConnect = (v) => {
    index_map.set(v, idx)
    low_map.set(v, idx)
    idx++
    stack.push(v)
    on_stack.add(v)
    for (const w of adj.get(v) ?? []) {
      if (!index_map.has(w)) {
        strongConnect(w)
        low_map.set(v, Math.min(low_map.get(v), low_map.get(w)))
      } else if (on_stack.has(w)) {
        low_map.set(v, Math.min(low_map.get(v), index_map.get(w)))
      }
    }
    if (low_map.get(v) === index_map.get(v)) {
      const comp = []
      while (true) {
        const w = stack.pop()
        on_stack.delete(w)
        comp.push(w)
        if (w === v) break
      }
      if (comp.length > 1) scc_li.push(comp.sort())
    }
  }

  for (const n of nodes) {
    if (!index_map.has(n)) strongConnect(n)
  }
  return scc_li
}

export const topoCheck = (base = ROOT) => {
  const root = resolve(base)
  const layers = loadLayersConfig(root)
  const cargo_path_li = []
  walkCargoFiles(root, root, cargo_path_li)
  const parsed_manifests = []
  const parse_errors = []
  for (const cargo_path of cargo_path_li) {
    try {
      const doc = Bun.TOML.parse(readFileSync(cargo_path, 'utf8'))
      parsed_manifests.push({ cargo_path, doc })
    } catch (err) {
      parse_errors.push({ path: relative(root, cargo_path), err: String(err) })
    }
  }
  const ws_map = collectWorkspaceMeta(parsed_manifests)
  const crate_li = []
  const by_dir = new Map()
  const by_name = new Map()

  for (const { cargo_path, doc } of parsed_manifests) {
    if (!doc.package?.name) continue
    const dir = dirname(cargo_path)
    const rel_dir = relative(root, dir).replaceAll('\\', '/')
    const name = doc.package.name
    const ws_meta = findNearestWorkspace(dir, ws_map)
    const { level, group } = matchLayer(rel_dir, layers.layerSpecLi)
    const is_bench =
      group === 'bench' ||
      rel_dir.includes('/bench/') ||
      name.endsWith('_bench')
    const is_hio_bench =
      rel_dir === 'hio/bench' || rel_dir.startsWith('hio/bench/')
    const src_files = []
    collectRsFiles(join(dir, 'src'), src_files)

    const crate = {
      name,
      dir,
      rel_dir,
      level,
      group,
      is_mock: group === 'mock' || rel_dir.includes('/mock/'),
      is_spi: group === 'spi',
      is_alg: rel_dir.startsWith('alg/'),
      is_bench,
      is_hio_bench,
      is_hio_layer: rel_dir.startsWith('hio/') && !is_hio_bench,
      is_test_crate:
        group === 'anydb-tests' ||
        group === 'anydb-demo' ||
        is_bench ||
        rel_dir.includes('/tests/') ||
        rel_dir.includes('/test/') ||
        rel_dir.startsWith('tests/') ||
        rel_dir.startsWith('test/') ||
        name.endsWith('_test'),
      prod_deps: extractProdDeps(doc, dir, ws_meta),
      internal_prod_deps: [],
      external_prod_deps: [],
      entry_rs_paths: collectEntryRsPaths(dir, doc),
      src_files
    }
    crate_li.push(crate)
    by_dir.set(dir, crate)
    if (!by_name.has(name)) by_name.set(name, [])
    by_name.get(name).push(crate)
  }

  const by_rel = new Map(crate_li.map((c) => [c.rel_dir, c]))
  const prod_adj = new Map()
  for (const c of crate_li) {
    const seen = new Set()
    for (const d of c.prod_deps) {
      let target = null
      if (d.dep_path && by_dir.has(d.dep_path)) target = by_dir.get(d.dep_path)
      else {
        const cand = by_name.get(d.pkg)
        if (cand && cand.length > 0) target = cand[0]
      }
      if (target && target.rel_dir !== c.rel_dir) {
        if (!seen.has(target.rel_dir)) {
          seen.add(target.rel_dir)
          c.internal_prod_deps.push(target.rel_dir)
        }
      } else if (!target) {
        c.external_prod_deps.push(d.pkg)
      }
    }
    prod_adj.set(c.rel_dir, c.internal_prod_deps)
  }

  const cycles = tarjanScc(
    crate_li.map((c) => c.rel_dir),
    prod_adj
  )
  const violations = []
  const facade_violations = []
  const orphan_files = []

  for (const c of crate_li) {
    for (const target_rel of c.internal_prod_deps) {
      const t = by_rel.get(target_rel)
      if (!t) continue
      if ((t.is_mock || t.group === 'dev') && !c.is_test_crate && !c.is_mock) {
        violations.push({
          kind: 'prod_dep_on_mock',
          from: c.rel_dir,
          to: t.rel_dir,
          detail: `${c.name} 生产依赖 ${t.name}`
        })
      }
      if (!c.is_test_crate && !c.is_mock && t.level > c.level) {
        violations.push({
          kind: 'reverse_layer',
          from: c.rel_dir,
          to: t.rel_dir,
          detail: `${c.name}(L${c.level}) -> ${t.name}(L${t.level})`
        })
      }
      if (
        t.name === 'hio' &&
        !c.is_hio_bench &&
        (c.is_hio_layer || c.is_alg || c.is_spi)
      ) {
        facade_violations.push({
          kind: 'facade_hio_dep',
          from: c.rel_dir,
          to: t.rel_dir,
          detail: `${c.name} 依赖门面 hio`
        })
      }
      if (
        layers.frontendGroupSet.has(c.group) &&
        layers.frontendGroupSet.has(t.group) &&
        c.group !== t.group
      ) {
        violations.push({
          kind: 'cross_frontend',
          from: c.rel_dir,
          to: t.rel_dir,
          detail: `${c.group} -> ${t.group}`
        })
      }
      if (c.is_spi && layers.spiForbiddenHioSet.has(t.name)) {
        violations.push({
          kind: 'spi_forbidden_hio',
          from: c.rel_dir,
          to: t.rel_dir,
          detail: `${c.name} 禁止依赖 ${t.name}`
        })
      }
      if (c.is_spi && !t.is_spi && !t.is_alg && t.group !== 'hio-core') {
        const allow_net_tls =
          c.name === 'anydb_spi_net' &&
          (t.group === 'hio-net' || t.group === 'hio-tls')
        if (!allow_net_tls) {
          violations.push({
            kind: 'spi_dep_violation',
            from: c.rel_dir,
            to: t.rel_dir,
            detail: `${c.name} 依赖 ${t.name}(${t.group})`
          })
        }
      }
    }
    if (c.is_spi) {
      scanSpiSourcePurity(root, c, violations, layers)
      for (const ext of c.external_prod_deps) {
        if (layers.spiForbiddenExtSet.has(ext)) {
          violations.push({
            kind: 'spi_forbidden_ext',
            from: c.rel_dir,
            to: ext,
            detail: `${c.name} 依赖禁用外部包 ${ext}`
          })
        }
      }
    }
    if (!c.is_mock && !c.is_bench) {
      orphan_files.push(...findOrphanFiles(root, c))
    }
  }

  return {
    crate_count: crate_li.length,
    parse_errors,
    cycles,
    violations,
    facade_violations,
    orphan_files
  }
}

export default topoCheck

if (import.meta.main) {
  const args = process.argv.slice(2)
  let json = false
  let root = ROOT
  for (let i = 0; i < args.length; i++) {
    const a = args[i]
    if (a === '--json') json = true
    else if (a === '--root' && i + 1 < args.length) root = args[++i]
    else if (a.startsWith('--root=')) root = a.slice(7)
    else if (a === '-h' || a === '--help') {
      console.log('用法: ./tool/topoCheck.js [--root <dir>] [--json]')
      process.exit(0)
    } else {
      console.error('未知选项: ' + a)
      process.exit(2)
    }
  }
  const res = topoCheck(root)
  if (json) {
    console.log(JSON.stringify(res, null, 2))
  } else {
    console.log(
      `拓扑检查完成：crate ${res.crate_count} 个 | 循环 ${res.cycles.length} | R01 违规 ${res.violations.length} | hio 门面违规 ${res.facade_violations.length} | 未挂载孤儿 .rs ${res.orphan_files.length}`
    )
    for (const e of res.parse_errors)
      console.log(`- [parse_error] ${e.path}: ${e.err}`)
    for (const cyc of res.cycles) console.log(`- [cycle] ${cyc.join(' <-> ')}`)
    for (const v of res.violations)
      console.log(`- [${v.kind}] ${v.from} -> ${v.to}（${v.detail}）`)
    for (const f of res.facade_violations) {
      console.log(`- [${f.kind}] ${f.from} -> ${f.to}（${f.detail}）`)
    }
    for (const o of res.orphan_files)
      console.log(`- [orphan_file] ${o.crate}: ${o.file}`)
  }
  const has_err =
    res.parse_errors.length > 0 ||
    res.cycles.length > 0 ||
    res.violations.length > 0 ||
    res.facade_violations.length > 0 ||
    res.orphan_files.length > 0
  if (has_err) process.exit(1)
}
