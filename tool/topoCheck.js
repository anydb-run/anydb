#!/usr/bin/env bun
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { basename, dirname, join, relative, resolve } from 'node:path'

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
const LAYER_SPEC_LI = [
  ['alg/base', 0, 'alg-base'],
  ['alg/hash', 0, 'alg-hash'],
  ['alg/struct', 1, 'alg-struct'],
  ['alg/cache', 1, 'alg-cache'],
  ['alg/sketch', 1, 'alg-sketch'],
  ['alg/net', 1, 'alg-net'],
  ['alg/text', 1, 'alg-text'],
  ['alg/codec/byte_b64', 1, 'alg-codec'],
  ['alg/codec/byte_varint', 1, 'alg-codec'],
  ['alg/codec/civil_date', 1, 'alg-codec'],
  ['alg/codec/crc32c_simd', 1, 'alg-codec'],
  ['alg/codec/x509_lite', 1, 'alg-codec'],
  ['alg/codec', 2, 'alg-codec'],
  ['alg/dist', 3, 'alg-dist'],
  ['hio/core', 1, 'hio-core'],
  ['hio/driver', 2, 'hio-driver'],
  ['hio/tls', 3, 'hio-tls'],
  ['hio/net', 4, 'hio-net'],
  ['hio/rpc', 5, 'hio-rpc'],
  ['hio/http', 6, 'hio-http'],
  ['hio', 7, 'hio'],
  ['spi', 4, 'spi'],
  ['mock', 4, 'mock'],
  ['core', 8, 'anydb-type'],
  ['type', 8, 'anydb-type'],
  ['obj/common', 5, 'anydb-obj'],
  ['obj', 8, 'anydb-obj'],
  ['cache', 5, 'anydb-cache'],
  ['cluster', 8, 'anydb-cluster'],
  ['compact', 5, 'anydb-compact'],
  ['kv', 9, 'anydb-kv'],
  ['engine/runtime', 12, 'anydb-app'],
  ['engine', 9, 'anydb-rel'],
  ['rel', 9, 'anydb-rel'],
  ['sql', 10, 'anydb-sql'],
  ['plugin', 9, 'anydb-plugin'],
  ['net', 9, 'anydb-net'],
  ['cron', 5, 'anydb-cron'],
  ['tenant', 10, 'anydb-tenant'],
  ['worker', 10, 'anydb-worker'],
  ['mail', 10, 'anydb-mail'],
  ['dns', 10, 'anydb-dns'],
  ['proto/s3', 11, 'anydb-s3'],
  ['proto/mail', 10, 'anydb-mail'],
  ['proto/dns', 10, 'anydb-dns'],
  ['db/pg', 11, 'anydb-pg'],
  ['db/valkey', 11, 'anydb-valkey'],
  ['app/tests', 13, 'anydb-tests'],
  ['app/demo', 13, 'anydb-demo'],
  ['app/dev', 12, 'dev'],
  ['app', 12, 'anydb-app'],
  ['tests', 13, 'anydb-tests'],
  ['demo', 13, 'anydb-demo'],
  ['dev', 12, 'dev'],
  ['bench', 14, 'bench']
]

const FRONTEND_GROUP_SET = new Set([
  'anydb-s3',
  'anydb-pg',
  'anydb-valkey',
  'anydb-mail',
  'anydb-dns'
])

const SPI_FORBIDDEN_EXT_SET = new Set([
  'serde',
  'serde_json',
  'sonic-rs',
  'sonic_rs'
])

const PATH_ATTR_RE = /\bpath\s*=\s*"([^"]+)"/g
const INCLUDE_CALL_RE = /^include\s*!\s*\(\s*"([^"]+)"\s*\)/
const MOD_DECL_RE = /^(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*([;{])/
const ATTR_START_RE = /^#\s*\[/
const MACRO_DEF_RE = /^macro_rules\s*!\s*([A-Za-z_][A-Za-z0-9_]*)\s*\{/
const MACRO_MOD_PARAM_RE = /\bmod\s+\$[A-Za-z_][A-Za-z0-9_]*\s*;/
const MACRO_CALL_HEAD_RE = /^([A-Za-z_][A-Za-z0-9_]*)\s*!\s*\(/

const matchLayer = (rel_dir) => {
  for (const [prefix, level, group] of LAYER_SPEC_LI) {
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
  } catch {
    return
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
  } catch {
    return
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
    } catch {
      // Ignore unreadable src/bin
    }
  }
  return [...out_set]
}

const collectWorkspaceMeta = (cargo_path_li) => {
  const ws_map = new Map()
  for (const cargo_path of cargo_path_li) {
    let doc
    try {
      doc = Bun.TOML.parse(readFileSync(cargo_path, 'utf8'))
    } catch {
      continue
    }
    if (!doc.workspace) continue
    const ws_dir = dirname(cargo_path)
    const dep_map = new Map()
    for (const [alias, spec] of Object.entries(doc.workspace.dependencies ?? {})) {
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

const readBalancedBracket = (src, start_idx) => {
  let depth = 0
  let i = start_idx
  const n = src.length
  while (i < n) {
    const ch = src[i]
    if (ch === '"') {
      i++
      while (i < n && src[i] !== '"') {
        if (src[i] === '\\') i++
        i++
      }
    } else if (ch === '[') {
      depth++
    } else if (ch === ']') {
      depth--
      if (depth === 0) return i + 1
    }
    i++
  }
  return n
}

const skipStringOrComment = (src, i) => {
  const n = src.length
  const ch = src[i]
  const nx = src[i + 1]
  if (ch === '/' && nx === '/') {
    while (i < n && src[i] !== '\n') i++
    return i
  }
  if (ch === '/' && nx === '*') {
    let depth = 1
    i += 2
    while (i < n && depth > 0) {
      if (src[i] === '/' && src[i + 1] === '*') {
        depth++
        i += 2
      } else if (src[i] === '*' && src[i + 1] === '/') {
        depth--
        i += 2
      } else {
        i++
      }
    }
    return i
  }
  if (ch === 'r' && (nx === '"' || nx === '#')) {
    let hashes = 0
    let j = i + 1
    while (j < n && src[j] === '#') {
      hashes++
      j++
    }
    if (j < n && src[j] === '"') {
      const close = '"' + '#'.repeat(hashes)
      const end = src.indexOf(close, j + 1)
      return end === -1 ? n : end + close.length
    }
  }
  if (ch === '"') {
    i++
    while (i < n && src[i] !== '"') {
      if (src[i] === '\\') i++
      i++
    }
    return i + 1
  }
  if (ch === "'") {
    if (nx === '\\') {
      i += 2
      while (i < n && src[i] !== "'") i++
      return i + 1
    }
    if (i + 2 < n && src[i + 2] === "'") return i + 3
  }
  return -1
}

const readBalancedDelim = (src, start_idx, open_ch, close_ch) => {
  let depth = 0
  let i = start_idx
  const n = src.length
  while (i < n) {
    const skipped = skipStringOrComment(src, i)
    if (skipped !== -1) {
      i = skipped
      continue
    }
    const ch = src[i]
    if (ch === open_ch) depth++
    else if (ch === close_ch) {
      depth--
      if (depth === 0) return i + 1
    }
    i++
  }
  return n
}

// Lightweight linear scanner for mod declarations, #[path = "..."], include!("..."), and mod-mounting macro_rules!
const scanRustModRefs = (src) => {
  const mod_decls = []
  const includes = []
  const mod_macros = new Set()
  const macro_calls = []
  const mod_stack = []
  let pending_paths = []
  let brace_depth = 0
  let i = 0
  const n = src.length

  while (i < n) {
    const ch = src[i]
    if (ch === ' ' || ch === '\t' || ch === '\r' || ch === '\n') {
      i++
      continue
    }
    const skipped = skipStringOrComment(src, i)
    if (skipped !== -1) {
      i = skipped
      continue
    }
    if (ch === '{') {
      brace_depth++
      pending_paths = []
      i++
      continue
    }
    if (ch === '}') {
      brace_depth = Math.max(0, brace_depth - 1)
      while (mod_stack.length > 0 && mod_stack.at(-1).depth > brace_depth) {
        mod_stack.pop()
      }
      pending_paths = []
      i++
      continue
    }
    if (ch === '#') {
      const rest = src.slice(i, i + 8)
      if (ATTR_START_RE.test(rest)) {
        const bracket_idx = src.indexOf('[', i)
        if (bracket_idx !== -1) {
          const end_idx = readBalancedBracket(src, bracket_idx)
          const attr_text = src.slice(bracket_idx, end_idx)
          for (const pm of attr_text.matchAll(PATH_ATTR_RE)) {
            if (pm[1]) pending_paths.push(pm[1])
          }
          i = end_idx
          continue
        }
      }
    }
    if (ch === 'm' && src.startsWith('macro_rules', i)) {
      const prev = i > 0 ? src[i - 1] : ' '
      if (!/[A-Za-z0-9_]/.test(prev)) {
        const mdm = MACRO_DEF_RE.exec(src.slice(i, i + 160))
        if (mdm) {
          const open_idx = src.indexOf('{', i)
          const end_idx = readBalancedDelim(src, open_idx, '{', '}')
          const body = src.slice(open_idx, end_idx)
          if (MACRO_MOD_PARAM_RE.test(body)) mod_macros.add(mdm[1])
          i = end_idx
          continue
        }
      }
    }
    if (ch === 'i' && src.startsWith('include', i)) {
      const prev = i > 0 ? src[i - 1] : ' '
      if (!/[A-Za-z0-9_]/.test(prev)) {
        const im = INCLUDE_CALL_RE.exec(src.slice(i, i + 260))
        if (im) {
          includes.push(im[1])
          i += im[0].length
          continue
        }
      }
    }
    if ((ch === 'p' && src.startsWith('pub', i)) || (ch === 'm' && src.startsWith('mod', i))) {
      const prev = i > 0 ? src[i - 1] : ' '
      if (!/[A-Za-z0-9_]/.test(prev)) {
        const mm = MOD_DECL_RE.exec(src.slice(i, i + 160))
        if (mm) {
          const name = mm[1]
          const delim = mm[2]
          const path_attrs = pending_paths
          pending_paths = []
          if (delim === ';') {
            mod_decls.push({
              name,
              path_attrs,
              mod_chain: mod_stack.map((m) => ({
                name: m.name,
                path_attrs: m.path_attrs
              }))
            })
            i += mm[0].length
            continue
          }
          brace_depth++
          mod_stack.push({ name, path_attrs, depth: brace_depth })
          i += mm[0].length
          continue
        }
      }
    }
    if (/[A-Za-z_]/.test(ch)) {
      const prev = i > 0 ? src[i - 1] : ' '
      if (!/[A-Za-z0-9_]/.test(prev)) {
        const cm = MACRO_CALL_HEAD_RE.exec(src.slice(i, i + 100))
        if (cm && cm[1] !== 'include' && cm[1] !== 'macro_rules') {
          const open_idx = i + cm[0].length - 1
          const end_idx = readBalancedDelim(src, open_idx, '(', ')')
          const args = src.slice(open_idx + 1, end_idx - 1)
          macro_calls.push({
            name: cm[1],
            args,
            mod_chain: mod_stack.map((m) => ({
              name: m.name,
              path_attrs: m.path_attrs
            }))
          })
          i = end_idx
          continue
        }
      }
    }
    // Reset pending #[path] attributes on non-attribute statements/items
    if (ch === ';') pending_paths = []
    i++
  }
  if (mod_macros.size > 0) {
    for (const mc of macro_calls) {
      if (!mod_macros.has(mc.name)) continue
      for (const part of mc.args.split(',')) {
        const ident = part.trim()
        if (/^[a-z_][a-z0-9_]*$/.test(ident)) {
          mod_decls.push({ name: ident, path_attrs: [], mod_chain: mc.mod_chain })
        }
      }
    }
  }
  return { mod_decls, includes }
}

const findOrphanFiles = (root_dir, crate) => {
  if (crate.src_files.length === 0) return []
  const by_abs = new Set(crate.src_files.map((f) => resolve(f)))
  const visited = new Set()
  const stack = []
  for (const ep of crate.entry_rs_paths) {
    const abs = resolve(ep)
    if (by_abs.has(abs) && !visited.has(abs)) {
      visited.add(abs)
      stack.push({ file_abs: abs, owner_abs: abs })
    }
  }
  if (stack.length === 0) return []

  const resolveCandidates = (file_abs, decl) => {
    const file_dir = dirname(file_abs)
    const fname = basename(file_abs)
    const is_dir_root = fname === 'lib.rs' || fname === 'main.rs' || fname === 'mod.rs'
    let base_dirs = [is_dir_root ? file_dir : join(file_dir, basename(fname, '.rs'))]

    for (const seg of decl.mod_chain) {
      const next_dirs = []
      if (seg.path_attrs.length > 0) {
        for (const p of seg.path_attrs) {
          for (const bd of base_dirs) next_dirs.push(resolve(bd, p))
          next_dirs.push(resolve(file_dir, p))
        }
      } else {
        for (const bd of base_dirs) next_dirs.push(join(bd, seg.name))
      }
      base_dirs = next_dirs
    }

    const cand = []
    if (decl.path_attrs.length > 0) {
      for (const p of decl.path_attrs) {
        for (const bd of base_dirs) cand.push(resolve(bd, p))
        cand.push(resolve(file_dir, p))
      }
    } else {
      for (const bd of base_dirs) {
        cand.push(join(bd, `${decl.name}.rs`))
        cand.push(join(bd, decl.name, 'mod.rs'))
      }
    }
    return cand
  }

  while (stack.length > 0) {
    const { file_abs: cur_abs, owner_abs } = stack.pop()
    let src
    try {
      src = readFileSync(cur_abs, 'utf8')
    } catch {
      continue
    }
    const { mod_decls, includes } = scanRustModRefs(src)
    for (const decl of mod_decls) {
      for (const cand of resolveCandidates(owner_abs, decl)) {
        if (by_abs.has(cand) && !visited.has(cand)) {
          visited.add(cand)
          stack.push({ file_abs: cand, owner_abs: cand })
        }
      }
    }
    const file_dir = dirname(cur_abs)
    const owner_dir = dirname(owner_abs)
    for (const inc of includes) {
      for (const cand of [resolve(file_dir, inc), resolve(owner_dir, inc)]) {
        if (by_abs.has(cand) && !visited.has(cand)) {
          visited.add(cand)
          // include! splices tokens into the owner module file, keeping owner_abs for nested mod resolution
          stack.push({ file_abs: cand, owner_abs })
        }
      }
    }
  }

  const orphans = []
  for (const abs of by_abs) {
    if (!visited.has(abs)) {
      orphans.push({
        crate: crate.name,
        rel_dir: crate.rel_dir,
        file: relative(root_dir, abs).replaceAll('\\', '/')
      })
    }
  }
  return orphans.sort((a, b) => a.file.localeCompare(b.file))
}

export const topoCheck = (base = ROOT) => {
  const root = resolve(base)
  const cargo_path_li = []
  walkCargoFiles(root, root, cargo_path_li)
  const ws_map = collectWorkspaceMeta(cargo_path_li)
  const crate_li = []
  const by_dir = new Map()
  const by_name = new Map()
  const parse_errors = []

  for (const cargo_path of cargo_path_li) {
    let doc
    try {
      doc = Bun.TOML.parse(readFileSync(cargo_path, 'utf8'))
    } catch (err) {
      parse_errors.push({ path: relative(root, cargo_path), err: String(err) })
      continue
    }
    if (!doc.package?.name) continue
    const dir = dirname(cargo_path)
    const rel_dir = relative(root, dir).replaceAll('\\', '/')
    const name = doc.package.name
    const ws_meta = findNearestWorkspace(dir, ws_map)
    const { level, group } = matchLayer(rel_dir)
    const is_bench = group === 'bench' || rel_dir.includes('/bench/') || name.endsWith('_bench')
    const is_hio_bench = rel_dir === 'hio/bench' || rel_dir.startsWith('hio/bench/')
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
      if (t.name === 'hio' && !c.is_hio_bench && (c.is_hio_layer || c.is_alg || c.is_spi)) {
        facade_violations.push({
          kind: 'facade_hio_dep',
          from: c.rel_dir,
          to: t.rel_dir,
          detail: `${c.name} 依赖门面 hio`
        })
      }
      if (
        FRONTEND_GROUP_SET.has(c.group) &&
        FRONTEND_GROUP_SET.has(t.group) &&
        c.group !== t.group
      ) {
        violations.push({
          kind: 'cross_frontend',
          from: c.rel_dir,
          to: t.rel_dir,
          detail: `${c.group} -> ${t.group}`
        })
      }
      if (c.is_spi && !t.is_spi && !t.is_alg && t.group !== 'hio-core') {
        const allow_net_tls =
          c.name === 'anydb_spi_net' && (t.group === 'hio-net' || t.group === 'hio-tls')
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
      for (const ext of c.external_prod_deps) {
        if (SPI_FORBIDDEN_EXT_SET.has(ext)) {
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
    for (const e of res.parse_errors) console.log(`- [parse_error] ${e.path}: ${e.err}`)
    for (const cyc of res.cycles) console.log(`- [cycle] ${cyc.join(' <-> ')}`)
    for (const v of res.violations) console.log(`- [${v.kind}] ${v.from} -> ${v.to}（${v.detail}）`)
    for (const f of res.facade_violations) {
      console.log(`- [${f.kind}] ${f.from} -> ${f.to}（${f.detail}）`)
    }
    for (const o of res.orphan_files) console.log(`- [orphan_file] ${o.crate}: ${o.file}`)
  }
  const has_err =
    res.parse_errors.length > 0 ||
    res.cycles.length > 0 ||
    res.violations.length > 0 ||
    res.facade_violations.length > 0 ||
    res.orphan_files.length > 0
  if (has_err) process.exit(1)
}
