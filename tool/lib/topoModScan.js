import { readFileSync } from 'node:fs'
import { basename, dirname, join, relative, resolve } from 'node:path'

const PATH_ATTR_RE = /\bpath\s*=\s*"([^"]+)"/g
const INCLUDE_CALL_RE = /^include\s*!\s*\(\s*"([^"]+)"\s*\)/
const MOD_DECL_RE =
  /^(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*([;{])/
const ATTR_START_RE = /^#\s*\[/
const MACRO_DEF_RE = /^macro_rules\s*!\s*([A-Za-z_][A-Za-z0-9_]*)\s*\{/
const MACRO_MOD_PARAM_RE = /\bmod\s+\$[A-Za-z_][A-Za-z0-9_]*\s*;/
const MACRO_CALL_HEAD_RE = /^([A-Za-z_][A-Za-z0-9_]*)\s*!\s*\(/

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
    if (
      (ch === 'p' && src.startsWith('pub', i)) ||
      (ch === 'm' && src.startsWith('mod', i))
    ) {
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
          mod_decls.push({
            name: ident,
            path_attrs: [],
            mod_chain: mc.mod_chain
          })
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
    const is_dir_root =
      fname === 'lib.rs' || fname === 'main.rs' || fname === 'mod.rs'
    let base_dirs = [
      is_dir_root ? file_dir : join(file_dir, basename(fname, '.rs'))
    ]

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
    } catch (err) {
      if (err?.code === 'ENOENT') continue
      throw err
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

export { findOrphanFiles, scanRustModRefs }
