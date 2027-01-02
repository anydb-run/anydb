// Zero-dependency Rust source scanner for fastGate and ratchet checks.
// Preserves newline positions when stripping comments, literals, and attributes.
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { join, relative } from 'node:path'

const SKIP_DIRS = new Set([
  'target',
  '.git',
  'node_modules',
  'workerd',
  'i18n',
  'issue'
])

const REDLINE_PATTERN_MAP = {
  allow_attr: /#\s*!?\s*\[\s*allow\s*\(/,
  expect_attr: /#\s*!?\s*\[\s*expect\s*\(/,
  doc_hidden: /#\s*\[\s*doc\s*\(\s*hidden\s*\)\s*\]/,
  std_hashmap: /\bstd::collections::(?:HashMap|HashSet)\b/,
  panic_unwrap: /\.(?:unwrap|expect)\s*\(|\b(?:panic|todo|println|dbg)\s*!/,
  pub_test_mod: /\bpub(?:\s*\([^)]*\))?\s+(?:mod|fn)\s+__test_[A-Za-z0-9_]*/
}

const SWALLOW_BREAKDOWN_PATTERNS = [
  ['let_underscore', /\blet\s+_\s*=/],
  ['dot_ok', /\.ok\s*\(/],
  ['unwrap_or', /\.unwrap_or\s*\(/],
  ['unwrap_or_default', /\.unwrap_or_default\s*\(/],
  ['err_wildcard', /\bErr\s*\(\s*_\s*\)/]
]

const ICODE_DEFAULT_RE = /#\s*\[\s*icode\s*\([^)]*\bdefault\b/

const CFG_ATTR_RE = /#\[\s*cfg\s*\(([^[\]]+)\)\s*\]/g
const TEST_SEAM_CFG_RE =
  /#\[\s*cfg\s*\([^)]*(?:feature\s*=\s*"(?:test-support|test-hooks|test-util)"|\btest\b)/

const walkFiles = (dir, pred, acc = [], opt = null) => {
  if (!existsSync(dir)) return acc
  const skipDirs = opt?.skipDirs ?? SKIP_DIRS
  for (const ent of readdirSync(dir, { withFileTypes: true })) {
    const name = ent.name
    if (skipDirs.has(name)) continue
    const full = join(dir, name)
    if (ent.isDirectory()) {
      walkFiles(full, pred, acc, opt)
    } else if (ent.isFile() && pred(full, name)) {
      acc.push(full)
    }
  }
  return acc
}

const modKeyOf = (rel) => {
  const parts = rel.split('/')
  return parts.length >= 2 && parts[1] !== 'src' && parts[1] !== 'tests'
    ? `${parts[0]}/${parts[1]}`
    : parts[0]
}

const isWorkerdUpstream = (rel) =>
  rel === 'worker/workerd' || rel.startsWith('worker/workerd/')
const isWorkerdAdapterRel = (rel) => rel.startsWith('worker/workerd/anydb/rs/')

const isProdSrcRel = (rel) => {
  if (isWorkerdUpstream(rel) && !isWorkerdAdapterRel(rel)) return false
  if (
    rel.startsWith('sh/') ||
    rel.includes('/tests/') ||
    rel.startsWith('tests/') ||
    rel.includes('/benches/') ||
    rel.startsWith('benches/') ||
    rel.includes('/mock/') ||
    rel.startsWith('mock/')
  ) {
    return false
  }
  return rel.includes('/src/') || rel.startsWith('src/')
}

const isTestRel = (rel) => {
  if (isWorkerdUpstream(rel) && !isWorkerdAdapterRel(rel)) return false
  if (rel.startsWith('sh/')) return false
  return rel.includes('/tests/') || rel.startsWith('tests/')
}

const isBenchOrTestRel = (rel) =>
  isTestRel(rel) ||
  rel.includes('/mock/') ||
  rel.startsWith('mock/') ||
  rel.includes('/demo/') ||
  rel.startsWith('demo/') ||
  rel.includes('/benches/') ||
  rel.startsWith('benches/') ||
  rel.includes('_bench/src/') ||
  rel.includes('/bench/src/') ||
  rel.startsWith('bench/')

const countFileLines = (text) => {
  if (!text) return 0
  let count = 0
  for (let i = 0; i < text.length; i++) {
    if (text.charCodeAt(i) === 10) count++
  }
  return text.endsWith('\n') ? count : count + 1
}

const walkAnydbRsFiles = (anydbDir, opt = {}) => {
  const kind = opt.kind ?? 'all'
  const includeWorkerdAdapter = opt.includeWorkerdAdapter !== false
  const out = []
  const skip = new Set([
    'target',
    '.git',
    'node_modules',
    'workerd',
    'i18n',
    'issue',
    'sh',
    ...(kind === 'src' ? ['tests', 'benches', 'mock'] : [])
  ])
  for (const fp of walkFiles(anydbDir, (_, n) => n.endsWith('.rs'), [], {
    skipDirs: skip
  })) {
    const rel = relative(anydbDir, fp).replaceAll('\\', '/')
    const isSrc = isProdSrcRel(rel)
    const isTest = isTestRel(rel)
    if (kind === 'src' && !isSrc) continue
    if (kind === 'tests' && !isTest) continue
    if (kind === 'all' && !isSrc && !isTest) continue
    out.push({ fp, rel })
  }
  const adapterDir = join(anydbDir, 'worker/workerd/anydb/rs')
  if (includeWorkerdAdapter && existsSync(adapterDir)) {
    const seen = new Set(out.map((x) => x.rel))
    for (const fp of walkFiles(adapterDir, (_, n) => n.endsWith('.rs'))) {
      const rel = relative(anydbDir, fp).replaceAll('\\', '/')
      if (seen.has(rel)) continue
      const isSrc = isProdSrcRel(rel)
      const isTest = isTestRel(rel)
      if (kind === 'src' && !isSrc) continue
      if (kind === 'tests' && !isTest) continue
      if (kind === 'all' && !isSrc && !isTest) continue
      out.push({ fp, rel })
    }
  }
  out.sort((a, b) => a.rel.localeCompare(b.rel))
  return out
}

const skipRustStringAt = (text, idx) => {
  const n = text.length
  const ch = text[idx]
  const prevOk = idx === 0 || !/[a-zA-Z0-9_]/.test(text[idx - 1])
  if (
    (ch === 'r' || ((ch === 'b' || ch === 'c') && text[idx + 1] === 'r')) &&
    prevOk
  ) {
    let j = ch === 'r' ? idx + 1 : idx + 2
    let hashes = 0
    while (j < n && text[j] === '#') {
      hashes++
      j++
    }
    if (text[j] === '"') {
      j++
      let nl = ''
      while (j < n) {
        if (text[j] === '"') {
          let k = j + 1
          let matched = 0
          while (matched < hashes && k < n && text[k] === '#') {
            matched++
            k++
          }
          if (matched === hashes) return [k, nl]
        }
        if (text[j] === '\n') nl += '\n'
        j++
      }
      return [j, nl]
    }
  }
  if (
    ch === '"' ||
    ((ch === 'b' || ch === 'c') && text[idx + 1] === '"' && prevOk)
  ) {
    let j = ch === '"' ? idx + 1 : idx + 2
    let nl = ''
    while (j < n && text[j] !== '"') {
      if (text[j] === '\\') {
        if (text[j + 1] === '\n') nl += '\n'
        j += 2
        continue
      }
      if (text[j] === '\n') nl += '\n'
      j++
    }
    if (j < n) j++
    return [j, nl]
  }
  return null
}

const skipRustCharAt = (text, idx) => {
  const n = text.length
  const ch = text[idx]
  const prevOk = idx === 0 || !/[a-zA-Z0-9_]/.test(text[idx - 1])
  if (ch === "'" || (ch === 'b' && text[idx + 1] === "'" && prevOk)) {
    let j = ch === 'b' ? idx + 2 : idx + 1
    if (text[j] === '\\') {
      if (j + 1 >= n || text[j + 1] === '\n') return null
      j += 2
      while (j < n && text[j] !== "'" && text[j] !== '\n') j++
      if (text[j] === "'") return j + 1
    } else if (
      j + 1 < n &&
      text[j] !== "'" &&
      text[j] !== '\n' &&
      text[j + 1] === "'"
    ) {
      return j + 2
    }
  }
  return null
}

// Strip comments, string/char literals, and optionally attributes while preserving line numbers.
const stripRustCode = (text, { stripAttrs = false } = {}) => {
  const n = text.length
  let out = ''
  let i = 0
  while (i < n) {
    const ch = text[i]
    if (ch === '/' && text[i + 1] === '/') {
      while (i < n && text[i] !== '\n') i++
      continue
    }
    if (ch === '/' && text[i + 1] === '*') {
      let d = 1
      i += 2
      while (i < n && d > 0) {
        if (text[i] === '/' && text[i + 1] === '*') {
          d++
          i += 2
        } else if (text[i] === '*' && text[i + 1] === '/') {
          d--
          i += 2
        } else {
          if (text[i] === '\n') out += '\n'
          i++
        }
      }
      continue
    }
    const str = skipRustStringAt(text, i)
    if (str) {
      out += `""${str[1]}`
      i = str[0]
      continue
    }
    const chEnd = skipRustCharAt(text, i)
    if (chEnd !== null) {
      out += "' '"
      i = chEnd
      continue
    }
    if (
      stripAttrs &&
      ch === '#' &&
      (text[i + 1] === '[' || (text[i + 1] === '!' && text[i + 2] === '['))
    ) {
      let j = text[i + 1] === '!' ? i + 3 : i + 2
      let depth = 1
      while (j < n && depth > 0) {
        if (text[j] === '/' && text[j + 1] === '/') {
          while (j < n && text[j] !== '\n') j++
          continue
        }
        if (text[j] === '/' && text[j + 1] === '*') {
          let d = 1
          j += 2
          while (j < n && d > 0) {
            if (text[j] === '/' && text[j + 1] === '*') {
              d++
              j += 2
            } else if (text[j] === '*' && text[j + 1] === '/') {
              d--
              j += 2
            } else {
              if (text[j] === '\n') out += '\n'
              j++
            }
          }
          continue
        }
        const astr = skipRustStringAt(text, j)
        if (astr) {
          out += astr[1]
          j = astr[0]
          continue
        }
        const achEnd = skipRustCharAt(text, j)
        if (achEnd !== null) {
          j = achEnd
          continue
        }
        if (text[j] === '[') depth++
        else if (text[j] === ']') depth--
        else if (text[j] === '\n') out += '\n'
        j++
      }
      i = j
      continue
    }
    out += ch
    i++
  }
  return out
}

const hasCfgTestAttr = (strippedLine) => {
  CFG_ATTR_RE.lastIndex = 0
  let m
  while ((m = CFG_ATTR_RE.exec(strippedLine)) !== null) {
    const body = m[1].replace(/\bnot\s*\(\s*test\s*\)/g, '')
    if (/(?<![-_"])\btest\b(?![-_"])/.test(body)) return true
  }
  return false
}

const hasReasonAnnotation = (rawLines, idx) => {
  const cur = rawLines[idx] ?? ''
  if (/\/\/\s*reason\s*:/.test(cur)) return true
  for (let back = 1; back <= 2 && idx - back >= 0; back++) {
    const prev = (rawLines[idx - back] ?? '').trim()
    if (!prev.startsWith('//')) break
    if (/^\/\/\s*reason\s*:/.test(prev)) return true
  }
  return false
}

const isGatedTestSeam = (rawLines, idx) => {
  const attrLines = []
  for (let back = 1; back <= 12 && idx - back >= 0; back++) {
    const prev = (rawLines[idx - back] ?? '').trim()
    if (!prev || prev.startsWith('//')) continue
    if (prev.endsWith(';') || prev.endsWith('}') || prev.endsWith('{')) break
    attrLines.unshift(prev)
  }
  return TEST_SEAM_CFG_RE.test(attrLines.join('\n'))
}

const classifyClippyConfig = (rel, rawTxt) => {
  if (isWorkerdUpstream(rel)) return 'upstream_workerd'
  if (rel.startsWith('sh/init/')) return 'init_template'
  let cfg = {}
  try {
    cfg = Bun.TOML.parse(rawTxt)
  } catch {
    return 'parse_error'
  }
  const disallowedTypes = Array.isArray(cfg['disallowed-types'])
    ? cfg['disallowed-types']
    : []
  const typePaths = disallowedTypes
    .map((entry) => (typeof entry === 'string' ? entry : entry?.path))
    .filter((p) => typeof p === 'string')
  const hasArc = typePaths.some((p) => p.includes('::Arc'))
  const hasMutex = typePaths.some((p) => p.includes('::Mutex'))
  const hasParkingLot = typePaths.some((p) => p.startsWith('parking_lot::'))
  const hasAtomic = typePaths.some((p) => p.includes('::atomic::'))
  const hasStdHash = typePaths.some(
    (p) => p.includes('HashMap') || p.includes('HashSet')
  )
  const hasMethods =
    Array.isArray(cfg['disallowed-methods']) &&
    cfg['disallowed-methods'].length > 0
  const hasMacros =
    Array.isArray(cfg['disallowed-macros']) &&
    cfg['disallowed-macros'].length > 0
  const hasThresholds = cfg['too-many-arguments-threshold'] !== undefined
  if (
    hasArc &&
    hasMutex &&
    hasParkingLot &&
    hasAtomic &&
    hasStdHash &&
    hasMethods &&
    hasMacros &&
    hasThresholds
  ) {
    return 'full_policy'
  }
  if (
    !hasParkingLot &&
    hasArc &&
    hasMutex &&
    hasAtomic &&
    hasStdHash &&
    hasMethods &&
    hasMacros &&
    hasThresholds
  ) {
    return 'hio_workspace_policy'
  }
  if (
    (hasMethods || hasMacros || hasThresholds) &&
    !(hasArc && hasMutex && hasAtomic)
  ) {
    return 'crate_exemption_override'
  }
  const onlyHashSet =
    hasStdHash &&
    !hasArc &&
    !hasMutex &&
    !hasParkingLot &&
    !hasAtomic &&
    !hasMethods &&
    !hasMacros &&
    !hasThresholds
  return onlyHashSet ? 'truncated_hash_only' : 'other_custom'
}

export {
  ICODE_DEFAULT_RE,
  REDLINE_PATTERN_MAP,
  SWALLOW_BREAKDOWN_PATTERNS,
  classifyClippyConfig,
  countFileLines,
  hasCfgTestAttr,
  hasReasonAnnotation,
  isBenchOrTestRel,
  isGatedTestSeam,
  isProdSrcRel,
  isTestRel,
  isWorkerdAdapterRel,
  isWorkerdUpstream,
  modKeyOf,
  stripRustCode,
  walkAnydbRsFiles,
  walkFiles
}
