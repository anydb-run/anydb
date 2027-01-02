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

const TEST_ATTR_RE = /^#\[(?:[A-Za-z0-9_]+::)*test\b/
const SHOULD_PANIC_RE = /^#\[should_panic\b/
const IGNORE_ATTR_RE = /^#\[ignore\b/
const CFG_ATTR_RE = /#\[\s*cfg\s*\(([^[\]]+)\)\s*\]/g
const TEST_SEAM_CFG_RE =
  /#\[\s*cfg\s*\([^)]*(?:feature\s*=\s*"(?:test-support|test-hooks|test-util)"|\btest\b)/
const ASSERT_MACRO_RE =
  /\b(?:(?:debug_)?assert(?:_[A-Za-z0-9_]+)?|ensure|panic|unreachable|proptest|quickcheck)\s*!/
const HAS_EXPECT_UNWRAP_RE = /\.(?:expect|unwrap|unwrap_err|expect_err)\s*\(/
const HELPER_ASSERT_NAME_RE =
  /^(?:(?:verify|check|assert|require|expect|ensure|validate|roundtrip|conformance|must|should)(?:_|$)|run_(?:backend|drop_round|txn_backend_case|compact_job_and_verify|mock|width|case|suite|conformance)|replay_)/i
const HELPER_ASSERT_SUFFIX_RE =
  /_(?:verify|check|assert|roundtrip|conformance|parity|matches)$/i
const GENERIC_HELPER_SKIP = new Set(
  'new default clone from into get set put len is_empty push pop ok err unwrap expect run open close read write encode decode parse fmt drop main'.split(
    ' '
  )
)
const RESULT_RET_RE = /\b(?:[A-Za-z0-9_]*(?:Result|Res)|Void|Outcome)\b/
const ASSERT_EQ_HEAD_RE =
  /^(?:assert_eq|debug_assert_eq)\s*!\s*\(([\s\S]+)\)$/
const ASSERT_BOOL_HEAD_RE = /^(?:assert|debug_assert)\s*!\s*\(([\s\S]+)\)$/
const TRUE_TAUTOLOGY_RE = /^assert!\s*\(\s*true\s*(?:,[\s\S]*)?\)$/
const UPPER_CONST_RE = /^(?:[A-Za-z_][A-Za-z0-9_]*::)*[A-Z][A-Z0-9_]{1,}$/
const CONST_LEN_RE =
  /^((?:[A-Za-z_][A-Za-z0-9_]*::)*[A-Z][A-Z0-9_]{1,})\s*\.\s*len\s*\(\s*\)$/
const LITERAL_RE =
  /^(?:true|false|-?(?:0x[0-9a-fA-F_]+|0b[01_]+|\d[\d_]*(?:\.\d+)?)(?:[ui](?:8|16|32|64|128|size)|f(?:32|64))?|"[^"]*"|b"[^"]*")$/
const SIZE_OF_RE = /\b(?:size_of|align_of)\s*::</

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

const splitTopLevelArgs = (inner) => {
  const args = []
  let dp = 0,
    db = 0,
    dc = 0,
    da = 0,
    start = 0
  for (let i = 0; i < inner.length; i++) {
    const ch = inner[i]
    if (ch === '"') {
      i++
      while (i < inner.length && inner[i] !== '"') {
        if (inner[i] === '\\') i++
        i++
      }
      continue
    }
    if (ch === '(') dp++
    else if (ch === ')' && dp > 0) dp--
    else if (ch === '[') db++
    else if (ch === ']' && db > 0) db--
    else if (ch === '{') dc++
    else if (ch === '}' && dc > 0) dc--
    else if (ch === '<' && inner[i + 1] !== '=') da++
    else if (
      ch === '>' &&
      inner[i - 1] !== '-' &&
      inner[i - 1] !== '=' &&
      da > 0
    )
      da--
    else if (ch === ',' && !dp && !db && !dc && !da) {
      args.push(inner.slice(start, i).trim())
      start = i + 1
    }
  }
  const tail = inner.slice(start).trim()
  if (tail) args.push(tail)
  return args
}

const isPureLayoutExpr = (expr) => {
  const cleaned = expr.trim()
  if (!SIZE_OF_RE.test(cleaned)) return false
  const withoutSize = cleaned.replace(
    /\b(?:core::mem::|std::mem::)?(?:size_of|align_of)\s*::\s*<[^>]+>\s*\(\s*\)/g,
    '1'
  )
  return (
    !/\.[a-z_][a-z0-9_]*\s*\(/.test(withoutSize) &&
    !/[a-z_][a-z0-9_]*\s*\(/.test(withoutSize) &&
    !/\b[a-z_][a-z0-9_]*\b/.test(withoutSize)
  )
}

const isConstOrLit = (expr) => {
  const t = expr.trim()
  return LITERAL_RE.test(t) || UPPER_CONST_RE.test(t) || isPureLayoutExpr(t)
}

const extractRustFunctions = (rawText) => {
  const stripped = stripRustCode(rawText, { stripAttrs: false })
  const lines = stripped.split('\n')
  const fns = []
  const fnHeadRe =
    /^(?:pub(?:\s*\([^)]*\))?\s+)?(?:async\s+)?(?:unsafe\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:<[^>]*>)?\s*\(/
  for (let i = 0; i < lines.length; i++) {
    const trimmed = lines[i].trim()
    const m = fnHeadRe.exec(trimmed)
    if (!m) continue
    const attrs = []
    for (let k = i - 1; k >= 0 && k >= i - 12; k--) {
      const prev = lines[k].trim()
      if (!prev) continue
      if (prev.endsWith(';') || prev.endsWith('}') || prev.endsWith('{')) break
      attrs.unshift(prev)
    }
    let pos = 0
    for (let j = 0; j < i; j++) pos += lines[j].length + 1
    let braceIdx = stripped.indexOf('{', pos)
    const semiIdx = stripped.indexOf(';', pos)
    if (braceIdx === -1 || (semiIdx !== -1 && semiIdx < braceIdx)) continue
    let depth = 0,
      endIdx = braceIdx
    while (endIdx < stripped.length) {
      if (stripped[endIdx] === '{') depth++
      else if (stripped[endIdx] === '}') {
        depth--
        if (depth === 0) break
      }
      endIdx++
    }
    const sig = stripped.slice(pos, braceIdx)
    const body = stripped.slice(braceIdx, endIdx + 1)
    const endLine = i + body.split('\n').length - 1
    fns.push({
      name: m[1],
      line: i + 1,
      endLine: endLine + 1,
      attrs,
      sig,
      body
    })
  }
  return fns
}

const extractCallRefs = (body) => {
  const refs = new Set()
  const callRe = /\b([a-z_][a-z0-9_]*)\s*(::\s*<|\()/g
  let m
  while ((m = callRe.exec(body)) !== null) {
    let pos = m.index + m[0].length
    if (m[2].endsWith('<')) {
      let genDepth = 1
      while (pos < body.length && genDepth > 0) {
        if (body[pos] === '<') genDepth++
        else if (body[pos] === '>') genDepth--
        pos++
      }
      while (pos < body.length && /\s/.test(body[pos])) pos++
      if (body[pos] !== '(') continue
      pos++
    }
    refs.add(m[1])
    let depth = 1
    const argStart = pos
    while (pos < body.length && depth > 0) {
      if (body[pos] === '(') depth++
      else if (body[pos] === ')') depth--
      pos++
    }
    const argsText = body.slice(argStart, Math.max(argStart, pos - 1))
    for (const idm of argsText.matchAll(/\b([a-z_][a-z0-9_]*)\b/g)) {
      if (!GENERIC_HELPER_SKIP.has(idm[1])) refs.add(idm[1])
    }
  }
  return refs
}

const hasErrorPropagationBody = (body) => {
  if (
    /\?/.test(body) ||
    /\breturn\s+Err\s*\(|\bErr\s*\([^)]+\)\s*(?:\}|$)/.test(body) ||
    /\.(?:map_err|ok_or|ok_or_else)\s*\(|\b(?:bail|ensure)\s*!/.test(body)
  ) {
    return true
  }
  const inner = body.trim().slice(1, -1).trim()
  return (
    /[A-Za-z0-9_>)]\s*\(\s*[^)]*\)\s*(?:\.await)?$/.test(inner) &&
    !/\bOk\s*\([^)]*\)$/.test(inner)
  )
}

// Zero-dependency test quality audit across all test files of a crate/workspace.
const auditTestFilesCrateZeroDep = (files) => {
  const allFns = []
  const byFileName = new Map()
  const byQualName = new Map()
  const byUniqueName = new Map()
  const hopMap = new Map()
  const pushMap = (m, k, v) => {
    if (!m.has(k)) m.set(k, [])
    m.get(k).push(v)
  }

  for (const { rel, rawText } of files) {
    for (const fn of extractRustFunctions(rawText)) {
      const isTest = fn.attrs.some((a) => TEST_ATTR_RE.test(a))
      const skipTest = fn.attrs.some(
        (a) => SHOULD_PANIC_RE.test(a) || IGNORE_ATTR_RE.test(a)
      )
      const retIdx = fn.sig.indexOf('->')
      const returnsResult =
        retIdx >= 0 && RESULT_RET_RE.test(fn.sig.slice(retIdx))
      const hasDirectAssert =
        ASSERT_MACRO_RE.test(fn.body) ||
        HAS_EXPECT_UNWRAP_RE.test(fn.body) ||
        fn.attrs.some((a) => SHOULD_PANIC_RE.test(a)) ||
        (returnsResult && hasErrorPropagationBody(fn.body))
      const item = {
        ...fn,
        rel,
        isTest,
        skipTest,
        callees: extractCallRefs(fn.body)
      }
      allFns.push(item)
      byFileName.set(`${rel}::${fn.name}`, item)
      pushMap(byQualName, fn.name, item)
      if (!GENERIC_HELPER_SKIP.has(fn.name)) {
        pushMap(byUniqueName, fn.name, item)
      }
      if (hasDirectAssert) hopMap.set(item, 0)
    }
  }

  const calleeHasAssert = (caller, cal, maxHop) => {
    if (HELPER_ASSERT_NAME_RE.test(cal) || HELPER_ASSERT_SUFFIX_RE.test(cal))
      return true
    const sameFile = byFileName.get(`${caller.rel}::${cal}`)
    if (sameFile && (hopMap.get(sameFile) ?? 99) < maxHop) return true
    if ((byQualName.get(cal) ?? []).some((t) => (hopMap.get(t) ?? 99) < maxHop))
      return true
    if (!GENERIC_HELPER_SKIP.has(cal)) {
      const list = byUniqueName.get(cal) ?? []
      if (list.some((t) => (hopMap.get(t) ?? 99) < maxHop)) return true
    }
    return false
  }

  for (let hop = 1; hop <= 2; hop++) {
    for (const fn of allFns) {
      if (hopMap.has(fn)) continue
      for (const cal of fn.callees) {
        if (calleeHasAssert(fn, cal, hop)) {
          hopMap.set(fn, hop)
          break
        }
      }
    }
  }

  const no_assert = []
  const const_tautology = []
  const change_detectors = []
  const macroCallRe = /\b((?:debug_)?assert(?:_eq|_ne)?)\s*!\s*\(/g

  for (const fn of allFns) {
    if (!fn.isTest || fn.skipTest) continue
    let hasHelper = (hopMap.get(fn) ?? 99) <= 2
    if (!hasHelper) {
      for (const cal of fn.callees) {
        if (calleeHasAssert(fn, cal, 3)) {
          hasHelper = true
          break
        }
      }
    }
    if (!hasHelper) {
      no_assert.push({
        file: fn.rel,
        line: fn.line,
        endLine: fn.endLine,
        name: fn.name,
        reason: '无断言或验证调用'
      })
    }
    const bodyLines = fn.body.split('\n')
    for (let offset = 0; offset < bodyLines.length; offset++) {
      const ln = bodyLines[offset]
      macroCallRe.lastIndex = 0
      let mm
      while ((mm = macroCallRe.exec(ln)) !== null) {
        let start = mm.index + mm[0].length - 1
        let depth = 0,
          end = start
        const slice = bodyLines.slice(offset).join('\n')
        while (end < slice.length) {
          if (slice[end] === '(') depth++
          else if (slice[end] === ')') {
            depth--
            if (depth === 0) break
          }
          end++
        }
        const mtxt = slice
          .slice(mm.index, end + 1)
          .replace(/\s+/g, ' ')
          .trim()
        const hitLine = fn.line + offset
        if (TRUE_TAUTOLOGY_RE.test(mtxt)) {
          const_tautology.push({ file: fn.rel, line: hitLine, name: fn.name })
          continue
        }
        const eqM = ASSERT_EQ_HEAD_RE.exec(mtxt)
        if (eqM) {
          const args = splitTopLevelArgs(eqM[1])
          if (args.length >= 2) {
            const a = args[0].trim(),
              b = args[1].trim()
            if (isConstOrLit(a) && isConstOrLit(b)) {
              const_tautology.push({
                file: fn.rel,
                line: hitLine,
                name: fn.name
              })
            }
            const clA = CONST_LEN_RE.exec(a),
              clB = CONST_LEN_RE.exec(b)
            if ((clA && LITERAL_RE.test(b)) || (clB && LITERAL_RE.test(a))) {
              change_detectors.push({
                file: fn.rel,
                line: hitLine,
                name: fn.name,
                kind: 'const_len',
                detail: '常量切片长度变更探测器'
              })
            } else if (
              (UPPER_CONST_RE.test(a) && LITERAL_RE.test(b)) ||
              (UPPER_CONST_RE.test(b) && LITERAL_RE.test(a))
            ) {
              change_detectors.push({
                file: fn.rel,
                line: hitLine,
                name: fn.name,
                kind: 'const_literal',
                detail: '常量字面值变更探测器'
              })
            }
          }
          continue
        }
        const boolM = ASSERT_BOOL_HEAD_RE.exec(mtxt)
        if (boolM) {
          const args = splitTopLevelArgs(boolM[1])
          const cmp = args[0]?.match(/^(.+?)\s*(?:==|!=|<=|>=|<|>)\s*(.+)$/)
          if (cmp && isConstOrLit(cmp[1]) && isConstOrLit(cmp[2])) {
            const_tautology.push({ file: fn.rel, line: hitLine, name: fn.name })
          }
        }
      }
    }
  }

  return { no_assert, const_tautology, change_detectors }
}

const auditTestFileZeroDep = (rel, rawText) =>
  auditTestFilesCrateZeroDep([{ rel, rawText }])

export {
  ICODE_DEFAULT_RE,
  REDLINE_PATTERN_MAP,
  SWALLOW_BREAKDOWN_PATTERNS,
  auditTestFileZeroDep,
  auditTestFilesCrateZeroDep,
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
