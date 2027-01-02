// Zero-dependency Rust test-quality auditor (no_assert, const_tautology, change_detectors).
import { stripRustCode } from './rustScan.js'

const TEST_ATTR_RE = /^#\[(?:[A-Za-z0-9_]+::)*test\b/
const SHOULD_PANIC_RE = /^#\[should_panic\b/
const IGNORE_ATTR_RE = /^#\[ignore\b/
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
    const braceIdx = stripped.indexOf('{', pos)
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
        const start = mm.index + mm[0].length - 1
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

export { auditTestFileZeroDep, auditTestFilesCrateZeroDep }
