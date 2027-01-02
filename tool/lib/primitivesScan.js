// Shared workspace scanner and gate helpers for conf/primitives.json validation.
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { dirname, join, relative, resolve } from 'node:path'
import { countFileLines, stripRustCode } from './rustScan.js'

export const SKIP_DIR_SET = new Set([
  '.git',
  '.codegraph',
  'target',
  'node_modules',
  'issue',
  'sh'
])

const WORKERD_ROOT = 'worker/workerd'
const EXEMPT_RS_PATH_RE =
  /(?:^|\/)(?:tests|examples|benches)(?:\/|$)|(?:^|\/)src\/tests(?:\/|$)/
const EXEMPT_DEP_PATH_RE = /(?:^|\/)(?:bench|benches|tests|examples)(?:\/|$)/

const CANONICAL_DELEGATE_MARKERS = {
  crc32c: {
    useRe: /^(?:crc32c_simd\b|anydb_alg_base::(?:\{[^;]*\bcrc32c\b|crc32c\b))/,
    qualifiedCalls: ['crc32c_simd::', 'anydb_alg_base::crc32c'],
    helperCalls: ['crc32_ieee', 'crc32c']
  },
  varint: {
    useRe: /^(?:byte_varint\b|anydb_alg_base::(?:\{[^;]*\bvarint\b|varint\b))/,
    qualifiedCalls: ['byte_varint::', 'anydb_alg_base::varint'],
    helperCalls: [
      'decode_var_u64_raw',
      'encode_var_u64',
      'decode_var_u64',
      'zigzag_encode',
      'zigzag_decode'
    ]
  },
  byte_cursor_and_prefix: {
    useRe:
      /^(?:aws_sigv4\b|anydb_alg_base::(?:\{[^;]*\b(?:byte_cursor|common_prefix|percent_codec)\b|(?:byte_cursor|common_prefix|percent_codec)\b))/,
    qualifiedCalls: [
      'aws_sigv4::',
      'anydb_alg_base::byte_cursor',
      'anydb_alg_base::common_prefix',
      'anydb_alg_base::percent_codec'
    ],
    helperCalls: [
      'decode_str',
      'encode_uri',
      'read_u64_le_opt',
      'read_u32_le_opt',
      'common_prefix_len',
      'percent_decode',
      'percent_encode'
    ]
  },
  hex_and_base64: {
    useRe: /^(?:byte_hex|byte_b64)\b/,
    qualifiedCalls: ['byte_hex::', 'byte_b64::'],
    helperCalls: ['decode_hex', 'encode_hex', 'decode_b64', 'encode_b64']
  },
  crypto_primitives: {
    useRe: /^(?:crypto_base|anydb_base::crypto|zeroize)\b/,
    qualifiedCalls: ['crypto_base::', 'anydb_base::crypto', '.zeroize('],
    helperCalls: ['ct_eq', 'hmac_sha256', 'sha256', 'wipe_bytes']
  },
  hash_and_collections: {
    useRe: /^ihash\b/,
    qualifiedCalls: ['ihash::'],
    helperCalls: ['fnv1a64']
  },
  civil_date_and_cidr: {
    useRe: /^(?:civil_date|mapped_cidr)\b/,
    qualifiedCalls: ['civil_date::', 'mapped_cidr::'],
    helperCalls: ['days_from_civil', 'civil_from_days', 'is_leap_year']
  },
  async_runtime_and_sync: {
    useRe: /^(?:hio_ctrl|hio_sync|hio)\b/,
    qualifiedCalls: ['hio_ctrl::', 'hio_sync::', 'hio::'],
    helperCalls: ['cas_backoff_wait', 'equal_jitter_us']
  }
}

export const walkCargoFiles = (root, dir, outLi) => {
  let entries
  try {
    entries = readdirSync(dir, { withFileTypes: true })
  } catch (err) {
    if (err?.code === 'ENOENT') return
    throw err
  }
  const extRoot = join(root, WORKERD_ROOT)
  const extAnydb = join(extRoot, 'anydb')
  for (const entry of entries) {
    const full = join(dir, entry.name)
    if (entry.isDirectory()) {
      if (SKIP_DIR_SET.has(entry.name)) continue
      if (dir === extRoot && entry.name !== 'anydb') continue
      if (dir === extAnydb && entry.name !== 'rs') continue
      walkCargoFiles(root, full, outLi)
    } else if (entry.isFile() && entry.name === 'Cargo.toml') {
      outLi.push(full)
    }
  }
}

export const walkRsFiles = (dir, outLi = [], opt = {}) => {
  if (!existsSync(dir)) return outLi
  const skipSrcTests = Boolean(opt.skipSrcTests)
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (SKIP_DIR_SET.has(entry.name)) continue
    if (skipSrcTests && entry.name === 'tests') continue
    const full = join(dir, entry.name)
    if (entry.isDirectory()) walkRsFiles(full, outLi, opt)
    else if (entry.isFile() && entry.name.endsWith('.rs')) outLi.push(full)
  }
  return outLi
}

export const findNearestWsDeps = (dir, wsDepsMap) => {
  let cur = dir
  while (true) {
    if (wsDepsMap.has(cur)) return wsDepsMap.get(cur)
    const parent = dirname(cur)
    if (parent === cur) return null
    cur = parent
  }
}

export const collectRuleCanonicalPaths = (rule) => {
  const out = []
  const seen = new Set()
  for (const p of [
    rule?.canonical_path,
    ...(Array.isArray(rule?.canonical_paths) ? rule.canonical_paths : [])
  ]) {
    if (!p || typeof p !== 'string' || seen.has(p)) continue
    seen.add(p)
    out.push(p)
  }
  return out
}

const countCrateProdCallers = (base, targetCrateName) => {
  const root = resolve(base)
  const cargoPaths = []
  walkCargoFiles(root, root, cargoPaths)
  const parsed = []
  for (const fp of cargoPaths) {
    try {
      parsed.push({
        dir: dirname(fp),
        doc: Bun.TOML.parse(readFileSync(fp, 'utf8'))
      })
    } catch {
      // Unrelated broken manifests are reported by full checkPrimitives.
    }
  }
  const wsDepsMap = new Map()
  for (const { dir, doc } of parsed) {
    if (!doc.workspace) continue
    const m = new Map()
    for (const [alias, spec] of Object.entries(
      doc.workspace.dependencies ?? {}
    )) {
      m.set(alias, typeof spec === 'string' ? alias : (spec.package ?? alias))
    }
    wsDepsMap.set(dir, m)
  }
  const callers = new Set()
  for (const { dir, doc } of parsed) {
    if (!doc.package?.name || doc.package.name === targetCrateName) continue
    const rel = relative(root, dir).replaceAll('\\', '/')
    const wsDeps = findNearestWsDeps(dir, wsDepsMap)
    const inspect = (table) => {
      for (const [alias, spec] of Object.entries(table ?? {})) {
        const pkg =
          spec && typeof spec === 'object' && spec.workspace
            ? (spec.package ?? wsDeps?.get(alias) ?? alias)
            : (spec?.package ?? alias)
        if (pkg === targetCrateName) callers.add(rel)
      }
    }
    inspect(doc.dependencies)
    for (const t of Object.values(doc.target ?? {})) {
      inspect(t?.dependencies)
    }
  }
  return callers.size
}

// Reusable gate helper: enforce micro-crate admission thresholds for newly added Cargo.toml.
export const checkMicroCrateAdmission = (
  anydbDir,
  relCargoPath,
  primitivesData,
  opt = {}
) => {
  const normalizedCargo = relCargoPath.replaceAll('\\', '/')
  const rawDir = dirname(normalizedCargo)
  const relDir = rawDir === '.' ? '.' : rawDir
  const cargoPath = join(resolve(anydbDir), normalizedCargo)
  const srcDir = join(resolve(anydbDir, relDir), 'src')
  const policy = primitivesData?.micro_crate_policy ?? {
    min_src_lines: 200,
    min_prod_callers: 2
  }
  const minLines = policy.min_src_lines ?? 200
  const minProdCallers = policy.min_prod_callers ?? 2
  const maxMicroLines = policy.micro_crate_threshold?.max_src_lines ?? 300

  // Fail closed on Cargo.toml parse error rather than silently continuing.
  let doc = null
  if (existsSync(cargoPath)) {
    try {
      doc = Bun.TOML.parse(readFileSync(cargoPath, 'utf8'))
    } catch (err) {
      return {
        ok: false,
        exempt: false,
        relDir,
        totalSrcLines: 0,
        minSrcLines: minLines,
        prodCallersCount: 0,
        minProdCallers,
        warnings: [],
        detail: `${normalizedCargo}: Cargo.toml 解析失败: ${err?.message ?? String(err)}`
      }
    }
  }
  if (doc && !doc.package && !existsSync(srcDir)) {
    return {
      ok: true,
      skipped: 'workspace',
      exempt: false,
      relDir,
      totalSrcLines: 0,
      minSrcLines: minLines,
      prodCallersCount: 0,
      minProdCallers,
      warnings: [],
      detail: ''
    }
  }

  const rsFiles = walkRsFiles(srcDir, [], { skipSrcTests: true })
  const totalSrcLines = rsFiles.reduce(
    (acc, fp) => acc + countFileLines(readFileSync(fp, 'utf8')),
    0
  )
  const entry = primitivesData?.entries?.[relDir]
  const exemptKinds = new Set(policy.exempt_kinds ?? [])
  if (entry && exemptKinds.has(entry.kind)) {
    return {
      ok: true,
      exempt: true,
      relDir,
      totalSrcLines,
      minSrcLines: minLines,
      prodCallersCount: entry.prod_callers_count ?? 0,
      minProdCallers,
      warnings: [],
      detail: ''
    }
  }

  const prodCallersCount =
    opt.prodCallersCount !== undefined
      ? opt.prodCallersCount
      : doc?.package?.name
        ? countCrateProdCallers(anydbDir, doc.package.name)
        : (entry?.prod_callers_count ?? 0)

  const warnings = []
  let ok = true
  let detail = ''
  if (totalSrcLines < minLines) {
    ok = false
    detail = `${normalizedCargo}: 新建微型 crate 违反准入门槛 (src 共 ${totalSrcLines} 行 < ${minLines} 行)，请并入既有公共原语库`
  } else if (
    totalSrcLines <= maxMicroLines &&
    prodCallersCount < minProdCallers
  ) {
    ok = false
    detail = `${normalizedCargo}: 新建微型 crate 违反调用方准入门槛 (src 共 ${totalSrcLines} 行 <= ${maxMicroLines} 行，且生产调用方 ${prodCallersCount} < ${minProdCallers})，请并入既有公共原语库`
  } else if (prodCallersCount < minProdCallers) {
    warnings.push({
      kind: 'low_prod_callers',
      file: normalizedCargo,
      detail: `${normalizedCargo}: 生产调用方数量较少 (${prodCallersCount} < ${minProdCallers})`
    })
  }

  return {
    ok,
    exempt: false,
    relDir,
    totalSrcLines,
    minSrcLines: minLines,
    prodCallersCount,
    minProdCallers,
    warnings,
    detail
  }
}

const skipWs = (text, idx) => {
  while (idx < text.length && /\s/.test(text[idx])) idx++
  return idx
}

const scanBalanced = (text, openIdx, openCh, closeCh, stopAt) => {
  let depth = 0
  for (let i = openIdx; i < text.length; i++) {
    const ch = text[i]
    if (
      openCh === '<' &&
      ch === '>' &&
      i > openIdx &&
      (text[i - 1] === '-' || text[i - 1] === '=')
    ) {
      continue
    }
    if (ch === openCh) depth++
    else if (ch === closeCh) {
      depth--
      if (depth === 0) return i
    } else if (depth === 0 && stopAt && stopAt.has(ch)) {
      return -1
    }
  }
  return -1
}

const parseFnSignatureAndBody = (stripped, afterNameIdx) => {
  let idx = skipWs(stripped, afterNameIdx)
  if (stripped[idx] === '<') {
    const genEnd = scanBalanced(
      stripped,
      idx,
      '<',
      '>',
      new Set([';', '{', '}'])
    )
    if (genEnd === -1) return null
    idx = skipWs(stripped, genEnd + 1)
  }
  if (stripped[idx] !== '(') return null
  const parenIdx = idx
  const parenEnd = scanBalanced(stripped, parenIdx, '(', ')')
  if (parenEnd === -1) return null
  const paramsText = stripped.slice(parenIdx + 1, parenEnd)

  let cursor = parenEnd + 1
  while (cursor < stripped.length) {
    const ch = stripped[cursor]
    if (ch === ';') return { parenIdx, paramsText, bodyText: '', isDecl: true }
    if (ch === '{') {
      const bodyEnd = scanBalanced(stripped, cursor, '{', '}')
      const bodyText =
        bodyEnd === -1
          ? stripped.slice(cursor)
          : stripped.slice(cursor + 1, bodyEnd)
      return { parenIdx, paramsText, bodyText, isDecl: false }
    }
    cursor++
  }
  return null
}

const extractUseStatements = (strippedFileText) => {
  const out = []
  const useRe = /\buse\s+([^;]+);/g
  let m
  while ((m = useRe.exec(strippedFileText)) !== null) {
    out.push(m[1].replace(/\s+/g, ' ').trim())
  }
  return out
}

const ITER_CHAIN_RE =
  /\.(?:iter|into_iter|windows|chunks)\s*\([^)]*\)\s*\.(?:fold|try_fold|for_each|map)\s*\(/
const GUARD_RETURN_NONE_RE =
  /^if\b[\s\S]*?\{\s*return\s+None\s*;?\s*\}$/

const splitRustStatements = (bodyText) => {
  const stmts = []
  let dp = 0
  let db = 0
  let dc = 0
  let start = 0
  for (let i = 0; i < bodyText.length; i++) {
    const ch = bodyText[i]
    if (ch === '(') dp++
    else if (ch === ')' && dp > 0) dp--
    else if (ch === '[') db++
    else if (ch === ']' && db > 0) db--
    else if (ch === '{') dc++
    else if (ch === '}' && dc > 0) {
      dc--
      if (dc === 0 && dp === 0 && db === 0) {
        const chunk = bodyText.slice(start, i + 1).trim()
        const rest = bodyText.slice(i + 1).trimStart()
        if (
          (chunk.startsWith('if ') || chunk.startsWith('if(')) &&
          !rest.startsWith('else') &&
          !rest.startsWith(';') &&
          !rest.startsWith('.')
        ) {
          if (chunk) stmts.push(chunk)
          start = i + 1
        }
      }
    } else if (ch === ';' && dp === 0 && db === 0 && dc === 0) {
      const chunk = bodyText.slice(start, i + 1).trim()
      if (chunk) stmts.push(chunk)
      start = i + 1
    }
  }
  const tail = bodyText.slice(start).trim()
  if (tail) stmts.push(tail)
  return stmts
}

const hasDisallowedSelfCall = (fnName, bodyText, markers, useStatements) => {
  const esc = fnName.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  const callRe = new RegExp(`\\b${esc}\\s*\\(`, 'g')
  const symRe = new RegExp(`\\b${esc}\\b`)
  const importedCanonical =
    Boolean(markers?.helperCalls?.includes(fnName)) &&
    useStatements.some(
      (u) => markers.useRe.test(u) && (symRe.test(u) || u.includes('::*'))
    )
  let m
  while ((m = callRe.exec(bodyText)) !== null) {
    const pre = bodyText.slice(Math.max(0, m.index - 40), m.index)
    if (/(?:Self|self|crate)\s*::\s*$/.test(pre)) return true
    if (/::\s*$/.test(pre)) {
      const qual = markers?.qualifiedCalls?.some((q) =>
        (pre + fnName).includes(q)
      )
      if (!qual) return true
      continue
    }
    if (!/\.\s*$/.test(pre) && !importedCanonical) return true
  }
  return false
}

const isThinCanonicalWrapper = (
  rule,
  fnName,
  paramsText,
  bodyText,
  useStatements
) => {
  if (/\b(?:for|while|loop|else)\b/.test(bodyText)) return false
  if (/\blet\s+_\s*=/.test(bodyText)) return false
  if (ITER_CHAIN_RE.test(bodyText)) return false

  const markers = CANONICAL_DELEGATE_MARKERS[rule.id]
  if (hasDisallowedSelfCall(fnName, bodyText, markers, useStatements)) {
    return false
  }

  const stmts = splitRustStatements(bodyText)
  const nonGuardStmts = []
  let guardCount = 0
  for (const s of stmts) {
    if (s.startsWith('if ') || s.startsWith('if(')) {
      if (!GUARD_RETURN_NONE_RE.test(s)) return false
      guardCount++
      continue
    }
    if (/\bif\b/.test(s)) return false
    nonGuardStmts.push(s)
  }
  if (nonGuardStmts.length === 0 || nonGuardStmts.length > 2) return false
  const tailBody = nonGuardStmts.join('\n')

  // Direct unaligned raw-pointer intrinsic (not a &[u8] slice cursor reimplementation).
  if (
    rule.id === 'byte_cursor_and_prefix' &&
    guardCount === 0 &&
    /\*(?:const|mut)\b/.test(paramsText) &&
    /\.read_unaligned\s*\(\s*\)/.test(tailBody)
  ) {
    return true
  }

  // SQL expression evaluator bridge (Datum + EvalCtx) delegating to canonical digest backend.
  if (
    rule.id === 'crypto_primitives' &&
    guardCount === 0 &&
    /\bEvalCtx\b/.test(paramsText) &&
    /\bSha256::digest\s*\(/.test(tailBody) &&
    useStatements.some((u) =>
      /\b(?:sha2|crypto_base|anydb_base::crypto)\b/.test(u)
    )
  ) {
    return true
  }

  if (!markers) return false
  if (nonGuardStmts.length === 2 && !/^let\s+/.test(nonGuardStmts[0])) {
    return false
  }

  const checkTarget = tailBody
  for (const q of markers.qualifiedCalls) {
    if (!checkTarget.includes(q)) continue
    if (q === '.zeroize(') {
      if (useStatements.some((u) => /\bzeroize\b/.test(u))) return true
      continue
    }
    return true
  }

  const matchedUses = useStatements.filter((u) => markers.useRe.test(u))
  if (matchedUses.length === 0) return false

  for (const sym of markers.helperCalls) {
    const callRe = new RegExp(`\\b${sym}\\s*\\(`)
    if (!callRe.test(checkTarget)) continue
    const symRe = new RegExp(`\\b${sym}\\b`)
    if (matchedUses.some((u) => symRe.test(u) || u.includes('::*'))) {
      return true
    }
  }
  return false
}

// Reusable gate helper: detect forbidden primitive reimplementations in newly added Rust lines.
export const scanForbiddenReimplementations = (
  relRsPath,
  rawText,
  addedLinesSet,
  primitivesData
) => {
  const rules = primitivesData?.forbidden_reimplementations ?? []
  if (!rules.length) return []
  const normalizedRel = relRsPath.replaceAll('\\', '/')
  if (EXEMPT_RS_PATH_RE.test(normalizedRel)) return []

  const fnRulesByName = new Map()
  for (const rule of rules) {
    const canonicalPaths = collectRuleCanonicalPaths(rule)
    const isCanonical = canonicalPaths.some(
      (cp) => normalizedRel === cp || normalizedRel.startsWith(cp + '/')
    )
    if (isCanonical) continue
    for (const pat of rule.forbidden_fn_patterns ?? []) {
      const m = /^fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*\($/.exec(pat.trim())
      if (!m) continue
      const name = m[1]
      if (!fnRulesByName.has(name)) fnRulesByName.set(name, [])
      fnRulesByName.get(name).push(rule)
    }
  }
  if (fnRulesByName.size === 0) return []

  const stripped = stripRustCode(rawText, { stripAttrs: false })
  const useStatements = extractUseStatements(stripped)
  const lineAt = (offset) => {
    let line = 1
    for (let i = 0; i < offset; i++) {
      if (stripped.charCodeAt(i) === 10) line++
    }
    return line
  }

  const hits = []
  const fnRe = /\bfn\s+([A-Za-z_][A-Za-z0-9_]*)\b/g
  let match
  while ((match = fnRe.exec(stripped)) !== null) {
    const fnName = match[1]
    const candidateRules = fnRulesByName.get(fnName)
    if (!candidateRules) continue

    const parsed = parseFnSignatureAndBody(
      stripped,
      match.index + match[0].length
    )
    if (!parsed || parsed.isDecl) continue

    const startLine = lineAt(match.index)
    const parenLine = lineAt(parsed.parenIdx)
    if (addedLinesSet) {
      let touched = false
      for (let ln = startLine; ln <= parenLine; ln++) {
        if (addedLinesSet.has(ln)) {
          touched = true
          break
        }
      }
      if (!touched) continue
    }

    for (const rule of candidateRules) {
      if (
        isThinCanonicalWrapper(
          rule,
          fnName,
          parsed.paramsText,
          parsed.bodyText,
          useStatements
        )
      ) {
        continue
      }
      hits.push({
        kind: 'forbidden_reimplementation',
        ruleId: rule.id,
        file: normalizedRel,
        line: startLine,
        canonicalEntry: rule.canonical_entry,
        detail: `${normalizedRel}:${startLine}: 疑似重复实现 fn ${fnName}(...)，请改用唯一入口 ${rule.canonical_entry}`
      })
    }
  }
  return hits
}

// Reusable gate helper: detect banned external crate dependencies in production Cargo tables.
export const scanForbiddenCrateDeps = (
  relCargoPath,
  rawCargoToml,
  primitivesData
) => {
  const rules = primitivesData?.forbidden_reimplementations ?? []
  if (!rules.length) return []
  const normalizedRel = relCargoPath.replaceAll('\\', '/')
  if (EXEMPT_DEP_PATH_RE.test(normalizedRel)) return []
  const crateDir = dirname(normalizedRel)

  let doc
  try {
    doc = Bun.TOML.parse(rawCargoToml)
  } catch {
    return []
  }

  const bannedByCrate = new Map()
  for (const rule of rules) {
    const canonicalPaths = collectRuleCanonicalPaths(rule)
    const isCanonical = canonicalPaths.some(
      (cp) => crateDir === cp || crateDir.startsWith(cp + '/')
    )
    if (isCanonical) continue
    for (const dep of rule.forbidden_crate_deps ?? []) {
      if (!bannedByCrate.has(dep)) bannedByCrate.set(dep, [])
      bannedByCrate.get(dep).push(rule)
    }
  }
  if (bannedByCrate.size === 0) return []

  const hits = []
  const checkTable = (table, section) => {
    if (!table || typeof table !== 'object') return
    for (const [alias, spec] of Object.entries(table)) {
      const crateName =
        spec && typeof spec === 'object' && spec.package ? spec.package : alias
      const matchedRules = bannedByCrate.get(crateName)
      if (!matchedRules) continue
      for (const rule of matchedRules) {
        hits.push({
          kind: 'forbidden_crate_dep',
          ruleId: rule.id,
          file: normalizedRel,
          section,
          alias,
          crate: crateName,
          canonicalEntry: rule.canonical_entry,
          detail: `${normalizedRel} [${section}] 禁止引入外部依赖 ${crateName}，请改用唯一入口 ${rule.canonical_entry}`
        })
      }
    }
  }

  checkTable(doc.dependencies, 'dependencies')
  checkTable(doc['build-dependencies'], 'build-dependencies')
  for (const [target, group] of Object.entries(doc.target ?? {})) {
    checkTable(group?.dependencies, `target.${target}.dependencies`)
    checkTable(
      group?.['build-dependencies'],
      `target.${target}.build-dependencies`
    )
  }
  return hits
}
