#!/usr/bin/env bun
// Zero-cargo validator for conf/primitives.json and micro-crate admission rules.
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { dirname, join, relative, resolve } from 'node:path'
import { countFileLines, stripRustCode } from './lib/rustScan.js'

const DEFAULT_ROOT = resolve(import.meta.dirname, '..')
const SKIP_DIR_SET = new Set([
  '.git',
  '.codegraph',
  'target',
  'node_modules',
  'issue',
  'sh'
])
const WORKERD_ROOT = 'worker/workerd'
const SCOPE_RE = /^(alg|hio|spi)(\/|$)/
const VALID_KINDS = new Set([
  'library',
  'facade',
  'proc_macro',
  'spi',
  'benchmark',
  'test_fixture',
  'data_pack'
])

const walkCargoFiles = (root, dir, outLi) => {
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

const walkRsFiles = (dir, outLi = []) => {
  if (!existsSync(dir)) return outLi
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (SKIP_DIR_SET.has(entry.name)) continue
    const full = join(dir, entry.name)
    if (entry.isDirectory()) walkRsFiles(full, outLi)
    else if (entry.isFile() && entry.name.endsWith('.rs')) outLi.push(full)
  }
  return outLi
}

const findNearestWsDeps = (dir, wsDepsMap) => {
  let cur = dir
  while (true) {
    if (wsDepsMap.has(cur)) return wsDepsMap.get(cur)
    const parent = dirname(cur)
    if (parent === cur) return null
    cur = parent
  }
}

const sameSet = (a, b) => {
  const sa = new Set(a)
  const sb = new Set(b)
  if (sa.size !== sb.size) return false
  for (const x of sa) if (!sb.has(x)) return false
  return true
}

export const scanWorkspaceCrates = (base = DEFAULT_ROOT) => {
  const root = resolve(base)
  const cargoPaths = []
  walkCargoFiles(root, root, cargoPaths)

  const parsed = []
  const parseErrors = []
  for (const fp of cargoPaths) {
    try {
      parsed.push({
        fp,
        dir: dirname(fp),
        doc: Bun.TOML.parse(readFileSync(fp, 'utf8'))
      })
    } catch (err) {
      parseErrors.push({
        path: relative(root, fp).replaceAll('\\', '/'),
        err: String(err)
      })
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

  const prodCallers = new Map()
  const devCallers = new Map()
  const crates = new Map()
  let repoTotalCrates = 0

  for (const { dir, doc } of parsed) {
    if (!doc.package?.name) continue
    repoTotalCrates++
    const rel = relative(root, dir).replaceAll('\\', '/')
    const wsDeps = findNearestWsDeps(dir, wsDepsMap)

    const recordDeps = (table, map) => {
      for (const [alias, spec] of Object.entries(table ?? {})) {
        const pkg =
          spec && typeof spec === 'object' && spec.workspace
            ? (spec.package ?? wsDeps?.get(alias) ?? alias)
            : (spec?.package ?? alias)
        if (!map.has(pkg)) map.set(pkg, new Set())
        map.get(pkg).add(rel)
      }
    }
    recordDeps(doc.dependencies, prodCallers)
    recordDeps(doc['dev-dependencies'], devCallers)
    for (const t of Object.values(doc.target ?? {})) {
      recordDeps(t?.dependencies, prodCallers)
      recordDeps(t?.['dev-dependencies'], devCallers)
    }

    if (SCOPE_RE.test(rel)) {
      const rsFiles = walkRsFiles(join(dir, 'src'))
      const srcLines = rsFiles.reduce(
        (acc, f) => acc + countFileLines(readFileSync(f, 'utf8')),
        0
      )
      crates.set(rel, {
        crate: doc.package.name,
        path: rel,
        domain: rel.split('/')[0],
        features: Object.keys(doc.features ?? {}),
        src_files: rsFiles.length,
        src_lines: srcLines
      })
    }
  }

  for (const info of crates.values()) {
    info.prod_callers_count = prodCallers.get(info.crate)?.size ?? 0
    info.dev_callers_count = devCallers.get(info.crate)?.size ?? 0
  }

  return { repoTotalCrates, crates, parseErrors }
}

export const loadPrimitivesRegistry = (
  base = DEFAULT_ROOT,
  primitivesPath = ''
) => {
  const root = resolve(base)
  const targetPath = primitivesPath
    ? resolve(primitivesPath)
    : join(root, 'conf/primitives.json')
  if (!existsSync(targetPath)) {
    throw new Error(`找不到原语注册表: ${targetPath}`)
  }
  return {
    path: targetPath,
    data: JSON.parse(readFileSync(targetPath, 'utf8'))
  }
}

export const checkPrimitives = (base = DEFAULT_ROOT, opt = {}) => {
  const root = resolve(base)
  const violations = []
  let reg
  try {
    reg = loadPrimitivesRegistry(root, opt.primitivesPath ?? '')
  } catch (err) {
    return {
      ok: false,
      scope_crates: 0,
      checked_entries: 0,
      repo_total_crates: 0,
      micro_crates_in_scope: 0,
      by_domain: { alg: 0, hio: 0, spi: 0 },
      violations: [
        {
          kind: 'missing_or_invalid_json',
          path: opt.primitivesPath || 'conf/primitives.json',
          detail: err?.message ?? String(err)
        }
      ]
    }
  }

  const data = reg.data
  if (!data || typeof data !== 'object' || data.version !== 1) {
    violations.push({
      kind: 'invalid_schema',
      path: 'conf/primitives.json',
      detail: 'version 必须为 1'
    })
  }

  const policy = data.micro_crate_policy
  if (
    !policy ||
    typeof policy.min_src_lines !== 'number' ||
    policy.min_src_lines < 200 ||
    typeof policy.min_prod_callers !== 'number' ||
    policy.min_prod_callers < 2 ||
    !policy.micro_crate_threshold ||
    typeof policy.micro_crate_threshold.max_src_files !== 'number' ||
    typeof policy.micro_crate_threshold.max_src_lines !== 'number'
  ) {
    violations.push({
      kind: 'invalid_policy',
      path: 'micro_crate_policy',
      detail: 'micro_crate_policy 缺少准入门槛或 threshold 配置无效'
    })
  }

  const rules = Array.isArray(data.forbidden_reimplementations)
    ? data.forbidden_reimplementations
    : null
  if (!rules || rules.length === 0) {
    violations.push({
      kind: 'invalid_forbidden_rules',
      path: 'forbidden_reimplementations',
      detail: 'forbidden_reimplementations 必须为非空数组'
    })
  } else {
    for (const rule of rules) {
      const cargoPath = rule?.canonical_path
        ? join(root, rule.canonical_path, 'Cargo.toml')
        : ''
      if (!rule?.id || !rule?.canonical_path || !existsSync(cargoPath)) {
        violations.push({
          kind: 'dead_forbidden_path',
          path: rule?.canonical_path ?? '',
          detail: `forbidden_reimplementations[${rule?.id ?? '?'}] canonical_path 不存在: ${rule?.canonical_path}`
        })
      }
      const hasFn =
        Array.isArray(rule?.forbidden_fn_patterns) &&
        rule.forbidden_fn_patterns.length > 0
      const hasDep =
        Array.isArray(rule?.forbidden_crate_deps) &&
        rule.forbidden_crate_deps.length > 0
      if (!hasFn && !hasDep) {
        violations.push({
          kind: 'empty_forbidden_rule',
          path: rule?.id ?? '',
          detail: `forbidden_reimplementations[${rule?.id ?? '?'}] 未配置 forbidden_fn_patterns 或 forbidden_crate_deps`
        })
      }
    }
  }

  const { repoTotalCrates, crates, parseErrors } = scanWorkspaceCrates(root)
  for (const e of parseErrors) {
    violations.push({
      kind: 'cargo_parse_error',
      path: e.path,
      detail: `${e.path}: ${e.err}`
    })
  }

  const entries =
    data.entries && typeof data.entries === 'object' ? data.entries : {}
  const maxFiles = policy?.micro_crate_threshold?.max_src_files ?? 2
  const maxLines = policy?.micro_crate_threshold?.max_src_lines ?? 300
  const byDomain = { alg: 0, hio: 0, spi: 0 }
  let microCount = 0

  for (const [key, entry] of Object.entries(entries)) {
    const actual = crates.get(key)
    if (!actual) {
      violations.push({
        kind: 'dead_link',
        path: key,
        detail: `entries[${key}] 指向不存在的 crate 目录或缺少 Cargo.toml`
      })
      continue
    }
    if (entry.path !== key) {
      violations.push({
        kind: 'path_mismatch',
        path: key,
        detail: `entries[${key}].path=${entry.path} 与键不一致`
      })
    }
    if (entry.crate !== actual.crate) {
      violations.push({
        kind: 'crate_mismatch',
        path: key,
        detail: `entries[${key}].crate=${entry.crate} 与 Cargo.toml (${actual.crate}) 不一致`
      })
    }
    if (entry.domain !== actual.domain) {
      violations.push({
        kind: 'domain_mismatch',
        path: key,
        detail: `entries[${key}].domain=${entry.domain} 应为 ${actual.domain}`
      })
    }
    if (!VALID_KINDS.has(entry.kind)) {
      violations.push({
        kind: 'invalid_kind',
        path: key,
        detail: `entries[${key}].kind=${entry.kind} 非法`
      })
    }
    if (
      !Array.isArray(entry.capabilities) ||
      entry.capabilities.length === 0 ||
      !entry.canonical_entry
    ) {
      violations.push({
        kind: 'incomplete_entry',
        path: key,
        detail: `entries[${key}] 缺少 capabilities 或 canonical_entry`
      })
    }
    if (!sameSet(entry.features ?? [], actual.features)) {
      violations.push({
        kind: 'features_mismatch',
        path: key,
        detail: `entries[${key}].features 与 Cargo.toml 不一致`
      })
    }
    const expectedMicro =
      actual.src_files <= maxFiles || actual.src_lines <= maxLines
    if (
      entry.src_files !== actual.src_files ||
      entry.src_lines !== actual.src_lines ||
      entry.is_micro_crate !== expectedMicro ||
      entry.prod_callers_count !== actual.prod_callers_count ||
      entry.dev_callers_count !== actual.dev_callers_count
    ) {
      violations.push({
        kind: 'stats_mismatch',
        path: key,
        detail: `entries[${key}] 统计字段过时 (actual files=${actual.src_files}, lines=${actual.src_lines}, micro=${expectedMicro}, prod=${actual.prod_callers_count}, dev=${actual.dev_callers_count})`
      })
    }
    byDomain[actual.domain]++
    if (expectedMicro) microCount++
  }

  for (const rel of crates.keys()) {
    if (!Object.hasOwn(entries, rel)) {
      violations.push({
        kind: 'orphan_crate',
        path: rel,
        detail: `${rel} 未登记在 conf/primitives.json`
      })
    }
  }

  const summary = data.summary
  if (
    !summary ||
    summary.repo_total_crates !== repoTotalCrates ||
    summary.scope_total_crates !== crates.size ||
    summary.micro_crates_in_scope !== microCount ||
    summary.by_domain?.alg !== byDomain.alg ||
    summary.by_domain?.hio !== byDomain.hio ||
    summary.by_domain?.spi !== byDomain.spi
  ) {
    violations.push({
      kind: 'summary_mismatch',
      path: 'summary',
      detail: `summary 与实时扫描不一致 (repo=${repoTotalCrates}, scope=${crates.size}, micro=${microCount}, domain=${JSON.stringify(byDomain)})`
    })
  }

  return {
    ok: violations.length === 0,
    scope_crates: crates.size,
    checked_entries: Object.keys(entries).length,
    repo_total_crates: repoTotalCrates,
    micro_crates_in_scope: microCount,
    by_domain: byDomain,
    violations
  }
}

// Reusable gate helper: enforce micro-crate admission thresholds for newly added Cargo.toml.
export const checkMicroCrateAdmission = (
  anydbDir,
  relCargoPath,
  primitivesData
) => {
  const relDir = dirname(relCargoPath.replaceAll('\\', '/'))
  const srcDir = join(resolve(anydbDir, relDir), 'src')
  const policy = primitivesData?.micro_crate_policy ?? {
    min_src_lines: 200,
    min_prod_callers: 2
  }
  const rsFiles = walkRsFiles(srcDir)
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
      minSrcLines: policy.min_src_lines
    }
  }
  const minLines = policy.min_src_lines ?? 200
  const ok = totalSrcLines >= minLines
  return {
    ok,
    exempt: false,
    relDir,
    totalSrcLines,
    minSrcLines: minLines,
    detail: ok
      ? ''
      : `${relCargoPath}: 新建微型 crate 违反准入门槛 (src 共 ${totalSrcLines} 行 < ${minLines} 行)，请并入既有公共原语库`
  }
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
  const strippedLines = stripRustCode(rawText, { stripAttrs: false }).split(
    '\n'
  )
  const hits = []
  for (let i = 0; i < strippedLines.length; i++) {
    const lineNo = i + 1
    if (addedLinesSet && !addedLinesSet.has(lineNo)) continue
    const line = strippedLines[i]
    if (!line) continue
    for (const rule of rules) {
      if (
        rule.canonical_path &&
        (normalizedRel === rule.canonical_path ||
          normalizedRel.startsWith(rule.canonical_path + '/'))
      ) {
        continue
      }
      for (const pat of rule.forbidden_fn_patterns ?? []) {
        if (line.includes(pat)) {
          hits.push({
            kind: 'forbidden_reimplementation',
            ruleId: rule.id,
            file: normalizedRel,
            line: lineNo,
            canonicalEntry: rule.canonical_entry,
            detail: `${normalizedRel}:${lineNo}: 疑似重复实现 ${pat}，请改用唯一入口 ${rule.canonical_entry}`
          })
        }
      }
    }
  }
  return hits
}

export default checkPrimitives

if (import.meta.main) {
  const args = Bun.argv.slice(2)
  let root = DEFAULT_ROOT
  let primitivesPath = ''
  let json = false
  for (let i = 0; i < args.length; i++) {
    const a = args[i]
    if (a === '-h' || a === '--help') {
      console.log(
        '用法: ./tool/primitivesCheck.js [--root <dir>] [--primitives <json>] [--json]'
      )
      process.exit(0)
    } else if (a === '--json') json = true
    else if (a === '--root' && i + 1 < args.length) root = args[++i]
    else if (a.startsWith('--root=')) root = a.slice(7)
    else if (a === '--primitives' && i + 1 < args.length)
      primitivesPath = args[++i]
    else if (a.startsWith('--primitives=')) primitivesPath = a.slice(13)
    else {
      console.error('未知选项: ' + a)
      process.exit(2)
    }
  }
  const res = checkPrimitives(root, { primitivesPath })
  if (json) {
    console.log(JSON.stringify(res, null, 2))
  } else {
    console.log(
      `原语注册表检查${res.ok ? '通过' : '失败'}: 域内 crate ${res.scope_crates} 个 (alg ${res.by_domain.alg} / hio ${res.by_domain.hio} / spi ${res.by_domain.spi}) | 微型包 ${res.micro_crates_in_scope} | 违例 ${res.violations.length}`
    )
    for (const v of res.violations) {
      console.log(`- [${v.kind}] ${v.detail}`)
    }
  }
  if (!res.ok) process.exit(1)
}
