#!/usr/bin/env bun
// Zero-cargo, zero-external-dep generator & validator for clippy.toml and [workspace.lints].
import {
  existsSync,
  readdirSync,
  readFileSync,
  unlinkSync,
  writeFileSync
} from 'node:fs'
import { dirname, join, relative, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { isDeepStrictEqual } from 'node:util'

const DEFAULT_ROOT = resolve(import.meta.dirname, '..')
const SKIP_DIR_SET = new Set([
  '.git',
  '.codegraph',
  'target',
  'node_modules',
  'issue',
  'sh',
  'i18n'
])
const EXTERNAL = 'worker/workerd'
const EXTERNAL_ADAPTER = 'worker/workerd/anydb/rs'

const DEFAULT_HEADER = [
  'Generated from conf/lints.json by tool/generateLintConfig.js --write.',
  'Do not edit manually; register narrow exceptions in conf/lints.json.'
]

const entryPath = (entry) => (typeof entry === 'string' ? entry : entry.path)

const formatTomlValue = (val) => {
  if (typeof val === 'boolean' || typeof val === 'number') return String(val)
  if (typeof val === 'string') return JSON.stringify(val)
  if (val && typeof val === 'object' && !Array.isArray(val)) {
    const parts = Object.entries(val).map(
      ([k, v]) => `${k} = ${formatTomlValue(v)}`
    )
    return `{ ${parts.join(', ')} }`
  }
  throw new Error('不支持的 TOML 值类型: ' + String(val))
}

const formatTomlArray = (key, items) => {
  if (items.length === 0) return `${key} = []`
  const lines = items.map((item) => `  ${formatTomlValue(item)},`)
  const last = lines[lines.length - 1]
  lines[lines.length - 1] = last.slice(0, -1)
  return `${key} = [\n${lines.join('\n')}\n]`
}

export const renderClippyToml = (spec, delta = null) => {
  const base = spec.clippy.base
  const exemptTypes = new Set(delta?.exempt_types ?? [])
  for (const grp of delta?.exempt_type_groups ?? []) {
    const members = base.disallowed_type_groups?.[grp]
    if (!members) {
      throw new Error(`未知 disallowed_type_groups 组名: ${grp}`)
    }
    for (const item of members) exemptTypes.add(entryPath(item))
  }
  const exemptMethods = new Set(delta?.exempt_methods ?? [])
  const exemptMacros = new Set(delta?.exempt_macros ?? [])

  const allTypes = Object.values(base.disallowed_type_groups ?? {}).flat()
  const disallowedTypes = allTypes.filter((x) => !exemptTypes.has(entryPath(x)))
  const disallowedMethods = (base.disallowed_methods ?? []).filter(
    (x) => !exemptMethods.has(entryPath(x))
  )
  const disallowedMacros = (base.disallowed_macros ?? []).filter(
    (x) => !exemptMacros.has(entryPath(x))
  )

  const headerLines = (delta?.comment ?? DEFAULT_HEADER).map((ln) => `# ${ln}`)
  const baseThresholds = base.thresholds ?? {}
  for (const k of Object.keys(delta?.threshold_overrides ?? {})) {
    if (!Object.hasOwn(baseThresholds, k)) {
      throw new Error(`未知 threshold_overrides 键名: ${k}`)
    }
  }
  const thresholds = {
    ...baseThresholds,
    ...(delta?.threshold_overrides ?? {})
  }
  const thresholdLines = Object.entries(thresholds).map(
    ([k, v]) => `${k} = ${formatTomlValue(v)}`
  )

  return (
    [
      ...headerLines,
      formatTomlArray('disallowed-types', disallowedTypes),
      '',
      formatTomlArray('disallowed-methods', disallowedMethods),
      '',
      formatTomlArray('disallowed-macros', disallowedMacros),
      '',
      ...thresholdLines
    ].join('\n') + '\n'
  )
}

export const renderLintsSection = (spec, relDir, standalone = false) => {
  const wl = spec.workspace_lints
  const baseRust = wl.base?.rust ?? {}
  const baseClippy = wl.base?.clippy ?? {}
  const delta = standalone
    ? wl.standalone_workspaces?.[relDir]
    : wl.workspace_deltas?.[relDir]
  const prefix = delta?.section_prefix ?? 'workspace.lints'
  const omitRust = new Set(delta?.omit_rust ?? [])
  const omitClippy = new Set(delta?.omit_clippy ?? [])

  const rustLines = [`[${prefix}.rust]`]
  for (const [k, v] of Object.entries(baseRust)) {
    if (!omitRust.has(k)) rustLines.push(`${k} = ${JSON.stringify(v)}`)
  }
  const clippyLines = [`[${prefix}.clippy]`]
  for (const [k, v] of Object.entries(baseClippy)) {
    if (!omitClippy.has(k)) clippyLines.push(`${k} = ${JSON.stringify(v)}`)
  }
  return `${rustLines.join('\n')}\n\n${clippyLines.join('\n')}`
}

const findLintsRange = (lines, prefix) => {
  const rustHeader = `[${prefix}.rust]`
  const clippyHeader = `[${prefix}.clippy]`
  const rIdx = lines.findIndex((ln) => ln.trim() === rustHeader)
  if (rIdx === -1) {
    throw new Error(`找不到 [${prefix}.rust] 段`)
  }
  const cIdx = lines.findIndex((ln) => ln.trim() === clippyHeader)
  if (cIdx === -1 || cIdx < rIdx) {
    throw new Error(`找不到位于 [${prefix}.rust] 之后的 [${prefix}.clippy] 段`)
  }
  let endIdx = lines.length
  for (let i = cIdx + 1; i < lines.length; i++) {
    if (/^\s*\[/.test(lines[i])) {
      endIdx = i
      break
    }
  }
  while (endIdx > cIdx + 1 && lines[endIdx - 1].trim() === '') {
    endIdx--
  }
  return { start: rIdx, end: endIdx }
}

export const replaceLintsInCargoToml = (rawText, renderedSection, prefix) => {
  const nl = rawText.includes('\r\n') ? '\r\n' : '\n'
  const lines = rawText.split(/\r?\n/)
  const { start, end } = findLintsRange(lines, prefix)
  const nextLines = [
    ...lines.slice(0, start),
    ...renderedSection.split('\n'),
    ...lines.slice(end)
  ]
  const out = nextLines.join(nl)
  return rawText.endsWith('\n') && !out.endsWith('\n') ? out + nl : out
}

const extractExpectedLintsTable = (spec, relDir, standalone) => {
  const tomlText = renderLintsSection(spec, relDir, standalone)
  const parsed = Bun.TOML.parse(tomlText)
  return standalone ? parsed.lints : parsed.workspace.lints
}

const walkClippyFiles = (root, dir, out = []) => {
  if (!existsSync(dir)) return out
  const extRoot = join(root, EXTERNAL)
  const extAnydb = join(extRoot, 'anydb')
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name)
    if (entry.isDirectory()) {
      if (SKIP_DIR_SET.has(entry.name)) continue
      if (dir === extRoot && entry.name !== 'anydb') continue
      if (dir === extAnydb && entry.name !== 'rs') continue
      walkClippyFiles(root, full, out)
    } else if (entry.isFile() && entry.name === 'clippy.toml') {
      const rel = relative(root, full).replaceAll('\\', '/')
      if (
        rel.startsWith(EXTERNAL + '/') &&
        !rel.startsWith(EXTERNAL_ADAPTER + '/')
      ) {
        continue
      }
      out.push(rel)
    }
  }
  return out
}

const makeFileOps = (root, opt = {}) => {
  const deletedSet = opt.deletedSet ?? new Set()
  const readRel = (rel) => {
    const norm = rel.replaceAll('\\', '/')
    if (deletedSet.has(norm)) return null
    if (typeof opt.readFileText === 'function') return opt.readFileText(norm)
    const abs = join(root, norm)
    return existsSync(abs) ? readFileSync(abs, 'utf8') : null
  }
  const hasRel = (rel) => {
    const norm = rel.replaceAll('\\', '/')
    if (deletedSet.has(norm)) return false
    if (typeof opt.readFileText === 'function') return readRel(norm) !== null
    return existsSync(join(root, norm))
  }
  return { readRel, hasRel, deletedSet }
}

const loadInputs = async (base = DEFAULT_ROOT, opt = {}) => {
  const root = resolve(base)
  const { readRel } = makeFileOps(root, opt)
  const specText = readRel('conf/lints.json')
  if (specText === null) {
    throw new Error(`找不到模板配置: ${join(root, 'conf/lints.json')}`)
  }
  const spec = JSON.parse(specText)
  let modules
  if (typeof opt.readFileText === 'function') {
    const modText = readRel('conf/modules.js')
    if (modText === null) {
      throw new Error(`找不到模块清单: ${join(root, 'conf/modules.js')}`)
    }
    const dataUrl =
      'data:text/javascript;base64,' +
      Buffer.from(modText, 'utf8').toString('base64')
    ;({ default: modules } = await import(dataUrl))
  } else {
    const modulesPath = join(root, 'conf/modules.js')
    if (!existsSync(modulesPath)) {
      throw new Error(`找不到模块清单: ${modulesPath}`)
    }
    const modUrl = pathToFileURL(modulesPath).href + `?t=${Date.now()}`
    ;({ default: modules } = await import(modUrl))
  }
  if (!Array.isArray(modules)) throw new Error('conf/modules.js 必须导出数组')
  return { root, spec, workspaces: ['.', ...modules] }
}

const mergeClippyDeltas = (...deltas) => {
  const active = deltas.filter(Boolean)
  if (active.length === 0) return null
  const merged = {}
  const exemptTypes = new Set()
  const exemptTypeGroups = new Set()
  const exemptMethods = new Set()
  const exemptMacros = new Set()
  const thresholdOverrides = {}
  let comment = null
  for (const d of active) {
    if (Array.isArray(d.comment) && d.comment.length > 0) comment = d.comment
    for (const x of d.exempt_types ?? []) exemptTypes.add(x)
    for (const x of d.exempt_type_groups ?? []) exemptTypeGroups.add(x)
    for (const x of d.exempt_methods ?? []) exemptMethods.add(x)
    for (const x of d.exempt_macros ?? []) exemptMacros.add(x)
    for (const [k, v] of Object.entries(d.threshold_overrides ?? {})) {
      if (thresholdOverrides[k] === undefined) thresholdOverrides[k] = v
      else if (
        typeof v === 'number' &&
        typeof thresholdOverrides[k] === 'number'
      ) {
        thresholdOverrides[k] = Math.max(thresholdOverrides[k], v)
      } else {
        thresholdOverrides[k] = v
      }
    }
  }
  if (comment) merged.comment = comment
  if (exemptTypes.size > 0) merged.exempt_types = [...exemptTypes]
  if (exemptTypeGroups.size > 0)
    merged.exempt_type_groups = [...exemptTypeGroups]
  if (exemptMethods.size > 0) merged.exempt_methods = [...exemptMethods]
  if (exemptMacros.size > 0) merged.exempt_macros = [...exemptMacros]
  if (Object.keys(thresholdOverrides).length > 0) {
    merged.threshold_overrides = thresholdOverrides
  }
  return merged
}

const findOwnerWorkspaceDir = (dir, workspaces) => {
  let best = ''
  for (const wsDir of workspaces) {
    if (wsDir === '.') continue
    if (dir === wsDir || dir.startsWith(`${wsDir}/`)) {
      if (wsDir.length > best.length) best = wsDir
    }
  }
  return best || (workspaces.includes('.') ? '.' : null)
}

const buildExpectedClippyMap = (spec, workspaces) => {
  const wsSet = new Set(workspaces)
  const pkgDeltas = spec.clippy?.package_deltas ?? {}
  const pendingClippyDeltas = spec.clippy?.pending_clippy_toml_deltas ?? {}
  const allTargets = new Set([
    ...workspaces,
    ...Object.keys(pkgDeltas),
    ...Object.keys(pendingClippyDeltas)
  ])
  const map = new Map()
  for (const dir of allTargets) {
    const isWs = wsSet.has(dir)
    const ownerWs = isWs ? null : findOwnerWorkspaceDir(dir, workspaces)
    const merged = isWs
      ? mergeClippyDeltas(pendingClippyDeltas[dir])
      : mergeClippyDeltas(
          ownerWs ? pendingClippyDeltas[ownerWs] : null,
          pkgDeltas[dir],
          pendingClippyDeltas[dir]
        )
    try {
      map.set(targetClippyRel(dir), renderClippyToml(spec, merged))
    } catch {
      // Invalid delta fields are already reported by validateDeltaRefs.
    }
  }
  return map
}

const validateDeltaRefs = (root, spec, workspaces, hasRel = null) => {
  const wsSet = new Set(workspaces)
  const baseThresholds = spec.clippy?.base?.thresholds ?? {}
  const checkRel = hasRel ?? ((rel) => existsSync(join(root, rel)))
  const errors = []
  const validateClippyDeltaFields = (prefix, dir, delta) => {
    for (const k of Object.keys(delta?.threshold_overrides ?? {})) {
      if (!Object.hasOwn(baseThresholds, k)) {
        errors.push({
          kind: 'invalid_threshold_override',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知阈值键 ${k}`
        })
      }
    }
  }
  for (const [pkgDir, delta] of Object.entries(
    spec.clippy?.package_deltas ?? {}
  )) {
    if (wsSet.has(pkgDir)) {
      errors.push({
        kind: 'invalid_package_delta',
        path: pkgDir,
        detail: `clippy.package_deltas[${pkgDir}] 与工作区路径重复`
      })
    }
    if (!checkRel(targetCargoRel(pkgDir))) {
      errors.push({
        kind: 'dead_delta_link',
        path: pkgDir,
        detail: `clippy.package_deltas[${pkgDir}] 缺少 Cargo.toml`
      })
    }
    validateClippyDeltaFields('clippy.package_deltas', pkgDir, delta)
  }
  for (const [dir, delta] of Object.entries(
    spec.clippy?.pending_clippy_toml_deltas ?? {}
  )) {
    if (!checkRel(targetCargoRel(dir))) {
      errors.push({
        kind: 'dead_delta_link',
        path: dir,
        detail: `clippy.pending_clippy_toml_deltas[${dir}] 缺少 Cargo.toml`
      })
    }
    if (typeof delta?.reason !== 'string' || !delta.reason.trim()) {
      errors.push({
        kind: 'invalid_pending_delta',
        path: dir,
        detail: `clippy.pending_clippy_toml_deltas[${dir}] 缺少 reason 说明`
      })
    }
    if (typeof delta?.todo !== 'string' || !delta.todo.trim()) {
      errors.push({
        kind: 'invalid_pending_delta',
        path: dir,
        detail: `clippy.pending_clippy_toml_deltas[${dir}] 缺少 todo 跟踪标识`
      })
    }
    validateClippyDeltaFields('clippy.pending_clippy_toml_deltas', dir, delta)
  }
  for (const wsDir of Object.keys(
    spec.workspace_lints?.workspace_deltas ?? {}
  )) {
    if (!wsSet.has(wsDir)) {
      errors.push({
        kind: 'dead_delta_link',
        path: wsDir,
        detail: `workspace_lints.workspace_deltas[${wsDir}] 不在工作区清单中`
      })
    }
  }
  for (const sDir of Object.keys(
    spec.workspace_lints?.standalone_workspaces ?? {}
  )) {
    if (!checkRel(targetCargoRel(sDir))) {
      errors.push({
        kind: 'dead_delta_link',
        path: sDir,
        detail: `workspace_lints.standalone_workspaces[${sDir}] 缺少 Cargo.toml`
      })
    }
  }
  for (const [key, info] of Object.entries(spec.clippy?.pending_deltas ?? {})) {
    for (const wsDir of info.workspaces ?? []) {
      if (!wsSet.has(wsDir)) {
        errors.push({
          kind: 'dead_delta_link',
          path: wsDir,
          detail: `clippy.pending_deltas.${key} 引用了不存在的工作区 ${wsDir}`
        })
      }
    }
  }
  return errors
}

const targetClippyRel = (dir) =>
  dir === '.' ? 'clippy.toml' : `${dir}/clippy.toml`

const targetCargoRel = (dir) =>
  dir === '.' ? 'Cargo.toml' : `${dir}/Cargo.toml`

export const checkLintConfig = async (base = DEFAULT_ROOT, opt = {}) => {
  const root = resolve(base)
  const { readRel, hasRel, deletedSet } = makeFileOps(root, opt)
  const { spec, workspaces } = await loadInputs(root, opt)
  const violations = validateDeltaRefs(root, spec, workspaces, hasRel)
  const pkgDeltas = spec.clippy?.package_deltas ?? {}
  const pendingClippyDeltas = spec.clippy?.pending_clippy_toml_deltas ?? {}
  const standalones = spec.workspace_lints?.standalone_workspaces ?? {}

  const expectedClippyMap = buildExpectedClippyMap(spec, workspaces)

  for (const [rel, expectedText] of expectedClippyMap.entries()) {
    const actualText = readRel(rel)
    if (actualText === null) {
      violations.push({
        kind: 'missing_clippy_toml',
        file: rel,
        detail: `${rel}: 缺失 clippy.toml`
      })
      continue
    }
    try {
      const actualParsed = Bun.TOML.parse(actualText)
      const expectedParsed = Bun.TOML.parse(expectedText)
      if (
        !isDeepStrictEqual(actualParsed, expectedParsed) ||
        actualText !== expectedText
      ) {
        violations.push({
          kind: 'clippy_toml_drift',
          file: rel,
          detail: `${rel}: 与 conf/lints.json 单源生成结果不一致，请运行 --write`
        })
      }
    } catch (err) {
      violations.push({
        kind: 'clippy_parse_error',
        file: rel,
        detail: `${rel}: TOML 解析失败: ${err?.message ?? String(err)}`
      })
    }
  }

  const foundSet = new Set(
    walkClippyFiles(root, root).filter((rel) => !deletedSet.has(rel))
  )
  for (const rel of opt.addedClippyRels ?? []) {
    const norm = rel.replaceAll('\\', '/')
    if (deletedSet.has(norm)) continue
    if (
      norm.startsWith(EXTERNAL + '/') &&
      !norm.startsWith(EXTERNAL_ADAPTER + '/')
    ) {
      continue
    }
    if (norm === 'clippy.toml' || norm.endsWith('/clippy.toml')) {
      foundSet.add(norm)
    }
  }
  const foundClippyRels = [...foundSet].sort()
  const unregisteredClippy = []
  for (const rel of foundClippyRels) {
    if (!expectedClippyMap.has(rel)) {
      unregisteredClippy.push(rel)
      violations.push({
        kind: 'unregistered_clippy_toml',
        file: rel,
        detail: `${rel}: 未登记的包级 clippy.toml 覆盖（请清理或登记显式 delta）`
      })
    }
  }

  const checkCargoLints = (relDir, standalone) => {
    const rel = targetCargoRel(relDir)
    const rawText = readRel(rel)
    if (rawText === null) {
      violations.push({
        kind: 'missing_cargo_toml',
        file: rel,
        detail: `${rel}: 缺失 Cargo.toml`
      })
      return
    }
    let parsed
    try {
      parsed = Bun.TOML.parse(rawText)
    } catch (err) {
      violations.push({
        kind: 'cargo_parse_error',
        file: rel,
        detail: `${rel}: TOML 解析失败: ${err?.message ?? String(err)}`
      })
      return
    }
    const actualLints = standalone ? parsed.lints : parsed.workspace?.lints
    const expectedLints = extractExpectedLintsTable(spec, relDir, standalone)
    if (!isDeepStrictEqual(actualLints, expectedLints)) {
      violations.push({
        kind: 'workspace_lints_drift',
        file: rel,
        detail: `${rel}: [${standalone ? 'lints' : 'workspace.lints'}] 与 conf/lints.json 不一致，请运行 --write`
      })
    }
  }

  for (const wsDir of workspaces) checkCargoLints(wsDir, false)
  for (const sDir of Object.keys(standalones)) checkCargoLints(sDir, true)

  return {
    ok: violations.length === 0,
    workspaces_checked: workspaces.length,
    package_overrides_checked: Object.keys(pkgDeltas).length,
    standalone_checked: Object.keys(standalones).length,
    unregistered_clippy_toml: unregisteredClippy,
    pending_deltas: Object.keys(spec.clippy?.pending_deltas ?? {}),
    pending_clippy_toml_deltas: Object.keys(pendingClippyDeltas),
    deferred_lints: Object.keys(spec.workspace_lints?.deferred_lints ?? {}),
    violations
  }
}

export const writeLintConfig = async (base = DEFAULT_ROOT) => {
  const { root, spec, workspaces } = await loadInputs(base)
  const refErrors = validateDeltaRefs(root, spec, workspaces)
  if (refErrors.length > 0) {
    throw new Error(refErrors.map((e) => e.detail).join('\n'))
  }
  const pkgDeltas = spec.clippy?.package_deltas ?? {}
  const standalones = spec.workspace_lints?.standalone_workspaces ?? {}

  const expectedClippyMap = buildExpectedClippyMap(spec, workspaces)

  const written = []
  const removed = []
  for (const [rel, content] of expectedClippyMap.entries()) {
    // Validate generated TOML parses cleanly before touching disk.
    Bun.TOML.parse(content)
    const abs = join(root, rel)
    const prev = existsSync(abs) ? readFileSync(abs, 'utf8') : null
    if (prev !== content) {
      writeFileSync(abs, content, 'utf8')
      written.push(rel)
    }
  }

  for (const rel of walkClippyFiles(root, root)) {
    if (!expectedClippyMap.has(rel)) {
      unlinkSync(join(root, rel))
      removed.push(rel)
    }
  }

  const writeCargoLints = (relDir, standalone) => {
    const rel = targetCargoRel(relDir)
    const abs = join(root, rel)
    const rawText = readFileSync(abs, 'utf8')
    const delta = standalone ? standalones[relDir] : null
    const prefix = delta?.section_prefix ?? 'workspace.lints'
    const rendered = renderLintsSection(spec, relDir, standalone)
    const nextText = replaceLintsInCargoToml(rawText, rendered, prefix)
    if (nextText !== rawText) {
      Bun.TOML.parse(nextText)
      writeFileSync(abs, nextText, 'utf8')
      written.push(rel)
    }
  }

  for (const wsDir of workspaces) writeCargoLints(wsDir, false)
  for (const sDir of Object.keys(standalones)) writeCargoLints(sDir, true)

  return {
    ok: true,
    written,
    removed,
    workspaces_total: workspaces.length,
    package_overrides_total: Object.keys(pkgDeltas).length,
    standalone_total: Object.keys(standalones).length
  }
}

if (import.meta.main) {
  const args = Bun.argv.slice(2)
  let root = DEFAULT_ROOT
  let mode = ''
  let json = false
  for (let i = 0; i < args.length; i++) {
    const a = args[i]
    if (a === '-h' || a === '--help') {
      console.log(
        '用法: ./tool/generateLintConfig.js (--check | --write) [--root <dir>] [--json]'
      )
      process.exit(0)
    } else if (a === '--check') mode = 'check'
    else if (a === '--write') mode = 'write'
    else if (a === '--json') json = true
    else if (a === '--root' && i + 1 < args.length) root = args[++i]
    else if (a.startsWith('--root=')) root = a.slice(7)
    else {
      console.error('未知选项: ' + a)
      process.exit(2)
    }
  }
  if (!mode) {
    console.error('必须指定 --check 或 --write')
    process.exit(2)
  }

  if (mode === 'write') {
    const res = await writeLintConfig(root)
    if (json) console.log(JSON.stringify(res, null, 2))
    else {
      console.log(
        `Lint 配置生成完成: 工作区 ${res.workspaces_total} | 包级例外 ${res.package_overrides_total} | 独立工作区 ${res.standalone_total} | 写入 ${res.written.length} | 清理多余覆盖 ${res.removed.length}`
      )
      for (const f of res.written) console.log(`  ~ ${f}`)
      for (const f of res.removed) console.log(`  - ${f}`)
    }
    process.exit(0)
  }

  const res = await checkLintConfig(root)
  if (json) console.log(JSON.stringify(res, null, 2))
  else {
    console.log(
      `Lint 配置校验${res.ok ? '通过' : '失败'}: 工作区 ${res.workspaces_checked} | 包级例外 ${res.package_overrides_checked} | 独立工作区 ${res.standalone_checked} | 违例 ${res.violations.length}`
    )
    for (const v of res.violations) {
      console.log(`- [${v.kind}] ${v.detail}`)
    }
  }
  if (!res.ok) process.exit(1)
}
