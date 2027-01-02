// Schema, reference, and test-only exemption enforcement for conf/lints.json.
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { isBenchOrTestRel, isProdSrcRel, stripRustCode } from './rustScan.js'

const ALLOWED_CLIPPY_DELTA_KEYS = new Set([
  'comment',
  'exempt_types',
  'exempt_type_groups',
  'exempt_methods',
  'exempt_macros',
  'threshold_overrides',
  'reason',
  'todo',
  'pending_audit'
])
const ALLOWED_PENDING_CLIPPY_DELTA_KEYS = new Set([
  ...ALLOWED_CLIPPY_DELTA_KEYS,
  'test_exempt_types',
  'test_exempt_methods',
  'test_exempt_macros'
])
const ALLOWED_WS_DELTA_KEYS = new Set(['omit_rust', 'omit_clippy', 'reason'])
const ALLOWED_STANDALONE_KEYS = new Set([
  'section_prefix',
  'omit_rust',
  'omit_clippy',
  'reason'
])
const TODO_ID_RE = /^(?:[A-Z]{2,}[0-9]+_[0-9]+|w[0-9]+[a-z0-9_]*)$/
const VALKEY_RPC_TODO_SCOPE_RE =
  /^(?:spi\/worker|app\/srv|db\/valkey)(?:\/|$)/
const FORBIDDEN_SELF_TODOS = new Set(['GV9_19'])

const SKIP_SRC_SCAN_DIRS = new Set([
  '.git',
  '.codegraph',
  'target',
  'node_modules',
  'issue',
  'sh',
  'i18n',
  'tests',
  'benches',
  'examples',
  'mock'
])

const SYM_MATCHERS = {
  'std::sync::Arc':
    /(?:std|alloc)::sync::(?:Arc\b|\{[^}]*\bArc\b)|(?<![:\w])Arc(?:::|<)/,
  'alloc::sync::Arc':
    /(?:std|alloc)::sync::(?:Arc\b|\{[^}]*\bArc\b)|(?<![:\w])Arc(?:::|<)/,
  'std::sync::Weak': /(?:std|alloc)::sync::(?:Weak\b|\{[^}]*\bWeak\b)/,
  'alloc::sync::Weak': /(?:std|alloc)::sync::(?:Weak\b|\{[^}]*\bWeak\b)/,
  'std::sync::Mutex': /std::sync::(?:Mutex\b|\{[^}]*\bMutex\b)/,
  'std::sync::RwLock': /std::sync::(?:RwLock\b|\{[^}]*\bRwLock\b)/,
  'std::sync::Condvar::new': /(?:std::sync::)?Condvar::new\s*\(/,
  'std::thread::spawn': /(?:std::)?thread::spawn\s*\(|use\s+std::thread::spawn\b/,
  'std::thread::Builder::spawn': /(?:std::)?thread::Builder\b/,
  'std::thread::Builder::spawn_unchecked': /(?:std::)?thread::Builder\b/,
  'std::thread::Builder::spawn_scoped': /(?:std::)?thread::Builder\b/,
  'std::process::Command::new': /(?:std::process::)?Command::new\s*\(/,
  'std::sync::mpsc::channel':
    /std::sync::mpsc::(?:channel\b|\{[^}]*\bchannel\b)/,
  'std::sync::mpsc::sync_channel':
    /std::sync::mpsc::(?:sync_channel\b|\{[^}]*\bsync_channel\b)/,
  'std::time::Instant::now': /(?:std::time::)?Instant::now\s*\(/,
  'std::println': /\bprintln!\s*\(/,
  'std::eprintln': /\beprintln!\s*\(/,
  'std::dbg': /\bdbg!\s*\(/
}

const escapeRegex = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')

const buildSymbolMatcher = (sym) => {
  if (SYM_MATCHERS[sym]) return SYM_MATCHERS[sym]
  if (sym.includes('::atomic::')) {
    const leaf = sym.split('::').pop()
    return new RegExp(`\\b${escapeRegex(leaf)}\\b`)
  }
  if (sym.startsWith('parking_lot::')) {
    const leaf = sym.split('::').pop()
    return new RegExp(`parking_lot::(?:${escapeRegex(leaf)}\\b|\\{[^}]*\\b${escapeRegex(leaf)}\\b)`)
  }
  return new RegExp(escapeRegex(sym))
}

const entryPath = (entry) => (typeof entry === 'string' ? entry : entry.path)
const targetCargoRel = (dir) =>
  dir === '.' ? 'Cargo.toml' : `${dir}/Cargo.toml`
const isPlainObject = (val) =>
  Boolean(val) && typeof val === 'object' && !Array.isArray(val)

export const findOwnerWorkspaceDir = (dir, workspaces) => {
  let best = ''
  for (const wsDir of workspaces) {
    if (wsDir === '.') continue
    if (dir === wsDir || dir.startsWith(`${wsDir}/`)) {
      if (wsDir.length > best.length) best = wsDir
    }
  }
  return best || (workspaces.includes('.') ? '.' : null)
}

export const validateDeltaRefs = (
  root,
  spec,
  workspaces,
  hasRel = null,
  opt = {}
) => {
  const wsSet = new Set(workspaces)
  const typeGroups = spec.clippy?.base?.disallowed_type_groups ?? {}
  const validTypeGroups = new Set(Object.keys(typeGroups))
  const validTypes = new Set(
    Object.values(typeGroups).flat().map(entryPath)
  )
  const validMethods = new Set(
    (spec.clippy?.base?.disallowed_methods ?? []).map(entryPath)
  )
  const validMacros = new Set(
    (spec.clippy?.base?.disallowed_macros ?? []).map(entryPath)
  )
  const baseThresholds = spec.clippy?.base?.thresholds ?? {}
  const baseRustLints = spec.workspace_lints?.base?.rust ?? {}
  const baseClippyLints = spec.workspace_lints?.base?.clippy ?? {}
  const checkRel = hasRel ?? ((rel) => existsSync(join(root, rel)))
  const closedTodoIds = new Set(opt.closedTodoIds ?? [])
  const errors = []

  const checkStringArrayField = (prefix, dir, delta, field) => {
    const val = delta[field]
    if (val === undefined) return []
    if (
      !Array.isArray(val) ||
      val.some((item) => typeof item !== 'string' || !item.trim())
    ) {
      errors.push({
        kind: 'invalid_delta_shape',
        path: dir,
        detail: `${prefix}[${dir}].${field} 必须为非空字符串数组`
      })
      return []
    }
    return val
  }

  const validateClippyDeltaFields = (
    prefix,
    dir,
    delta,
    allowedKeys = ALLOWED_CLIPPY_DELTA_KEYS
  ) => {
    if (!isPlainObject(delta)) {
      errors.push({
        kind: 'invalid_delta_shape',
        path: dir,
        detail: `${prefix}[${dir}] 必须为对象`
      })
      return
    }
    for (const key of Object.keys(delta)) {
      if (!allowedKeys.has(key)) {
        errors.push({
          kind: 'unknown_delta_field',
          path: dir,
          detail: `${prefix}[${dir}] 含未知字段 ${key}`
        })
      }
    }
    checkStringArrayField(prefix, dir, delta, 'comment')
    for (const grp of checkStringArrayField(
      prefix,
      dir,
      delta,
      'exempt_type_groups'
    )) {
      if (!validTypeGroups.has(grp)) {
        errors.push({
          kind: 'invalid_exempt_type_group',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 disallowed_type_groups 组名 ${grp}`
        })
      }
    }
    const exemptTypes = checkStringArrayField(prefix, dir, delta, 'exempt_types')
    for (const ty of exemptTypes) {
      if (!validTypes.has(ty)) {
        errors.push({
          kind: 'invalid_exempt_type',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 exempt_types 条目 ${ty}`
        })
      }
    }
    const exemptMethods = checkStringArrayField(
      prefix,
      dir,
      delta,
      'exempt_methods'
    )
    for (const m of exemptMethods) {
      if (!validMethods.has(m)) {
        errors.push({
          kind: 'invalid_exempt_method',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 exempt_methods 条目 ${m}`
        })
      }
    }
    const exemptMacros = checkStringArrayField(
      prefix,
      dir,
      delta,
      'exempt_macros'
    )
    for (const mac of exemptMacros) {
      if (!validMacros.has(mac)) {
        errors.push({
          kind: 'invalid_exempt_macro',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 exempt_macros 条目 ${mac}`
        })
      }
    }

    const testExemptTypes = checkStringArrayField(
      prefix,
      dir,
      delta,
      'test_exempt_types'
    )
    for (const ty of testExemptTypes) {
      if (!validTypes.has(ty)) {
        errors.push({
          kind: 'invalid_exempt_type',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 test_exempt_types 条目 ${ty}`
        })
      }
      if (exemptTypes.includes(ty)) {
        errors.push({
          kind: 'invalid_pending_delta',
          path: dir,
          detail: `${prefix}[${dir}] test_exempt_types 与 exempt_types 重复登记 ${ty}`
        })
      }
    }
    const testExemptMethods = checkStringArrayField(
      prefix,
      dir,
      delta,
      'test_exempt_methods'
    )
    for (const m of testExemptMethods) {
      if (!validMethods.has(m)) {
        errors.push({
          kind: 'invalid_exempt_method',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 test_exempt_methods 条目 ${m}`
        })
      }
      if (exemptMethods.includes(m)) {
        errors.push({
          kind: 'invalid_pending_delta',
          path: dir,
          detail: `${prefix}[${dir}] test_exempt_methods 与 exempt_methods 重复登记 ${m}`
        })
      }
    }
    const testExemptMacros = checkStringArrayField(
      prefix,
      dir,
      delta,
      'test_exempt_macros'
    )
    for (const mac of testExemptMacros) {
      if (!validMacros.has(mac)) {
        errors.push({
          kind: 'invalid_exempt_macro',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 test_exempt_macros 条目 ${mac}`
        })
      }
      if (exemptMacros.includes(mac)) {
        errors.push({
          kind: 'invalid_pending_delta',
          path: dir,
          detail: `${prefix}[${dir}] test_exempt_macros 与 exempt_macros 重复登记 ${mac}`
        })
      }
    }

    if (delta.threshold_overrides !== undefined) {
      if (!isPlainObject(delta.threshold_overrides)) {
        errors.push({
          kind: 'invalid_delta_shape',
          path: dir,
          detail: `${prefix}[${dir}].threshold_overrides 必须为对象`
        })
      } else {
        for (const k of Object.keys(delta.threshold_overrides)) {
          if (!Object.hasOwn(baseThresholds, k)) {
            errors.push({
              kind: 'invalid_threshold_override',
              path: dir,
              detail: `${prefix}[${dir}] 引用了未知阈值键 ${k}`
            })
          }
        }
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
    const todo = typeof delta?.todo === 'string' ? delta.todo.trim() : ''
    if (!todo || !TODO_ID_RE.test(todo)) {
      errors.push({
        kind: 'invalid_pending_delta',
        path: dir,
        detail: `clippy.pending_clippy_toml_deltas[${dir}] todo 跟踪标识格式非法: ${String(delta?.todo ?? '')}`
      })
    } else if (todo === 'CG1_12' && !VALKEY_RPC_TODO_SCOPE_RE.test(dir)) {
      errors.push({
        kind: 'invalid_pending_delta',
        path: dir,
        detail: `clippy.pending_clippy_toml_deltas[${dir}] 禁止错挂 Valkey RPC 卡片 CG1_12`
      })
    } else if (FORBIDDEN_SELF_TODOS.has(todo) || closedTodoIds.has(todo)) {
      errors.push({
        kind: 'invalid_pending_delta',
        path: dir,
        detail: `clippy.pending_clippy_toml_deltas[${dir}] 禁止挂靠已结项或无效跟踪卡片 ${todo}`
      })
    }
    validateClippyDeltaFields(
      'clippy.pending_clippy_toml_deltas',
      dir,
      delta,
      ALLOWED_PENDING_CLIPPY_DELTA_KEYS
    )
  }

  const validateWsLintsDelta = (prefix, dir, delta, allowedKeys) => {
    if (!isPlainObject(delta)) {
      errors.push({
        kind: 'invalid_delta_shape',
        path: dir,
        detail: `${prefix}[${dir}] 必须为对象`
      })
      return
    }
    for (const key of Object.keys(delta)) {
      if (!allowedKeys.has(key)) {
        errors.push({
          kind: 'unknown_delta_field',
          path: dir,
          detail: `${prefix}[${dir}] 含未知字段 ${key}`
        })
      }
    }
    for (const r of checkStringArrayField(prefix, dir, delta, 'omit_rust')) {
      if (!Object.hasOwn(baseRustLints, r)) {
        errors.push({
          kind: 'invalid_omit_rust',
          path: dir,
          detail: `${prefix}[${dir}] omit_rust 引用了未知 lint ${r}`
        })
      }
    }
    for (const c of checkStringArrayField(prefix, dir, delta, 'omit_clippy')) {
      if (!Object.hasOwn(baseClippyLints, c)) {
        errors.push({
          kind: 'invalid_omit_clippy',
          path: dir,
          detail: `${prefix}[${dir}] omit_clippy 引用了未知 lint ${c}`
        })
      }
    }
  }

  for (const [wsDir, delta] of Object.entries(
    spec.workspace_lints?.workspace_deltas ?? {}
  )) {
    if (!wsSet.has(wsDir)) {
      errors.push({
        kind: 'dead_delta_link',
        path: wsDir,
        detail: `workspace_lints.workspace_deltas[${wsDir}] 不在工作区清单中`
      })
    }
    validateWsLintsDelta(
      'workspace_lints.workspace_deltas',
      wsDir,
      delta,
      ALLOWED_WS_DELTA_KEYS
    )
  }

  for (const [sDir, delta] of Object.entries(
    spec.workspace_lints?.standalone_workspaces ?? {}
  )) {
    if (!checkRel(targetCargoRel(sDir))) {
      errors.push({
        kind: 'dead_delta_link',
        path: sDir,
        detail: `workspace_lints.standalone_workspaces[${sDir}] 缺少 Cargo.toml`
      })
    }
    validateWsLintsDelta(
      'workspace_lints.standalone_workspaces',
      sDir,
      delta,
      ALLOWED_STANDALONE_KEYS
    )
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

const findMatchingDeltaScope = (relFile, keys) => {
  let best = ''
  for (const k of keys) {
    if (k === '.') continue
    if (relFile.startsWith(`${k}/`) && k.length > best.length) best = k
  }
  return best || (keys.includes('.') ? '.' : null)
}

export const resolveEffectiveTestExemptions = (spec, workspaces, relFile) => {
  const pending = spec?.clippy?.pending_clippy_toml_deltas ?? {}
  const pkgDeltas = spec?.clippy?.package_deltas ?? {}
  const pendingKeys = Object.keys(pending)
  const pkgKeys = Object.keys(pkgDeltas)
  const pendingScope = findMatchingDeltaScope(relFile, pendingKeys)
  const pkgScope = findMatchingDeltaScope(relFile, pkgKeys)
  const ownerWs = pendingScope
    ? findOwnerWorkspaceDir(pendingScope, workspaces)
    : findOwnerWorkspaceDir(relFile, workspaces)

  const prodExempt = new Set()
  const addProd = (delta) => {
    if (!delta) return
    for (const grp of delta.exempt_type_groups ?? []) {
      for (const m of spec.clippy?.base?.disallowed_type_groups?.[grp] ?? []) {
        prodExempt.add(entryPath(m))
      }
    }
    for (const s of delta.exempt_types ?? []) prodExempt.add(s)
    for (const s of delta.exempt_methods ?? []) prodExempt.add(s)
    for (const s of delta.exempt_macros ?? []) prodExempt.add(s)
  }
  if (pkgScope) addProd(pkgDeltas[pkgScope])
  if (pendingScope) addProd(pending[pendingScope])
  if (ownerWs && ownerWs !== pendingScope) addProd(pending[ownerWs])

  const testExemptMap = new Map()
  const addTestOnly = (scope, delta) => {
    if (!delta) return
    for (const list of [
      delta.test_exempt_types ?? [],
      delta.test_exempt_methods ?? [],
      delta.test_exempt_macros ?? []
    ]) {
      for (const sym of list) {
        if (!prodExempt.has(sym) && !testExemptMap.has(sym)) {
          testExemptMap.set(sym, scope)
        }
      }
    }
  }
  if (pendingScope) addTestOnly(pendingScope, pending[pendingScope])
  if (ownerWs && ownerWs !== pendingScope) addTestOnly(ownerWs, pending[ownerWs])
  return testExemptMap
}

export const scanTestExemptLeaksInLines = (
  spec,
  workspaces,
  rel,
  rawText,
  addedLineSet = null
) => {
  if (!isProdSrcRel(rel) || isBenchOrTestRel(rel)) return []
  const testExemptMap = resolveEffectiveTestExemptions(spec, workspaces, rel)
  if (testExemptMap.size === 0) return []

  const matchers = [...testExemptMap.entries()].map(([sym, scope]) => ({
    sym,
    scope,
    rx: buildSymbolMatcher(sym)
  }))
  if (!matchers.some(({ rx }) => rx.test(rawText))) return []
  const strippedLines = stripRustCode(rawText, { stripAttrs: true }).split('\n')
  const lineNums = addedLineSet
    ? [...addedLineSet].sort((a, b) => a - b)
    : strippedLines.map((_, idx) => idx + 1)

  const hits = []
  for (const lineNum of lineNums) {
    const ln = strippedLines[lineNum - 1]
    if (!ln) continue
    for (const { sym, scope, rx } of matchers) {
      if (rx.test(ln)) {
        hits.push({
          kind: 'prod_test_only_exemption_leak',
          file: rel,
          line: lineNum,
          symbol: sym,
          scope,
          detail: `${rel}:${lineNum}: 禁止在生产 src/ 引入仅测试豁免符号 ${sym}（来自 ${scope}）`
        })
      }
    }
  }
  return hits
}

const walkProdSrcRsFiles = (root, dirRel, out = []) => {
  const absDir = dirRel === '.' ? root : join(root, dirRel)
  if (!existsSync(absDir)) return out
  for (const ent of readdirSync(absDir, { withFileTypes: true })) {
    if (SKIP_SRC_SCAN_DIRS.has(ent.name)) continue
    const rel = dirRel === '.' ? ent.name : `${dirRel}/${ent.name}`
    if (ent.isDirectory()) {
      walkProdSrcRsFiles(root, rel, out)
    } else if (ent.isFile() && ent.name.endsWith('.rs')) {
      if (isProdSrcRel(rel) && !isBenchOrTestRel(rel)) out.push(rel)
    }
  }
  return out
}

export const scanAllTestExemptSrcLeaks = (
  root,
  spec,
  workspaces,
  readRel = null
) => {
  const pending = spec?.clippy?.pending_clippy_toml_deltas ?? {}
  const scopes = Object.entries(pending)
    .filter(
      ([, d]) =>
        (d?.test_exempt_types?.length ?? 0) > 0 ||
        (d?.test_exempt_methods?.length ?? 0) > 0 ||
        (d?.test_exempt_macros?.length ?? 0) > 0
    )
    .map(([scope]) => scope)
  if (scopes.length === 0) return []

  const seenRel = new Set()
  const violations = []
  const readText =
    readRel ??
    ((rel) => {
      const abs = join(root, rel)
      return existsSync(abs) ? readFileSync(abs, 'utf8') : null
    })

  for (const scope of scopes) {
    for (const rel of walkProdSrcRsFiles(root, scope)) {
      if (seenRel.has(rel)) continue
      seenRel.add(rel)
      const rawText = readText(rel)
      if (rawText === null) continue
      violations.push(...scanTestExemptLeaksInLines(spec, workspaces, rel, rawText))
    }
  }
  return violations
}

export const loadLintSpecForGate = async (anydbDir, readFn = null) => {
  const readText =
    readFn ??
    ((rel) => {
      const abs = join(anydbDir, rel)
      return existsSync(abs) ? readFileSync(abs, 'utf8') : null
    })
  const specText = readText('conf/lints.json')
  if (specText === null) return null
  const spec = JSON.parse(specText)
  let modules
  if (readFn) {
    const modText = readText('conf/modules.js')
    if (modText === null) return null
    const dataUrl =
      'data:text/javascript;base64,' +
      Buffer.from(modText, 'utf8').toString('base64')
    ;({ default: modules } = await import(dataUrl))
  } else {
    const modPath = join(anydbDir, 'conf/modules.js')
    if (!existsSync(modPath)) return null
    ;({ default: modules } = await import(
      pathToFileURL(modPath).href + `?t=${Date.now()}`
    ))
  }
  if (!Array.isArray(modules)) throw new Error('conf/modules.js 必须导出数组')
  return { spec, workspaces: ['.', ...modules] }
}
