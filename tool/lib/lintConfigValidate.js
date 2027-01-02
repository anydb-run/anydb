// Schema and reference validator for conf/lints.json deltas.
import { existsSync } from 'node:fs'
import { join } from 'node:path'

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

const entryPath = (entry) => (typeof entry === 'string' ? entry : entry.path)
const targetCargoRel = (dir) =>
  dir === '.' ? 'Cargo.toml' : `${dir}/Cargo.toml`

export const validateDeltaRefs = (root, spec, workspaces, hasRel = null) => {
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
  const errors = []

  const validateClippyDeltaFields = (prefix, dir, delta) => {
    if (!delta || typeof delta !== 'object' || Array.isArray(delta)) {
      errors.push({
        kind: 'invalid_delta_shape',
        path: dir,
        detail: `${prefix}[${dir}] 必须为对象`
      })
      return
    }
    for (const key of Object.keys(delta)) {
      if (!ALLOWED_CLIPPY_DELTA_KEYS.has(key)) {
        errors.push({
          kind: 'unknown_delta_field',
          path: dir,
          detail: `${prefix}[${dir}] 含未知字段 ${key}`
        })
      }
    }
    for (const grp of delta.exempt_type_groups ?? []) {
      if (!validTypeGroups.has(grp)) {
        errors.push({
          kind: 'invalid_exempt_type_group',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 disallowed_type_groups 组名 ${grp}`
        })
      }
    }
    for (const ty of delta.exempt_types ?? []) {
      if (!validTypes.has(ty)) {
        errors.push({
          kind: 'invalid_exempt_type',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 exempt_types 条目 ${ty}`
        })
      }
    }
    for (const m of delta.exempt_methods ?? []) {
      if (!validMethods.has(m)) {
        errors.push({
          kind: 'invalid_exempt_method',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 exempt_methods 条目 ${m}`
        })
      }
    }
    for (const mac of delta.exempt_macros ?? []) {
      if (!validMacros.has(mac)) {
        errors.push({
          kind: 'invalid_exempt_macro',
          path: dir,
          detail: `${prefix}[${dir}] 引用了未知 exempt_macros 条目 ${mac}`
        })
      }
    }
    for (const k of Object.keys(delta.threshold_overrides ?? {})) {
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
    }
    validateClippyDeltaFields('clippy.pending_clippy_toml_deltas', dir, delta)
  }

  const validateWsLintsDelta = (prefix, dir, delta, allowedKeys) => {
    if (!delta || typeof delta !== 'object' || Array.isArray(delta)) return
    for (const key of Object.keys(delta)) {
      if (!allowedKeys.has(key)) {
        errors.push({
          kind: 'unknown_delta_field',
          path: dir,
          detail: `${prefix}[${dir}] 含未知字段 ${key}`
        })
      }
    }
    for (const r of delta.omit_rust ?? []) {
      if (!Object.hasOwn(baseRustLints, r)) {
        errors.push({
          kind: 'invalid_omit_rust',
          path: dir,
          detail: `${prefix}[${dir}] omit_rust 引用了未知 lint ${r}`
        })
      }
    }
    for (const c of delta.omit_clippy ?? []) {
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
