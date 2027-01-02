#!/usr/bin/env bun
// Zero-cargo, zero-external-dep sub-2s static gate for pre-commit and CI governance.
import { existsSync, readFileSync } from 'node:fs'
import { basename, join, resolve } from 'node:path'
import {
  checkAddedTestsViaAudit,
  checkCargoTopology,
  collectGitChanges,
  parseNameStatusZ,
  parseUnifiedAddedLines,
  readRepoFileText,
  scanDiffRsLines
} from './lib/fastGateScan.js'
import {
  checkRatchetIncremental,
  evaluateRatchet,
  loadRatchetJson,
  resolveAnydbAndRatchetPaths,
  scanRatchetState
} from './lib/ratchet.js'
import {
  REDLINE_PATTERN_MAP,
  classifyClippyConfig,
  countFileLines,
  hasCfgTestAttr,
  isProdSrcRel,
  isTestRel,
  isWorkerdAdapterRel,
  isWorkerdUpstream,
  stripRustCode,
  walkAnydbRsFiles,
  walkFiles
} from './lib/rustScan.js'

const DEFAULT_ANYDB = resolve(import.meta.dirname, '..')
const MICRO_CRATE_MAX_LINES = 100

const runFullBaselineGate = async (anydbDir, ratchetPath, opt = {}) => {
  const violations = []
  const warnings = []
  const t0 = performance.now()
  const topoRes = await checkCargoTopology(anydbDir, {
    runFullTopoOrphans: true,
    strictFacade: Boolean(opt.strictFacade),
    warnings
  })
  violations.push(...topoRes.violations)

  const ratchet = loadRatchetJson(ratchetPath)
  let ratchetTotals = null
  if (ratchet) {
    const state = scanRatchetState(anydbDir, ratchet.thresholds)
    const evalRes = evaluateRatchet(ratchet, state)
    violations.push(...evalRes.violations)
    ratchetTotals = state.totals
  }

  const srcFiles = walkAnydbRsFiles(anydbDir, { kind: 'src' })
  const testFiles = walkAnydbRsFiles(anydbDir, { kind: 'tests' })
  for (const { fp, rel } of [...srcFiles, ...testFiles]) {
    const rawText = readFileSync(fp, 'utf8')
    const lineCount = countFileLines(rawText)
    if (!ratchet && lineCount > 800) {
      violations.push({
        kind: 'over_800_lines',
        file: rel,
        line: lineCount,
        detail: `${rel}:${lineCount}: 单文件超过 800 行上限`
      })
    }
    const isSrc = isProdSrcRel(rel)
    if (
      !rawText.includes('allow') &&
      !(isSrc && rawText.includes('cfg')) &&
      !(isSrc && rawText.includes('std::collections'))
    ) {
      continue
    }
    const strippedLines = stripRustCode(rawText, { stripAttrs: false }).split(
      '\n'
    )
    for (let i = 0; i < strippedLines.length; i++) {
      const ln = strippedLines[i]
      if (!ln) continue
      if (REDLINE_PATTERN_MAP.allow_attr.test(ln)) {
        violations.push({
          kind: 'allow_attr',
          file: rel,
          line: i + 1,
          detail: `${rel}:${i + 1}: 存在禁用 #[allow]/#![allow]`
        })
      }
      if (isSrc && hasCfgTestAttr(ln)) {
        const nextWin = `${strippedLines[i + 1] ?? ''}\n${strippedLines[i + 2] ?? ''}`
        const isPathForward = /#\[\s*path\s*=/.test(nextWin)
        const item = {
          kind: isPathForward ? 'cfg_test_path_forwarder' : 'cfg_test_in_src',
          file: rel,
          line: i + 1,
          detail: `${rel}:${i + 1}: 存在 src/ ${isPathForward ? '#[path] 挂载测试入口' : '内联 #[cfg(test)]'}`
        }
        if (isPathForward) warnings.push(item)
        else violations.push(item)
      }
      if (isSrc && REDLINE_PATTERN_MAP.std_hashmap.test(ln)) {
        violations.push({
          kind: 'std_hashmap',
          file: rel,
          line: i + 1,
          detail: `${rel}:${i + 1}: 存在 std::collections::{HashMap, HashSet}`
        })
      }
    }
  }

  return {
    ok: violations.length === 0,
    mode: 'all',
    elapsedMs: Math.round(performance.now() - t0),
    crateCount: topoRes.crateCount,
    changedCount: srcFiles.length + testFiles.length,
    ratchetTotals,
    violations,
    warnings
  }
}

const runFastGate = async (opt = {}) => {
  const t0 = performance.now()
  const { anydbDir, ratchetPath } = resolveAnydbAndRatchetPaths({
    ...opt,
    anydb: opt.anydb || DEFAULT_ANYDB
  })
  if (!existsSync(anydbDir)) throw new Error(`找不到 anydb 目录: ${anydbDir}`)

  if (
    opt.all ||
    (!opt.staged && !opt.diff && (!opt.files || opt.files.length === 0))
  ) {
    return runFullBaselineGate(anydbDir, ratchetPath, opt)
  }

  const { mode, changed, addedLinesByFile } = collectGitChanges(anydbDir, {
    staged: Boolean(opt.staged),
    diffRef: opt.diff,
    files: opt.files
  })

  const violations = []
  const warnings = []
  const ratchet = loadRatchetJson(ratchetPath)
  if (changed.length === 0) {
    return {
      ok: true,
      mode,
      elapsedMs: Math.round(performance.now() - t0),
      crateCount: 0,
      changedCount: 0,
      violations,
      warnings
    }
  }

  const changedRels = []
  const changedTestRels = []
  const orphanTouchedRels = []
  const fileCache = new Map()
  let hasCargoOrModuleChange = false
  let hasLintConfigChange = false
  let sharedLibTouched = false

  for (const entry of changed) {
    const rel = entry.path.replaceAll('\\', '/')
    changedRels.push(rel)
    if (
      (rel.startsWith('alg/') || rel.startsWith('hio/')) &&
      !rel.startsWith('issue/')
    ) {
      sharedLibTouched = true
    }
    if (basename(rel) === 'Cargo.toml' || rel === 'conf/modules.js') {
      hasCargoOrModuleChange = true
      hasLintConfigChange = true
    }
    if (basename(rel) === 'clippy.toml' || rel === 'conf/lints.json') {
      hasLintConfigChange = true
    }
    if (
      (entry.status === 'A' || entry.status === 'D') &&
      (rel.endsWith('.rs') || basename(rel) === 'Cargo.toml')
    ) {
      orphanTouchedRels.push(rel)
    }
    if (entry.status === 'D') continue

    if (basename(rel) === 'clippy.toml') {
      const txt = readRepoFileText(anydbDir, rel, opt.staged)
      if (txt !== null) {
        const bucket = classifyClippyConfig(rel, txt)
        if (
          bucket === 'parse_error' ||
          bucket === 'truncated_hash_only' ||
          bucket === 'other_custom'
        ) {
          violations.push({
            kind: 'clippy_drift',
            file: rel,
            detail: `${rel}: clippy.toml 不可退化或解析失败 (${bucket})`
          })
        }
      }
      continue
    }

    if (
      entry.status === 'A' &&
      basename(rel) === 'Cargo.toml' &&
      !isWorkerdUpstream(rel)
    ) {
      const srcDir = join(resolve(anydbDir, rel, '..'), 'src')
      if (existsSync(srcDir)) {
        let totalSrcLines = 0
        for (const fp of walkFiles(srcDir, (_, n) => n.endsWith('.rs'))) {
          totalSrcLines += countFileLines(readFileSync(fp, 'utf8'))
        }
        if (totalSrcLines < MICRO_CRATE_MAX_LINES) {
          warnings.push({
            kind: 'micro_crate_admission',
            file: rel,
            detail: `${rel}: 新建微型 crate 准入提醒 (src 共 ${totalSrcLines} 行 < ${MICRO_CRATE_MAX_LINES} 行)`
          })
        }
      }
    }

    if (!rel.endsWith('.rs')) continue
    if (isWorkerdUpstream(rel) && !isWorkerdAdapterRel(rel)) continue

    const rawText = readRepoFileText(anydbDir, rel, opt.staged)
    if (rawText === null) continue
    fileCache.set(rel, rawText)
    if (isTestRel(rel)) changedTestRels.push(rel)

    const scanRes = scanDiffRsLines(rel, rawText, addedLinesByFile.get(rel), {
      ratchet,
      nearLimitMin: ratchet?.thresholds?.near_limit_min ?? 750,
      maxLines: ratchet?.thresholds?.max_lines ?? 800
    })
    violations.push(...scanRes.violations)
    warnings.push(...scanRes.warnings)
  }

  if (sharedLibTouched) {
    warnings.push({
      kind: 'shared_lib_snapshot_notice',
      file: 'alg/ | hio/',
      detail: '触碰 alg/ 或 hio/ 共享库目录，合入前请核对 sharedCheck.js'
    })
  }

  let crateCount = 0
  if (hasCargoOrModuleChange || orphanTouchedRels.length > 0) {
    const changedCargoSet = new Set(
      changedRels.filter((r) => basename(r) === 'Cargo.toml')
    )
    const topoRes = await checkCargoTopology(anydbDir, {
      runCargoPath: hasCargoOrModuleChange,
      orphanTouchedRels,
      changedCargoSet,
      strictFacade: Boolean(opt.strictFacade),
      warnings
    })
    crateCount = topoRes.crateCount
    violations.push(...topoRes.violations)
  }

  if (ratchet) {
    const stagedSet = opt.staged ? new Set(changedRels) : null
    const incRatchet = checkRatchetIncremental(anydbDir, ratchet, changedRels, {
      fileCache,
      stagedSet,
      readFileText: (rel) => readRepoFileText(anydbDir, rel, opt.staged)
    })
    for (const v of incRatchet.violations) {
      if (v.kind === 'workspace_metric_increase') violations.push(v)
    }
  }

  const lintScript = join(import.meta.dirname, 'generateLintConfig.js')
  if (
    hasLintConfigChange &&
    !opt.staged &&
    existsSync(join(anydbDir, 'conf/lints.json')) &&
    existsSync(lintScript)
  ) {
    const { checkLintConfig } = await import(lintScript)
    const lintRes = await checkLintConfig(anydbDir)
    for (const v of lintRes.violations) {
      violations.push({
        kind: v.kind,
        file: v.file || v.path || 'conf/lints.json',
        detail: v.detail
      })
    }
  }

  if (changedTestRels.length > 0) {
    violations.push(
      ...checkAddedTestsViaAudit(anydbDir, changedTestRels, addedLinesByFile, {
        fileCache
      })
    )
  }

  const seenKey = new Set()
  const deduped = []
  for (const v of violations) {
    const key = `${v.kind}|${v.file ?? ''}|${v.line ?? ''}|${v.workspace ?? ''}|${v.metric ?? ''}`
    if (seenKey.has(key)) continue
    seenKey.add(key)
    deduped.push(v)
  }

  return {
    ok: deduped.length === 0,
    mode,
    elapsedMs: Math.round(performance.now() - t0),
    crateCount,
    changedCount: changedRels.length,
    violations: deduped,
    warnings
  }
}

const parseCliArgs = (argv) => {
  const opt = {
    root: '',
    anydb: '',
    ratchet: '',
    staged: false,
    diff: '',
    files: [],
    all: false,
    json: false,
    strictFacade: false,
    help: false
  }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === '-h' || a === '--help') opt.help = true
    else if (a === '--staged') opt.staged = true
    else if (a === '--all') opt.all = true
    else if (a === '--json') opt.json = true
    else if (a === '--strict-facade') opt.strictFacade = true
    else if (a === '--diff' && i + 1 < argv.length) opt.diff = argv[++i]
    else if (a.startsWith('--diff=')) opt.diff = a.slice(7)
    else if (a === '--files' && i + 1 < argv.length) {
      opt.files.push(
        ...argv[++i]
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean)
      )
    } else if (a.startsWith('--files=')) {
      opt.files.push(
        ...a
          .slice(8)
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean)
      )
    } else if (a === '--root' && i + 1 < argv.length) opt.root = argv[++i]
    else if (a.startsWith('--root=')) opt.root = a.slice(7)
    else if (a === '--anydb' && i + 1 < argv.length) opt.anydb = argv[++i]
    else if (a.startsWith('--anydb=')) opt.anydb = a.slice(8)
    else if (a === '--ratchet' && i + 1 < argv.length) opt.ratchet = argv[++i]
    else if (a.startsWith('--ratchet=')) opt.ratchet = a.slice(10)
    else throw new Error(`未知选项: ${a}`)
  }
  return opt
}

const formatFastGateSummary = (res) => {
  const lines = [
    `fastGate(${res.mode}) ${res.ok ? '通过' : '阻断'}: 耗时 ${res.elapsedMs}ms | 变更文件 ${res.changedCount} | 违例 ${res.violations.length} | 提醒 ${res.warnings.length}`
  ]
  for (const v of res.violations) lines.push(`- [BLOCK:${v.kind}] ${v.detail}`)
  for (const w of res.warnings) lines.push(`- [WARN:${w.kind}] ${w.detail}`)
  return lines.join('\n')
}

export {
  checkAddedTestsViaAudit,
  checkCargoTopology,
  collectGitChanges,
  formatFastGateSummary,
  parseNameStatusZ,
  parseUnifiedAddedLines,
  runFastGate,
  scanDiffRsLines
}

if (import.meta.main) {
  try {
    const opt = parseCliArgs(process.argv.slice(2))
    if (opt.help) {
      console.log(
        '用法: bun ./tool/fastGate.js [--staged | --diff <ref> | --files <a,b> | --all] [--anydb <dir>] [--ratchet <json>] [--json]'
      )
      process.exit(0)
    }
    const res = await runFastGate(opt)
    if (opt.json) console.log(JSON.stringify(res, null, 2))
    else console.log(formatFastGateSummary(res))
    process.exit(res.ok ? 0 : 1)
  } catch (err) {
    console.error(`错误: ${err?.message ?? String(err)}`)
    process.exit(2)
  }
}
