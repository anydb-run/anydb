#!/usr/bin/env bun
// Zero-dependency monotonic quality ratchet scanner and ledger verifier for anydb/.
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { executeRatchetCli } from './ratchetCli.js'
import {
  REDLINE_PATTERN_MAP,
  SWALLOW_BREAKDOWN_PATTERNS,
  countFileLines,
  hasReasonAnnotation,
  isGatedTestSeam,
  isProdSrcRel,
  isTestRel,
  modKeyOf,
  stripRustCode,
  walkAnydbRsFiles
} from './rustScan.js'
import { auditTestFilesCrateZeroDep } from './testAuditZeroDep.js'

const DEFAULT_ANYDB_DIR = resolve(import.meta.dirname, '../..')
const DEFAULT_NEAR_LIMIT_MIN = 750
const DEFAULT_MAX_LINES = 800

const SWALLOW_METRIC_KEYS = SWALLOW_BREAKDOWN_PATTERNS.map(([k]) => k)
const LINE_METRIC_KEYS = [...SWALLOW_METRIC_KEYS, 'expect_attr']
const TEST_QUALITY_METRIC_KEYS = [
  'no_assert',
  'change_detectors',
  'ungated_prod_test_seam',
  'dup_test_clusters'
]
const RATCHET_METRIC_KEYS = [...LINE_METRIC_KEYS, ...TEST_QUALITY_METRIC_KEYS]
const MAYBE_PATTERN_RE =
  /\blet\b|\.ok\s*\(|\.unwrap_or|Err\s*\(|doc\s*\(|expect\s*\(|__test_/

const emptyWorkspaceMetrics = () =>
  Object.fromEntries(RATCHET_METRIC_KEYS.map((k) => [k, 0]))
const sortRecord = (obj) => {
  const out = {}
  for (const k of Object.keys(obj).sort()) out[k] = obj[k]
  return out
}
const isWorkerdRel = (rel) =>
  rel === 'worker/workerd' || rel.startsWith('worker/workerd/')

const resolveAnydbAndRatchetPaths = (opt = {}) => {
  const root = resolve(opt.root || DEFAULT_ANYDB_DIR)
  const anydbDir = opt.anydb
    ? resolve(opt.anydb)
    : existsSync(join(root, 'anydb'))
      ? join(root, 'anydb')
      : root
  const ratchetPath = opt.ratchet
    ? resolve(opt.ratchet)
    : existsSync(join(anydbDir, 'conf/ratchet.json'))
      ? join(anydbDir, 'conf/ratchet.json')
      : existsSync(join(root, 'conf/ratchet.json'))
        ? join(root, 'conf/ratchet.json')
        : existsSync(resolve(anydbDir, '../conf/ratchet.json'))
          ? resolve(anydbDir, '../conf/ratchet.json')
          : join(anydbDir, 'conf/ratchet.json')
  return { root, anydbDir, ratchetPath }
}

const scanRatchetFile = (fp, rawText = null) => {
  const text = rawText ?? readFileSync(fp, 'utf8')
  const lineCount = countFileLines(text)
  const counts = emptyWorkspaceMetrics()
  let docHiddenCount = 0

  if (!MAYBE_PATTERN_RE.test(text)) {
    return { lineCount, counts, docHiddenCount }
  }

  const rawLines = text.split('\n')
  const stripped = stripRustCode(text, { stripAttrs: false })
  const strippedLines = stripped.split('\n')
  const docHiddenRe = REDLINE_PATTERN_MAP.doc_hidden
  const expectAttrRe = REDLINE_PATTERN_MAP.expect_attr
  const pubTestRe = REDLINE_PATTERN_MAP.pub_test_mod

  for (let i = 0; i < strippedLines.length; i++) {
    const ln = strippedLines[i]
    if (!ln) continue
    for (const [key, rx] of SWALLOW_BREAKDOWN_PATTERNS) {
      if (key === 'let_underscore') {
        if (rx.test(ln) && !hasReasonAnnotation(rawLines, i)) {
          counts.let_underscore++
        }
      } else if (rx.test(ln)) {
        counts[key]++
      }
    }
    if (expectAttrRe.test(ln)) counts.expect_attr++
    if (docHiddenRe.test(ln)) docHiddenCount++
    if (pubTestRe.test(ln) && !isGatedTestSeam(rawLines, i)) {
      counts.ungated_prod_test_seam++
    }
  }
  return { lineCount, counts, docHiddenCount }
}

const computeTotals = (workspaces, docHiddenMap, nearLimitFiles) => {
  const totals = {
    ...emptyWorkspaceMetrics(),
    swallow_total: 0,
    doc_hidden: 0,
    near_limit_files: Object.keys(nearLimitFiles).length
  }
  for (const m of Object.values(workspaces)) {
    for (const k of RATCHET_METRIC_KEYS) totals[k] += m[k] ?? 0
  }
  totals.swallow_total =
    totals.let_underscore +
    totals.dot_ok +
    totals.unwrap_or +
    totals.unwrap_or_default +
    totals.err_wildcard
  for (const v of Object.values(docHiddenMap)) {
    totals.doc_hidden += typeof v === 'number' ? v : (v?.max ?? 0)
  }
  return totals
}

const scanRatchetState = (anydbDir, opt = {}) => {
  const nearLimitMin = Number(opt.nearLimitMin ?? DEFAULT_NEAR_LIMIT_MIN)
  const maxLines = Number(opt.maxLines ?? DEFAULT_MAX_LINES)
  const includeWorkerdAdapter = opt.includeWorkerdAdapter !== false
  const workerdAbsent =
    includeWorkerdAdapter &&
    !existsSync(join(anydbDir, 'worker/workerd/anydb/rs'))

  const srcFiles = walkAnydbRsFiles(anydbDir, {
    kind: 'src',
    includeWorkerdAdapter
  })
  const testFiles = walkAnydbRsFiles(anydbDir, {
    kind: 'tests',
    includeWorkerdAdapter
  })

  const overLimitFiles = []
  const nearLimitUnsorted = {}
  const workspacesMap = new Map()
  const docHiddenUnsorted = {}

  for (const { fp, rel } of srcFiles) {
    const mod = modKeyOf(rel)
    if (!workspacesMap.has(mod)) workspacesMap.set(mod, emptyWorkspaceMetrics())
    const ws = workspacesMap.get(mod)
    const { lineCount, counts, docHiddenCount } = scanRatchetFile(fp)

    if (lineCount > maxLines) {
      overLimitFiles.push({ file: rel, lines: lineCount, kind: 'src' })
    } else if (lineCount >= nearLimitMin) {
      nearLimitUnsorted[rel] = lineCount
    }

    for (const k of [...LINE_METRIC_KEYS, 'ungated_prod_test_seam']) {
      ws[k] += counts[k]
    }
    if (docHiddenCount > 0) docHiddenUnsorted[rel] = docHiddenCount
  }

  const testByMod = new Map()
  const hasTestHook = typeof opt.collectTestQualityByMod === 'function'
  for (const { fp, rel } of testFiles) {
    const rawText = readFileSync(fp, 'utf8')
    const lineCount = countFileLines(rawText)
    if (lineCount > maxLines) {
      overLimitFiles.push({ file: rel, lines: lineCount, kind: 'tests' })
    } else if (lineCount >= nearLimitMin) {
      nearLimitUnsorted[rel] = lineCount
    }
    if (!hasTestHook) {
      const mod = modKeyOf(rel)
      if (!testByMod.has(mod)) testByMod.set(mod, [])
      testByMod.get(mod).push({ rel, rawText })
    }
  }

  const skipped_metrics = []
  if (hasTestHook) {
    const testQualityByMod = opt.collectTestQualityByMod(
      anydbDir,
      srcFiles,
      testFiles,
      includeWorkerdAdapter
    )
    for (const [mod, metrics] of testQualityByMod.entries()) {
      if (!workspacesMap.has(mod)) workspacesMap.set(mod, emptyWorkspaceMetrics())
      const ws = workspacesMap.get(mod)
      for (const k of TEST_QUALITY_METRIC_KEYS) ws[k] = metrics[k] ?? 0
    }
  } else {
    skipped_metrics.push('dup_test_clusters')
    for (const [mod, modTests] of testByMod.entries()) {
      if (!workspacesMap.has(mod)) workspacesMap.set(mod, emptyWorkspaceMetrics())
      const ws = workspacesMap.get(mod)
      const ta = auditTestFilesCrateZeroDep(modTests)
      ws.no_assert += ta.no_assert.length
      ws.change_detectors += ta.change_detectors.length
    }
  }

  overLimitFiles.sort((a, b) => a.file.localeCompare(b.file))
  const workspaces = {}
  for (const mod of [...workspacesMap.keys()].sort()) {
    workspaces[mod] = workspacesMap.get(mod)
  }
  const near_limit_files = sortRecord(nearLimitUnsorted)
  const doc_hidden_files = sortRecord(docHiddenUnsorted)
  const totals = computeTotals(workspaces, doc_hidden_files, near_limit_files)

  return {
    thresholds: { near_limit_min: nearLimitMin, max_lines: maxLines },
    src_file_count: srcFiles.length,
    test_file_count: testFiles.length,
    over_limit_files: overLimitFiles,
    near_limit_files,
    workspaces,
    doc_hidden_files,
    totals,
    skipped_metrics,
    skipped_tighten_metrics: hasTestHook
      ? []
      : ['dup_test_clusters', 'change_detectors'],
    workerd_absent: workerdAbsent
  }
}

const buildRatchetBaseline = (state, prevBaseline = null) => {
  const prevWhitelist = prevBaseline?.doc_hidden_whitelist ?? {}
  const doc_hidden_whitelist = {}
  for (const [rel, count] of Object.entries(state.doc_hidden_files)) {
    if (count <= 0) continue
    doc_hidden_whitelist[rel] = {
      max: count,
      reason: prevWhitelist[rel]?.reason || 'baseline_stock'
    }
  }
  const workspaces = {}
  for (const [mod, m] of Object.entries(state.workspaces)) {
    workspaces[mod] = { ...m }
  }
  const near_limit_files = sortRecord(state.near_limit_files)
  const totals = computeTotals(
    workspaces,
    doc_hidden_whitelist,
    near_limit_files
  )
  return {
    version: 1,
    thresholds: { ...state.thresholds },
    totals,
    workspaces: sortRecord(workspaces),
    doc_hidden_whitelist: sortRecord(doc_hidden_whitelist),
    near_limit_files
  }
}

const evaluateRatchet = (baseline, state, opt = {}) => {
  const skipMetrics = new Set([
    ...(opt.skipMetrics ?? []),
    ...(state.skipped_metrics ?? [])
  ])
  const skipTightenMetrics = new Set([
    ...skipMetrics,
    ...(state.skipped_tighten_metrics ?? [])
  ])
  const workerdAbsent = Boolean(state.workerd_absent)
  const violations = []
  const decreases = []

  for (const item of state.over_limit_files) {
    violations.push({
      kind: 'over_800_lines',
      file: item.file,
      actual: item.lines,
      baseline: baseline.thresholds?.max_lines ?? DEFAULT_MAX_LINES,
      detail: `${item.file} (${item.lines} 行 > ${baseline.thresholds?.max_lines ?? DEFAULT_MAX_LINES})`
    })
  }

  const baseNear = baseline.near_limit_files ?? {}
  for (const [rel, lines] of Object.entries(state.near_limit_files)) {
    if (!Object.hasOwn(baseNear, rel)) {
      violations.push({
        kind: 'new_near_limit_file',
        file: rel,
        actual: lines,
        baseline: 0,
        detail: `新增 750-799 行贴顶文件 ${rel} (${lines} 行)`
      })
    } else if (lines > baseNear[rel]) {
      violations.push({
        kind: 'near_limit_growth',
        file: rel,
        actual: lines,
        baseline: baseNear[rel],
        detail: `贴顶文件净增行数 ${rel}: ${baseNear[rel]} -> ${lines}`
      })
    } else if (lines < baseNear[rel]) {
      decreases.push({
        kind: 'near_limit_shrink',
        file: rel,
        from: baseNear[rel],
        to: lines
      })
    }
  }
  for (const [rel, baseLines] of Object.entries(baseNear)) {
    if (workerdAbsent && isWorkerdRel(rel)) continue
    if (
      !Object.hasOwn(state.near_limit_files, rel) &&
      !state.over_limit_files.some((x) => x.file === rel)
    ) {
      decreases.push({
        kind: 'near_limit_cleared',
        file: rel,
        from: baseLines,
        to: 0
      })
    }
  }

  const baseDoc = baseline.doc_hidden_whitelist ?? {}
  for (const [rel, count] of Object.entries(state.doc_hidden_files)) {
    if (!Object.hasOwn(baseDoc, rel)) {
      violations.push({
        kind: 'unregistered_doc_hidden',
        file: rel,
        actual: count,
        baseline: 0,
        detail: `未登记 #[doc(hidden)] ${rel} (${count} 处)`
      })
    } else if (count > (baseDoc[rel]?.max ?? 0)) {
      violations.push({
        kind: 'doc_hidden_increase',
        file: rel,
        actual: count,
        baseline: baseDoc[rel]?.max ?? 0,
        detail: `#[doc(hidden)] 数量上升 ${rel}: ${baseDoc[rel]?.max ?? 0} -> ${count}`
      })
    } else if (count < (baseDoc[rel]?.max ?? 0)) {
      decreases.push({
        kind: 'doc_hidden_decrease',
        file: rel,
        from: baseDoc[rel]?.max ?? 0,
        to: count
      })
    }
  }
  for (const [rel, entry] of Object.entries(baseDoc)) {
    if (workerdAbsent && isWorkerdRel(rel)) continue
    if (!Object.hasOwn(state.doc_hidden_files, rel)) {
      decreases.push({
        kind: 'doc_hidden_cleared',
        file: rel,
        from: entry?.max ?? 0,
        to: 0
      })
    }
  }

  const baseWsMap = baseline.workspaces ?? {}
  for (const [ws, curMetrics] of Object.entries(state.workspaces)) {
    const baseMetrics = baseWsMap[ws] ?? emptyWorkspaceMetrics()
    for (const k of RATCHET_METRIC_KEYS) {
      if (skipMetrics.has(k)) continue
      const actual = curMetrics[k] ?? 0
      const limit = baseMetrics[k] ?? 0
      if (actual > limit) {
        violations.push({
          kind: 'workspace_metric_increase',
          workspace: ws,
          metric: k,
          actual,
          baseline: limit,
          detail: `工作区 ${ws} 指标 ${k} 上涨: ${limit} -> ${actual}`
        })
      } else if (actual < limit && !skipTightenMetrics.has(k)) {
        decreases.push({
          kind: 'workspace_metric_decrease',
          workspace: ws,
          metric: k,
          from: limit,
          to: actual
        })
      }
    }
  }
  for (const [ws, baseMetrics] of Object.entries(baseWsMap)) {
    if (workerdAbsent && isWorkerdRel(ws)) continue
    if (!Object.hasOwn(state.workspaces, ws)) {
      for (const k of RATCHET_METRIC_KEYS) {
        if (skipTightenMetrics.has(k)) continue
        if ((baseMetrics[k] ?? 0) > 0) {
          decreases.push({
            kind: 'workspace_metric_decrease',
            workspace: ws,
            metric: k,
            from: baseMetrics[k],
            to: 0
          })
        }
      }
    }
  }

  const ok = violations.length === 0
  let tightenedBaseline = null
  if (ok) {
    const nextWs = {}
    for (const [ws, baseMetrics] of Object.entries(baseWsMap)) {
      if (workerdAbsent && isWorkerdRel(ws)) {
        nextWs[ws] = { ...baseMetrics }
        continue
      }
      const curMetrics = state.workspaces[ws] ?? emptyWorkspaceMetrics()
      const merged = emptyWorkspaceMetrics()
      for (const k of RATCHET_METRIC_KEYS) {
        merged[k] = skipTightenMetrics.has(k)
          ? (baseMetrics[k] ?? 0)
          : Math.min(baseMetrics[k] ?? 0, curMetrics[k] ?? 0)
      }
      nextWs[ws] = merged
    }
    const nextDoc = {}
    for (const [rel, entry] of Object.entries(baseDoc)) {
      if (workerdAbsent && isWorkerdRel(rel)) {
        nextDoc[rel] = { ...entry }
        continue
      }
      const cur = state.doc_hidden_files[rel] ?? 0
      if (cur > 0) {
        nextDoc[rel] = {
          max: Math.min(entry?.max ?? 0, cur),
          reason: entry?.reason || 'baseline_stock'
        }
      }
    }
    const nextNear = {}
    for (const [rel, baseLines] of Object.entries(baseNear)) {
      if (workerdAbsent && isWorkerdRel(rel)) {
        nextNear[rel] = baseLines
        continue
      }
      if (Object.hasOwn(state.near_limit_files, rel)) {
        nextNear[rel] = Math.min(baseLines, state.near_limit_files[rel])
      }
    }
    const sortedWs = sortRecord(nextWs)
    const sortedDoc = sortRecord(nextDoc)
    const sortedNear = sortRecord(nextNear)
    tightenedBaseline = {
      version: baseline.version ?? 1,
      thresholds: {
        near_limit_min:
          baseline.thresholds?.near_limit_min ?? state.thresholds.near_limit_min,
        max_lines: baseline.thresholds?.max_lines ?? state.thresholds.max_lines
      },
      totals: computeTotals(sortedWs, sortedDoc, sortedNear),
      workspaces: sortedWs,
      doc_hidden_whitelist: sortedDoc,
      near_limit_files: sortedNear
    }
  }

  return {
    ok,
    violations,
    decreases,
    changed: ok && decreases.length > 0,
    tightenedBaseline
  }
}

const checkLineLimits = (
  violations,
  rel,
  lineCount,
  nearLimitMin,
  maxLines,
  baseNear,
  isTest
) => {
  if (lineCount > maxLines) {
    violations.push({
      kind: 'over_800_lines',
      file: rel,
      actual: lineCount,
      baseline: maxLines,
      detail: `${rel} (${lineCount} 行 > ${maxLines})`
    })
  } else if (lineCount >= nearLimitMin) {
    const label = isTest ? '测试文件' : '文件'
    if (!Object.hasOwn(baseNear, rel)) {
      violations.push({
        kind: 'new_near_limit_file',
        file: rel,
        actual: lineCount,
        baseline: 0,
        detail: `新增 750-799 行贴顶${label} ${rel} (${lineCount} 行)`
      })
    } else if (lineCount > baseNear[rel]) {
      violations.push({
        kind: 'near_limit_growth',
        file: rel,
        actual: lineCount,
        baseline: baseNear[rel],
        detail: `贴顶${label}净增行数 ${rel}: ${baseNear[rel]} -> ${lineCount}`
      })
    }
  }
}

// Incremental ratchet check scoped to changed files and their touched workspaces.
const checkRatchetIncremental = (anydbDir, baseline, changedRels, opt = {}) => {
  const nearLimitMin =
    baseline?.thresholds?.near_limit_min ??
    Number(opt.nearLimitMin ?? DEFAULT_NEAR_LIMIT_MIN)
  const maxLines =
    baseline?.thresholds?.max_lines ?? Number(opt.maxLines ?? DEFAULT_MAX_LINES)
  const includeWorkerdAdapter = opt.includeWorkerdAdapter !== false

  const violations = []
  const touchedWorkspaces = new Set()
  const baseNear = baseline?.near_limit_files ?? {}
  const baseDoc = baseline?.doc_hidden_whitelist ?? {}
  const baseWsMap = baseline?.workspaces ?? {}
  const readText = (rel) => {
    if (opt.fileCache?.has(rel)) return opt.fileCache.get(rel)
    if (opt.readFileText) {
      const custom = opt.readFileText(rel)
      if (custom !== undefined) return custom
    }
    const fp = join(anydbDir, rel)
    return existsSync(fp) ? readFileSync(fp, 'utf8') : null
  }

  for (const rel of changedRels) {
    if (!rel.endsWith('.rs')) continue
    const isSrc = isProdSrcRel(rel)
    const isTest = isTestRel(rel)
    if (!isSrc && !isTest) continue
    const text = readText(rel)
    if (text === null) continue

    if (isSrc) {
      touchedWorkspaces.add(modKeyOf(rel))
      const { lineCount, docHiddenCount } = scanRatchetFile(null, text)
      checkLineLimits(
        violations,
        rel,
        lineCount,
        nearLimitMin,
        maxLines,
        baseNear,
        false
      )
      if (docHiddenCount > 0) {
        const limit = Object.hasOwn(baseDoc, rel) ? (baseDoc[rel]?.max ?? 0) : 0
        if (docHiddenCount > limit) {
          violations.push({
            kind:
              limit === 0 ? 'unregistered_doc_hidden' : 'doc_hidden_increase',
            file: rel,
            actual: docHiddenCount,
            baseline: limit,
            detail:
              limit === 0
                ? `未登记 #[doc(hidden)] ${rel} (${docHiddenCount} 处)`
                : `#[doc(hidden)] 数量上升 ${rel}: ${limit} -> ${docHiddenCount}`
          })
        }
      }
    } else {
      checkLineLimits(
        violations,
        rel,
        countFileLines(text),
        nearLimitMin,
        maxLines,
        baseNear,
        true
      )
    }
  }

  if (touchedWorkspaces.size > 0) {
    const srcFiles = []
    const seenRel = new Set()
    for (const mod of touchedWorkspaces) {
      if (mod === 'worker/workerd' && !includeWorkerdAdapter) continue
      const subDir =
        mod === 'worker/workerd'
          ? join(anydbDir, 'worker/workerd/anydb/rs')
          : join(anydbDir, mod)
      if (!existsSync(subDir)) continue
      for (const item of walkAnydbRsFiles(subDir, {
        kind: 'all',
        includeWorkerdAdapter: false
      })) {
        const rel =
          mod === 'worker/workerd'
            ? `worker/workerd/anydb/rs/${item.rel}`
            : `${mod}/${item.rel}`
        if (!isProdSrcRel(rel) || modKeyOf(rel) !== mod || seenRel.has(rel)) {
          continue
        }
        seenRel.add(rel)
        srcFiles.push({ fp: item.fp, rel })
      }
    }

    const wsTotals = new Map()
    for (const mod of touchedWorkspaces) {
      wsTotals.set(mod, emptyWorkspaceMetrics())
    }
    for (const { fp, rel } of srcFiles) {
      const mod = modKeyOf(rel)
      const ws = wsTotals.get(mod)
      let text = null
      if (opt.stagedSet?.has(rel)) {
        text = readText(rel)
        if (text === null) continue
      }
      const { counts } = scanRatchetFile(fp, text)
      for (const k of [...LINE_METRIC_KEYS, 'ungated_prod_test_seam']) {
        ws[k] += counts[k]
      }
    }
    for (const [mod, curMetrics] of wsTotals.entries()) {
      const baseMetrics = baseWsMap[mod] ?? emptyWorkspaceMetrics()
      for (const k of [...LINE_METRIC_KEYS, 'ungated_prod_test_seam']) {
        const actual = curMetrics[k] ?? 0
        const limit = baseMetrics[k] ?? 0
        if (actual > limit) {
          violations.push({
            kind: 'workspace_metric_increase',
            workspace: mod,
            metric: k,
            actual,
            baseline: limit,
            detail: `工作区 ${mod} 指标 ${k} 上涨: ${limit} -> ${actual}`
          })
        }
      }
    }
  }

  return {
    ok: violations.length === 0,
    violations,
    touchedWorkspaces: [...touchedWorkspaces].sort()
  }
}

const writeRatchetJson = (ratchetPath, data) => {
  mkdirSync(dirname(ratchetPath), { recursive: true })
  writeFileSync(ratchetPath, JSON.stringify(data, null, 2) + '\n')
}

const loadRatchetJson = (ratchetPath) => {
  if (!ratchetPath || !existsSync(ratchetPath)) return null
  return JSON.parse(readFileSync(ratchetPath, 'utf8'))
}

const runRatchetCli = (argv = process.argv.slice(2), hookOpt = {}) =>
  executeRatchetCli(
    {
      defaultRoot: DEFAULT_ANYDB_DIR,
      defaultNearLimitMin: DEFAULT_NEAR_LIMIT_MIN,
      defaultMaxLines: DEFAULT_MAX_LINES,
      resolveAnydbAndRatchetPaths,
      loadRatchetJson,
      scanRatchetState,
      buildRatchetBaseline,
      writeRatchetJson,
      evaluateRatchet
    },
    argv,
    hookOpt
  )

export {
  DEFAULT_MAX_LINES,
  DEFAULT_NEAR_LIMIT_MIN,
  LINE_METRIC_KEYS,
  RATCHET_METRIC_KEYS,
  SWALLOW_METRIC_KEYS,
  TEST_QUALITY_METRIC_KEYS,
  buildRatchetBaseline,
  checkRatchetIncremental,
  emptyWorkspaceMetrics,
  evaluateRatchet,
  loadRatchetJson,
  resolveAnydbAndRatchetPaths,
  runRatchetCli,
  scanRatchetFile,
  scanRatchetState,
  writeRatchetJson
}

if (import.meta.main) {
  try {
    const out = runRatchetCli()
    process.exit(out.exitCode)
  } catch (err) {
    console.error('错误: ' + (err?.message ?? String(err)))
    process.exit(2)
  }
}
