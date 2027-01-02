#!/usr/bin/env bun
// Zero-cargo, zero-external-dep sub-2s static gate for pre-commit and CI governance.
import { existsSync, readFileSync } from 'node:fs'
import { basename, join, relative, resolve } from 'node:path'
import {
  checkAddedTestsViaAudit,
  checkCargoTopology,
  collectGitChanges,
  filterNewForbiddenCrateDeps,
  gitExec,
  isPrimitivesRegistryOrScopeCargoChange,
  listGitTreeClippyFiles,
  loadAnydbPrimitivesCheck,
  loadPrimitivesRegistrySafe,
  parseNameStatusZ,
  parseUnifiedAddedLines,
  readRepoFileText,
  runPrimitivesRegistryCheck,
  scanDiffRsLines
} from './lib/fastGateScan.js'
import {
  loadLintSpecForGate,
  scanAllTestExemptSrcLeaks,
  scanTestExemptLeaksInLines
} from './lib/lintConfigValidate.js'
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

const runFullBaselineGate = async (anydbDir, rootDir, ratchetPath, opt = {}) => {
  const violations = []
  const warnings = []
  const t0 = performance.now()
  const topoRes = await checkCargoTopology(anydbDir, {
    runFullTopoOrphans: true,
    strictFacade: Boolean(opt.strictFacade),
    isOrphanIgnored: opt.isOrphanIgnored,
    warnings
  })
  violations.push(...topoRes.violations)

  const ratchet = loadRatchetJson(ratchetPath)
  let ratchetTotals = null
  if (ratchet) {
    const state = scanRatchetState(anydbDir, {
      ...ratchet.thresholds,
      collectTestQualityByMod: opt.collectTestQualityByMod
    })
    const evalRes = evaluateRatchet(ratchet, state)
    violations.push(...evalRes.violations)
    ratchetTotals = state.totals
    if (evalRes.changed) {
      warnings.push({
        kind: 'ratchet_tightenable',
        file: ratchetPath,
        detail: `检测到 ${evalRes.decreases.length} 项指标下降，可运行 ratchet.js --update-ratchet 收紧水位`
      })
    }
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
        violations.push({
          kind: 'cfg_test_in_src',
          file: rel,
          line: i + 1,
          detail: `${rel}:${i + 1}: 禁止 src/ ${isPathForward ? '#[path] 挂载测试入口' : '内联 #[cfg(test)]'}`
        })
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

  const clippyFiles = walkFiles(anydbDir, (_, n) => n === 'clippy.toml', [], {
    skipDirs: new Set(['target', '.git', 'node_modules', 'i18n', 'sh'])
  })
  let truncatedClippyCount = 0
  for (const fp of clippyFiles) {
    const rel = relative(anydbDir, fp).replaceAll('\\', '/')
    const bucket = classifyClippyConfig(rel, readFileSync(fp, 'utf8'))
    if (bucket === 'parse_error') {
      violations.push({
        kind: 'clippy_parse_error',
        file: rel,
        detail: `${rel}: clippy.toml TOML 解析失败`
      })
    } else if (bucket === 'truncated_hash_only') {
      truncatedClippyCount++
      if (opt.strictClippy) {
        violations.push({
          kind: 'clippy_truncated',
          file: rel,
          detail: `${rel}: clippy.toml 为残缺副本 (${bucket})`
        })
      }
    }
  }
  if (truncatedClippyCount > 0 && !opt.strictClippy) {
    warnings.push({
      kind: 'clippy_drift_advisory',
      file: 'clippy.toml',
      detail: `存在 ${truncatedClippyCount} 份残缺 clippy.toml`
    })
  }

  try {
    const lintData = await loadLintSpecForGate(anydbDir)
    if (lintData) {
      violations.push(
        ...scanAllTestExemptSrcLeaks(
          anydbDir,
          lintData.spec,
          lintData.workspaces
        )
      )
    }
  } catch (err) {
    violations.push({
      kind: 'lint_config_error',
      file: 'conf/lints.json',
      detail: err?.message ?? String(err)
    })
  }

  if (typeof opt.afterGate === 'function') {
    await opt.afterGate({
      root: rootDir,
      anydbDir,
      ratchetPath,
      mode: 'all',
      changedRels: [],
      violations,
      warnings,
      opt
    })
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
  const { root, anydbDir, ratchetPath } = resolveAnydbAndRatchetPaths({
    ...opt,
    anydb: opt.anydb || (!opt.root ? DEFAULT_ANYDB : '')
  })
  if (!existsSync(anydbDir)) throw new Error(`找不到 anydb 目录: ${anydbDir}`)

  if (
    opt.all ||
    (!opt.staged && !opt.diff && (!opt.files || opt.files.length === 0))
  ) {
    return runFullBaselineGate(anydbDir, root, ratchetPath, opt)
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
  const deletedSet = new Set(
    changed
      .filter((e) => e.status === 'D')
      .map((e) => e.path.replaceAll('\\', '/'))
  )
  const fileCache = new Map()
  let hasCargoOrModuleChange = false
  let hasLintConfigChange = false
  let sharedLibTouched = false
  let shouldCheckPrimitives = false
  const readCurrentFile = (relPath) => readRepoFileText(anydbDir, relPath, mode)

  const primMod = await loadAnydbPrimitivesCheck(anydbDir)
  let primitivesData = null
  if (primMod) {
    const regRes = loadPrimitivesRegistrySafe(anydbDir, primMod, {
      staged: Boolean(opt.staged),
      mode,
      deletedSet,
      readFileText: readCurrentFile
    })
    if (!regRes.ok && regRes.violation) {
      violations.push(regRes.violation)
    } else {
      primitivesData = regRes.data
    }
  }

  let cachedMergeBase = null
  let lintData = null
  if (!deletedSet.has('conf/lints.json')) {
    try {
      lintData = await loadLintSpecForGate(
        anydbDir,
        mode === 'staged' || mode === 'diff' ? readCurrentFile : null
      )
    } catch (err) {
      violations.push({
        kind: 'lint_config_error',
        file: 'conf/lints.json',
        detail: err?.message ?? String(err)
      })
    }
  }
  const readBaseFileText = (relPath) => {
    if (mode === 'files') return null
    if (opt.staged) {
      const res = gitExec(anydbDir, ['show', `HEAD:${relPath}`])
      return res.code === 0 ? res.stdout : null
    }
    if (cachedMergeBase === null) {
      const mb = gitExec(anydbDir, ['merge-base', opt.diff, 'HEAD'])
      cachedMergeBase =
        mb.code === 0 && mb.stdout.trim() ? mb.stdout.trim() : opt.diff
    }
    const res = gitExec(anydbDir, ['show', `${cachedMergeBase}:${relPath}`])
    return res.code === 0 ? res.stdout : null
  }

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
      isPrimitivesRegistryOrScopeCargoChange(entry, {
        readFileText: readCurrentFile,
        readBaseFileText
      })
    ) {
      shouldCheckPrimitives = true
    }
    if (
      (entry.status === 'A' || entry.status === 'D') &&
      (rel.endsWith('.rs') || basename(rel) === 'Cargo.toml')
    ) {
      orphanTouchedRels.push(rel)
    }
    if (entry.status === 'D') continue

    if (basename(rel) === 'clippy.toml') {
      const txt = readCurrentFile(rel)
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
      basename(rel) === 'Cargo.toml' &&
      !(isWorkerdUpstream(rel) && !isWorkerdAdapterRel(rel))
    ) {
      if (
        entry.status === 'A' &&
        !isWorkerdUpstream(rel) &&
        primMod &&
        primitivesData
      ) {
        const adm = primMod.checkMicroCrateAdmission(
          anydbDir,
          rel,
          primitivesData
        )
        if (!adm.ok) {
          violations.push({
            kind: 'micro_crate_admission',
            file: rel,
            detail: adm.detail
          })
        }
        for (const w of adm.warnings ?? []) {
          warnings.push({
            kind: w.kind || 'micro_crate_admission',
            file: w.file || rel,
            detail: w.detail
          })
        }
      }

      if (primMod && primitivesData) {
        const cargoText = readCurrentFile(rel)
        if (cargoText !== null) {
          const depHits = primMod.scanForbiddenCrateDeps(
            rel,
            cargoText,
            primitivesData
          )
          const newDepHits = filterNewForbiddenCrateDeps(
            depHits,
            rel,
            cargoText,
            {
              entryStatus: entry.status,
              mode,
              addedLinesSet: addedLinesByFile.get(rel),
              primitivesData,
              scanForbiddenCrateDeps: primMod.scanForbiddenCrateDeps,
              readBaseFileText
            }
          )
          for (const hit of newDepHits) {
            violations.push({
              kind: hit.kind || 'forbidden_crate_dep',
              file: hit.file || rel,
              section: hit.section,
              crate: hit.crate,
              detail: hit.detail
            })
          }
        }
      }
      continue
    }

    if (!rel.endsWith('.rs')) continue
    if (isWorkerdUpstream(rel) && !isWorkerdAdapterRel(rel)) continue

    const rawText = readCurrentFile(rel)
    if (rawText === null) continue
    fileCache.set(rel, rawText)
    if (isTestRel(rel)) changedTestRels.push(rel)

    const addedSet = addedLinesByFile.get(rel)
    const scanRes = scanDiffRsLines(rel, rawText, addedSet, {
      ratchet,
      nearLimitMin: ratchet?.thresholds?.near_limit_min ?? 750,
      maxLines: ratchet?.thresholds?.max_lines ?? 800
    })
    violations.push(...scanRes.violations)
    warnings.push(...scanRes.warnings)

    if (primMod && primitivesData) {
      const reimplHits = primMod.scanForbiddenReimplementations(
        rel,
        rawText,
        addedSet,
        primitivesData
      )
      for (const hit of reimplHits) {
        violations.push({
          kind: hit.kind || 'forbidden_reimplementation',
          file: hit.file || rel,
          line: hit.line,
          detail: hit.detail
        })
      }
    }

    if (lintData && addedSet && addedSet.size > 0) {
      violations.push(
        ...scanTestExemptLeaksInLines(
          lintData.spec,
          lintData.workspaces,
          rel,
          rawText,
          addedSet
        )
      )
    }
  }

  if (shouldCheckPrimitives && primMod) {
    violations.push(...runPrimitivesRegistryCheck(anydbDir, primMod))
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
      isOrphanIgnored: opt.isOrphanIgnored,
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
      readFileText: readCurrentFile
    })
    for (const v of incRatchet.violations) {
      if (v.kind === 'workspace_metric_increase') violations.push(v)
    }
  }

  const lintScript = join(import.meta.dirname, 'generateLintConfig.js')
  const lintSpecPresent = readCurrentFile('conf/lints.json') !== null
  if (hasLintConfigChange && lintSpecPresent && existsSync(lintScript)) {
    try {
      const { checkLintConfig } = await import(lintScript)
      const useSnapshot = mode === 'staged' || mode === 'diff'
      let readSrcFileText = readCurrentFile
      if (useSnapshot) {
        const st = gitExec(anydbDir, ['status', '--porcelain', '-z'])
        if (st.code === 0) {
          const dirty = new Set()
          const parts = st.stdout.split('\0')
          for (let i = 0; i < parts.length; i++) {
            const p = parts[i]
            if (!p || p.length < 4) continue
            const code = p.slice(0, 2)
            dirty.add(p.slice(3).replaceAll('\\', '/'))
            if (code.includes('R') || code.includes('C')) {
              const next = parts[++i]
              if (next) dirty.add(next.replaceAll('\\', '/'))
            }
          }
          readSrcFileText = (rel) => {
            const norm = rel.replaceAll('\\', '/')
            if (deletedSet.has(norm)) return null
            if (dirty.has(norm)) return readCurrentFile(norm)
            const abs = join(anydbDir, norm)
            return existsSync(abs) ? readFileSync(abs, 'utf8') : null
          }
        }
      }
      const lintOpt = useSnapshot
        ? {
            readFileText: readCurrentFile,
            readSrcFileText,
            listClippyFiles: () => listGitTreeClippyFiles(anydbDir, mode),
            deletedSet: mode === 'staged' ? deletedSet : new Set(),
            addedClippyRels: changed
              .filter(
                (e) =>
                  e.status !== 'D' &&
                  basename(e.path.replaceAll('\\', '/')) === 'clippy.toml'
              )
              .map((e) => e.path.replaceAll('\\', '/'))
          }
        : {}
      const lintRes = await checkLintConfig(anydbDir, lintOpt)
      for (const v of lintRes.violations) {
        violations.push({
          kind: v.kind,
          file: v.file || v.path || 'conf/lints.json',
          detail: v.detail
        })
      }
    } catch (err) {
      violations.push({
        kind: 'lint_config_error',
        file: 'conf/lints.json',
        detail: err?.message ?? String(err)
      })
    }
  }

  if (changedTestRels.length > 0) {
    violations.push(
      ...checkAddedTestsViaAudit(anydbDir, changedTestRels, addedLinesByFile, {
        fileCache,
        readFileText: mode === 'files' ? null : readCurrentFile
      })
    )
  }

  if (typeof opt.afterGate === 'function') {
    await opt.afterGate({
      root,
      anydbDir,
      ratchetPath,
      mode,
      changedRels,
      violations,
      warnings,
      opt
    })
  }

  const seenKey = new Set()
  const deduped = []
  for (const v of violations) {
    const key = `${v.kind}|${v.file ?? ''}|${v.line ?? ''}|${v.workspace ?? ''}|${v.metric ?? ''}|${v.section ?? ''}|${v.crate ?? ''}`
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
    noOxlint: false,
    strictClippy: false,
    strictFacade: false,
    help: false
  }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === '-h' || a === '--help') opt.help = true
    else if (a === '--staged') opt.staged = true
    else if (a === '--all') opt.all = true
    else if (a === '--json') opt.json = true
    else if (a === '--no-oxlint') opt.noOxlint = true
    else if (a === '--strict-clippy') opt.strictClippy = true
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
  parseCliArgs,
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
        '用法: bun ./tool/fastGate.js [--staged | --diff <ref> | --files <a,b> | --all] [--anydb <dir>] [--ratchet <json>] [--strict-clippy] [--json]'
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
