// Diff-line, Cargo topology, and zero-dep test-quality scanners for anydb/tool/fastGate.js.
import { existsSync, readFileSync } from 'node:fs'
import { basename, dirname, join, relative, resolve, sep } from 'node:path'
import { pathToFileURL } from 'node:url'
import { isDeepStrictEqual } from 'node:util'
import cargoPathCheck from './cargoPathCheck.js'
import {
  ICODE_DEFAULT_RE,
  REDLINE_PATTERN_MAP,
  countFileLines,
  hasCfgTestAttr,
  hasReasonAnnotation,
  isBenchOrTestRel,
  isGatedTestSeam,
  isProdSrcRel,
  isTestRel,
  isWorkerdAdapterRel,
  isWorkerdUpstream,
  stripRustCode,
  walkFiles
} from './rustScan.js'
import { auditTestFilesCrateZeroDep } from './testAuditZeroDep.js'
import topoCheck from '../topoCheck.js'

const MULTILINE_STD_COLLECTIONS_RE =
  /\bstd::collections::\{[\s\S]*?\b(?:HashMap|HashSet)\b[\s\S]*?\}/g

const escapeRegExp = (str) => str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
const insideDir = (root, target) => target === root || target.startsWith(root + sep)

const extractPrimitivesCargoSlice = (doc) => ({
  package: doc?.package ?? null,
  features: doc?.features ?? null,
  dependencies: doc?.dependencies ?? null,
  'dev-dependencies': doc?.['dev-dependencies'] ?? null,
  'build-dependencies': doc?.['build-dependencies'] ?? null,
  workspace_dependencies: doc?.workspace?.dependencies ?? null,
  target: doc?.target ?? null
})

export const isPrimitivesRegistryOrScopeCargoChange = (entry, opt = {}) => {
  const rel = String(entry?.path ?? '').replaceAll('\\', '/')
  if (rel === 'conf/primitives.json') return true
  if (basename(rel) !== 'Cargo.toml') return false
  if (isWorkerdUpstream(rel) && !isWorkerdAdapterRel(rel)) return false
  if (entry?.status === 'A' || entry?.status === 'D') return true
  if (
    typeof opt.readFileText === 'function' &&
    typeof opt.readBaseFileText === 'function'
  ) {
    const curText = opt.readFileText(rel)
    const baseText = opt.readBaseFileText(rel)
    if (typeof curText !== 'string' || typeof baseText !== 'string') return true
    try {
      const curDoc = Bun.TOML.parse(curText)
      const baseDoc = Bun.TOML.parse(baseText)
      return !isDeepStrictEqual(
        extractPrimitivesCargoSlice(curDoc),
        extractPrimitivesCargoSlice(baseDoc)
      )
    } catch {
      return true
    }
  }
  return true
}

// Dynamically load anydb/tool/primitivesCheck.js so minimal fixtures without it skip cleanly.
export const loadAnydbPrimitivesCheck = async (anydbDir) => {
  const modPath = join(resolve(anydbDir), 'tool/primitivesCheck.js')
  if (!existsSync(modPath)) return null
  const mod = await import(pathToFileURL(modPath).href)
  if (typeof mod?.checkPrimitives !== 'function') return null
  return mod
}

export const loadPrimitivesRegistrySafe = (anydbDir, primMod, opt = {}) => {
  const rel = 'conf/primitives.json'
  if (opt.deletedSet?.has(rel)) return { ok: true, data: null }
  if (
    (opt.staged || opt.mode === 'diff') &&
    typeof opt.readFileText === 'function'
  ) {
    const raw = opt.readFileText(rel)
    if (raw === null) return { ok: true, data: null }
    try {
      return { ok: true, data: JSON.parse(raw) }
    } catch (err) {
      return {
        ok: false,
        violation: {
          kind: 'primitives_missing_or_invalid_json',
          file: rel,
          detail: `${rel}: JSON 解析失败: ${err?.message ?? String(err)}`
        }
      }
    }
  }
  const targetPath = join(resolve(anydbDir), rel)
  if (!existsSync(targetPath)) return { ok: true, data: null }
  try {
    return { ok: true, data: primMod.loadPrimitivesRegistry(anydbDir).data }
  } catch (err) {
    return {
      ok: false,
      violation: {
        kind: 'primitives_missing_or_invalid_json',
        file: rel,
        detail: `${rel}: ${err?.message ?? String(err)}`
      }
    }
  }
}

export const filterNewForbiddenCrateDeps = (hits, rel, cargoText, opt = {}) => {
  if (!Array.isArray(hits) || hits.length === 0) return []
  if (opt.entryStatus === 'A' || opt.mode === 'files') return hits
  if (
    typeof opt.readBaseFileText === 'function' &&
    typeof opt.scanForbiddenCrateDeps === 'function'
  ) {
    const baseText = opt.readBaseFileText(rel)
    if (typeof baseText === 'string') {
      const baseHits = opt.scanForbiddenCrateDeps(
        rel,
        baseText,
        opt.primitivesData
      )
      const baseKeys = new Set(
        baseHits.map(
          (h) => `${h.section ?? ''}|${h.alias ?? ''}|${h.crate ?? ''}`
        )
      )
      return hits.filter(
        (h) =>
          h.kind === 'cargo_parse_error' ||
          !baseKeys.has(`${h.section ?? ''}|${h.alias ?? ''}|${h.crate ?? ''}`)
      )
    }
  }
  if (opt.addedLinesSet && opt.addedLinesSet.size > 0) {
    const lines = String(cargoText ?? '').split(/\r?\n/)
    const addedText = [...opt.addedLinesSet]
      .map((ln) => lines[ln - 1] ?? '')
      .join('\n')
    return hits.filter((h) => {
      if (h.kind === 'cargo_parse_error') return true
      for (const token of [h.alias, h.crate]) {
        if (!token) continue
        const rx = new RegExp(
          `(?:^|[^A-Za-z0-9_-])${escapeRegExp(token)}(?:$|[^A-Za-z0-9_-])`
        )
        if (rx.test(addedText)) return true
      }
      return false
    })
  }
  return hits.filter((h) => h.kind === 'cargo_parse_error')
}

export const runPrimitivesRegistryCheck = (anydbDir, primMod) => {
  if (!primMod) return []
  const res = primMod.checkPrimitives(anydbDir)
  if (res.ok) return []
  return (res.violations ?? []).map((v) => ({
    kind: `primitives_${v.kind}`,
    file: v.path || 'conf/primitives.json',
    detail: v.detail
  }))
}

const gitExec = (cwd, args) => {
  const res = Bun.spawnSync(
    ['git', '-c', 'core.quotePath=false', '-C', cwd, ...args],
    {
      stdin: 'ignore',
      stdout: 'pipe',
      stderr: 'pipe'
    }
  )
  return {
    code: res.exitCode ?? 1,
    stdout: res.stdout ? res.stdout.toString() : '',
    stderr: res.stderr ? res.stderr.toString() : ''
  }
}

const parseNameStatusZ = (raw) => {
  const parts = String(raw ?? '').split('\0')
  const out = []
  for (let i = 0; i < parts.length; i++) {
    const status = parts[i]
    if (!status) continue
    const code = status[0]
    if (code === 'R' || code === 'C') {
      const oldPath = parts[++i] ?? ''
      const newPath = parts[++i] ?? ''
      if (oldPath) out.push({ status: 'D', path: oldPath })
      if (newPath) out.push({ status: 'A', path: newPath })
    } else {
      const file = parts[++i] ?? ''
      if (file) out.push({ status: code, path: file })
    }
  }
  return out
}

const parseUnifiedAddedLines = (diffText) => {
  const addedByFile = new Map()
  let curFile = ''
  let nextNewLine = 0
  for (const line of String(diffText ?? '').split(/\r?\n/)) {
    if (line.startsWith('+++ b/')) {
      curFile = line.slice(6)
      if (!addedByFile.has(curFile)) addedByFile.set(curFile, new Set())
      continue
    }
    if (line.startsWith('+++ /dev/null')) {
      curFile = ''
      continue
    }
    if (line.startsWith('@@ ')) {
      const m = /\+(\d+)(?:,\d+)?\s+@@/.exec(line)
      nextNewLine = m ? Number.parseInt(m[1], 10) : 0
      continue
    }
    if (!curFile || nextNewLine <= 0) continue
    if (line.startsWith('+') && !line.startsWith('+++')) {
      addedByFile.get(curFile).add(nextNewLine)
      nextNewLine++
    } else if (!line.startsWith('-') && !line.startsWith('\\')) {
      nextNewLine++
    }
  }
  return addedByFile
}

// Strict snapshot reader: staged reads index only, diff reads HEAD only, files reads disk.
const readRepoFileText = (repoDir, rel, modeOrStaged = 'files') => {
  const mode =
    modeOrStaged === true
      ? 'staged'
      : !modeOrStaged
        ? 'files'
        : String(modeOrStaged)
  if (mode === 'staged') {
    const res = gitExec(repoDir, ['show', `:${rel}`])
    return res.code === 0 ? res.stdout : null
  }
  if (mode === 'diff') {
    const res = gitExec(repoDir, ['show', `HEAD:${rel}`])
    return res.code === 0 ? res.stdout : null
  }
  const fp = join(repoDir, rel)
  if (!existsSync(fp)) return null
  return readFileSync(fp, 'utf8')
}

const listGitTreeClippyFiles = (repoDir, mode) => {
  const args =
    mode === 'staged'
      ? ['ls-files', '--cached', '-z']
      : ['ls-tree', '-r', '--name-only', '-z', 'HEAD']
  const res = gitExec(repoDir, args)
  if (res.code !== 0) return null
  const out = []
  for (const raw of res.stdout.split('\0')) {
    const rel = raw.replaceAll('\\', '/')
    if (!rel) continue
    if (rel !== 'clippy.toml' && !rel.endsWith('/clippy.toml')) continue
    if (rel.startsWith('sh/')) continue
    if (isWorkerdUpstream(rel) && !isWorkerdAdapterRel(rel)) continue
    out.push(rel)
  }
  return out
}

const collectGitChanges = (repoDir, { staged, diffRef, files }) => {
  if (Array.isArray(files) && files.length > 0) {
    const changed = []
    const addedLinesByFile = new Map()
    for (const rawPath of files) {
      const rel = rawPath.replaceAll('\\', '/').replace(/^\.\//, '')
      if (!rel) continue
      const fp = join(repoDir, rel)
      const exists = existsSync(fp)
      changed.push({ status: exists ? 'M' : 'D', path: rel })
      if (exists) {
        const lineCnt = countFileLines(readFileSync(fp, 'utf8'))
        const lineSet = new Set()
        for (let ln = 1; ln <= lineCnt; ln++) lineSet.add(ln)
        addedLinesByFile.set(rel, lineSet)
      }
    }
    return { mode: 'files', changed, addedLinesByFile }
  }

  const diffArgs = staged ? ['diff', '--cached'] : ['diff', `${diffRef}...HEAD`]
  const ns = gitExec(repoDir, [...diffArgs, '--name-status', '-z'])
  if (ns.code !== 0) {
    if (!staged) {
      const fb = gitExec(repoDir, [
        'diff',
        `${diffRef}..HEAD`,
        '--name-status',
        '-z'
      ])
      if (fb.code !== 0) {
        throw new Error(
          `git diff 失败 (${diffRef}): ${ns.stderr.trim() || fb.stderr.trim()}`
        )
      }
      const ud = gitExec(repoDir, [
        'diff',
        '--no-color',
        '-U0',
        `${diffRef}..HEAD`
      ])
      return {
        mode: 'diff',
        changed: parseNameStatusZ(fb.stdout),
        addedLinesByFile: parseUnifiedAddedLines(ud.stdout)
      }
    }
    throw new Error(`git diff --cached 失败: ${ns.stderr.trim()}`)
  }
  const ud = gitExec(repoDir, [...diffArgs, '--no-color', '-U0'])
  return {
    mode: staged ? 'staged' : 'diff',
    changed: parseNameStatusZ(ns.stdout),
    addedLinesByFile: parseUnifiedAddedLines(ud.stdout)
  }
}

const findMultilineStdCollectionsLines = (strippedText) => {
  const hitLines = new Set()
  if (!strippedText.includes('std::collections::{')) return hitLines
  MULTILINE_STD_COLLECTIONS_RE.lastIndex = 0
  let m
  while ((m = MULTILINE_STD_COLLECTIONS_RE.exec(strippedText)) !== null) {
    const startLine = strippedText.slice(0, m.index).split('\n').length
    const span = m[0].split('\n').length
    for (let ln = startLine; ln < startLine + span; ln++) hitLines.add(ln)
  }
  return hitLines
}

const scanDiffRsLines = (rel, rawText, addedLineSet, opts = {}) => {
  const violations = []
  const warnings = []
  const rawLines = rawText.split('\n')
  const lineCount = countFileLines(rawText)
  const maxLines = opts.maxLines ?? 800
  const nearLimitMin = opts.nearLimitMin ?? 750
  const nearBaseline = opts.ratchet?.near_limit_files ?? null

  if (lineCount > maxLines) {
    violations.push({
      kind: 'over_800_lines',
      file: rel,
      line: lineCount,
      detail: `${rel}:${lineCount}: 单文件超过 ${maxLines} 行上限 (${lineCount} 行)`
    })
  } else if (lineCount >= nearLimitMin) {
    if (nearBaseline) {
      if (!Object.hasOwn(nearBaseline, rel)) {
        violations.push({
          kind: 'new_near_limit_file',
          file: rel,
          line: lineCount,
          detail: `${rel}:${lineCount}: 新增 ${nearLimitMin}-${maxLines} 行贴顶文件`
        })
      } else if (lineCount > nearBaseline[rel]) {
        violations.push({
          kind: 'near_limit_growth',
          file: rel,
          line: lineCount,
          detail: `${rel}:${lineCount}: 贴顶文件净增行数 (${nearBaseline[rel]} -> ${lineCount})`
        })
      }
    } else {
      warnings.push({
        kind: 'near_limit_warning',
        file: rel,
        line: lineCount,
        detail: `${rel}:${lineCount}: 接近 800 行上限 (>=${nearLimitMin})`
      })
    }
  }

  if (!addedLineSet || addedLineSet.size === 0) return { violations, warnings }

  const isSrc = isProdSrcRel(rel)
  const isTest = isTestRel(rel)
  if (!isSrc && !isTest) return { violations, warnings }

  const strippedText = stripRustCode(rawText, { stripAttrs: false })
  const strippedLines = strippedText.split('\n')
  const multilineStdCols = isSrc
    ? findMultilineStdCollectionsLines(strippedText)
    : new Set()
  const docHiddenLimit = opts.ratchet?.doc_hidden_whitelist?.[rel]?.max ?? 0
  let totalDocHiddenInFile = 0
  if (isSrc) {
    for (const ln of strippedLines) {
      if (REDLINE_PATTERN_MAP.doc_hidden.test(ln)) totalDocHiddenInFile++
    }
  }

  for (const lineNum of [...addedLineSet].sort((a, b) => a - b)) {
    const idx = lineNum - 1
    const ln = strippedLines[idx]
    if (!ln) continue

    if (REDLINE_PATTERN_MAP.allow_attr.test(ln)) {
      violations.push({
        kind: 'allow_attr',
        file: rel,
        line: lineNum,
        detail: `${rel}:${lineNum}: 禁止新增 #[allow]/#![allow]`
      })
    }
    if (isSrc && REDLINE_PATTERN_MAP.expect_attr.test(ln)) {
      violations.push({
        kind: 'expect_attr',
        file: rel,
        line: lineNum,
        detail: `${rel}:${lineNum}: 禁止新增 #[expect]/#![expect]`
      })
    }
    if (!isSrc) continue

    if (hasCfgTestAttr(ln)) {
      violations.push({
        kind: 'cfg_test_in_src',
        file: rel,
        line: lineNum,
        detail: `${rel}:${lineNum}: 禁止 src/ 内联 #[cfg(test)]`
      })
    }
    if (
      REDLINE_PATTERN_MAP.pub_test_mod.test(ln) &&
      !isGatedTestSeam(rawLines, idx)
    ) {
      violations.push({
        kind: 'ungated_test_seam',
        file: rel,
        line: lineNum,
        detail: `${rel}:${lineNum}: 禁止新增无门禁 __test_* 生产测试缝隙`
      })
    }
    if (
      REDLINE_PATTERN_MAP.doc_hidden.test(ln) &&
      totalDocHiddenInFile > docHiddenLimit
    ) {
      violations.push({
        kind: 'unregistered_doc_hidden',
        file: rel,
        line: lineNum,
        detail: `${rel}:${lineNum}: 禁止新增未登记 #[doc(hidden)]`
      })
    }
    if (
      REDLINE_PATTERN_MAP.std_hashmap.test(ln) ||
      multilineStdCols.has(lineNum)
    ) {
      violations.push({
        kind: 'std_hashmap',
        file: rel,
        line: lineNum,
        detail: `${rel}:${lineNum}: 禁止使用 std::collections::{HashMap, HashSet}，请改用 ihash`
      })
    }
    if (!isBenchOrTestRel(rel) && REDLINE_PATTERN_MAP.panic_unwrap.test(ln)) {
      violations.push({
        kind: 'prod_panic_unwrap',
        file: rel,
        line: lineNum,
        detail: `${rel}:${lineNum}: 禁止生产源码新增 unwrap/expect/panic!/todo!/println!/dbg!`
      })
    }
    if (/\blet\s+_\s*=/.test(ln) && !hasReasonAnnotation(rawLines, idx)) {
      violations.push({
        kind: 'unannotated_let_underscore',
        file: rel,
        line: lineNum,
        detail: `${rel}:${lineNum}: 禁止新增未标注 // reason: 的 let _ = 吞错`
      })
    }
    if (ICODE_DEFAULT_RE.test(ln)) {
      violations.push({
        kind: 'icode_default_attr',
        file: rel,
        line: lineNum,
        detail: `${rel}:${lineNum}: 禁止新增 #[icode(default)] 静默补零`
      })
    }
  }

  return { violations, warnings }
}

const findNearestCrateMeta = (anydbDir, relPath) => {
  let cur = dirname(join(anydbDir, relPath))
  while (insideDir(anydbDir, cur)) {
    const cargo = join(cur, 'Cargo.toml')
    let rawText
    try {
      rawText = readFileSync(cargo, 'utf8')
    } catch (err) {
      if (err?.code === 'ENOENT') {
        if (cur === anydbDir) break
        cur = dirname(cur)
        continue
      }
      throw new Error(
        `读取 Cargo.toml 失败 (${cargo}): ${err?.message ?? String(err)}`,
        { cause: err }
      )
    }
    let doc
    try {
      doc = Bun.TOML.parse(rawText)
    } catch (err) {
      throw new Error(
        `解析 Cargo.toml 失败 (${cargo}): ${err?.message ?? String(err)}`,
        { cause: err }
      )
    }
    if (doc?.package?.name) {
      return {
        name: doc.package.name,
        dir: cur,
        rel_dir: relative(anydbDir, cur).replaceAll('\\', '/') || '.'
      }
    }
    if (cur === anydbDir) break
    cur = dirname(cur)
  }
  return { name: 'root', dir: anydbDir, rel_dir: '.' }
}

const checkCargoTopology = async (anydbDir, opt = {}) => {
  const violations = []
  if (!existsSync(join(anydbDir, 'Cargo.toml'))) {
    return { skipped: true, violations, crateCount: 0 }
  }
  if (
    opt.runCargoPath !== false &&
    existsSync(join(anydbDir, 'conf/modules.js'))
  ) {
    try {
      await cargoPathCheck(anydbDir, true, { checkLints: true })
    } catch (err) {
      violations.push({
        kind: 'cargo_path_check',
        file: 'Cargo.toml',
        detail: err?.message ?? String(err)
      })
    }
  }
  const topo = topoCheck(anydbDir)
  for (const e of topo.parse_errors) {
    violations.push({
      kind: 'cargo_parse_error',
      file: e.path,
      detail: `${e.path}: ${e.err}`
    })
  }
  for (const cyc of topo.cycles) {
    violations.push({
      kind: 'dep_cycle',
      file: cyc[0],
      detail: `依赖循环: ${cyc.join(' <-> ')}`
    })
  }
  for (const v of topo.violations) {
    violations.push({
      kind: `r01_${v.kind}`,
      file: `${v.from}/Cargo.toml`,
      detail: `${v.from} -> ${v.to} (${v.detail})`
    })
  }
  for (const f of topo.facade_violations) {
    const cargoRel = `${f.from}/Cargo.toml`
    const isTouched = opt.changedCargoSet?.has(cargoRel) || opt.strictFacade
    const item = {
      kind: 'facade_hio_non_app',
      file: cargoRel,
      detail: `${f.from} -> ${f.to} (${f.detail})`
    }
    if (isTouched) violations.push(item)
    else opt.warnings?.push(item)
  }
  const touchedOrphans = new Set(opt.orphanTouchedRels ?? [])
  for (const o of topo.orphan_files) {
    if (typeof opt.isOrphanIgnored === 'function' && opt.isOrphanIgnored(o.file)) {
      continue
    }
    if (opt.runFullTopoOrphans || touchedOrphans.has(o.file)) {
      violations.push({
        kind: 'orphan_rs_file',
        file: o.file,
        detail: `未挂载孤儿 .rs 文件 (${o.crate}): ${o.file}`
      })
    }
  }
  return { skipped: false, violations, crateCount: topo.crate_count }
}

const checkAddedTestsViaAudit = (
  anydbDir,
  changedTestRels,
  addedLinesByFile,
  opt = {}
) => {
  const violations = []
  const testsRootOf = (rel) => {
    const idx = rel.indexOf('/tests/')
    if (idx >= 0) return rel.slice(0, idx + '/tests'.length)
    return rel.startsWith('tests/') ? 'tests' : ''
  }
  const byTestsDir = new Map()
  for (const rel of changedTestRels) {
    if (isWorkerdUpstream(rel) && !isWorkerdAdapterRel(rel)) continue
    const dirRel = testsRootOf(rel) || '.'
    if (!byTestsDir.has(dirRel)) byTestsDir.set(dirRel, [])
    byTestsDir.get(dirRel).push(rel)
  }

  for (const [dirRel, relList] of byTestsDir.entries()) {
    const crateFiles = []
    const seen = new Set()
    const resolveText = (rel) => {
      if (opt.fileCache?.has(rel)) return opt.fileCache.get(rel)
      if (typeof opt.readFileText === 'function') return opt.readFileText(rel)
      const abs = join(anydbDir, rel)
      return existsSync(abs) ? readFileSync(abs, 'utf8') : null
    }
    for (const rel of relList) {
      const text = resolveText(rel)
      if (text === null) continue
      seen.add(rel)
      crateFiles.push({ rel, rawText: text })
    }
    if (dirRel !== '.') {
      const absTestsDir = join(anydbDir, dirRel)
      for (const fp of walkFiles(absTestsDir, (_, n) => n.endsWith('.rs'))) {
        const siblingRel = fp.slice(anydbDir.length + 1).replaceAll('\\', '/')
        if (seen.has(siblingRel)) continue
        seen.add(siblingRel)
        const text = resolveText(siblingRel)
        if (text === null) continue
        crateFiles.push({ rel: siblingRel, rawText: text })
      }
    }
    if (crateFiles.length === 0) continue

    const changedSet = new Set(relList)
    const isTouched = (rel, line, endLine = line + 40) => {
      if (!changedSet.has(rel)) return false
      const added = addedLinesByFile.get(rel)
      if (!added || added.size === 0) return false
      for (let ln = line; ln <= endLine; ln++) if (added.has(ln)) return true
      return false
    }
    const ta = auditTestFilesCrateZeroDep(crateFiles)
    for (const item of ta.no_assert) {
      if (isTouched(item.file, item.line, item.endLine)) {
        violations.push({
          kind: 'empty_no_assert_test',
          file: item.file,
          line: item.line,
          detail: `${item.file}:${item.line}: 新增无断言空跑测试 ${item.name} (${item.reason})`
        })
      }
    }
    for (const item of ta.const_tautology) {
      if (isTouched(item.file, item.line, item.line)) {
        violations.push({
          kind: 'const_tautology_test',
          file: item.file,
          line: item.line,
          detail: `${item.file}:${item.line}: 新增常量自证测试 ${item.name}`
        })
      }
    }
    for (const item of ta.change_detectors) {
      if (isTouched(item.file, item.line, item.line)) {
        violations.push({
          kind: 'change_detector_test',
          file: item.file,
          line: item.line,
          detail: `${item.file}:${item.line}: 新增变更探测器测试 ${item.name} (${item.detail})`
        })
      }
    }
  }
  return violations
}

export {
  checkAddedTestsViaAudit,
  checkCargoTopology,
  collectGitChanges,
  findNearestCrateMeta,
  gitExec,
  listGitTreeClippyFiles,
  parseNameStatusZ,
  parseUnifiedAddedLines,
  readRepoFileText,
  scanDiffRsLines
}
