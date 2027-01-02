// CLI argument parser, runner, and summary formatter for tool/lib/ratchet.js.
import { existsSync } from 'node:fs'

const parseRatchetCliArgs = (argv, defaultRoot) => {
  const opt = {
    root: defaultRoot,
    anydb: '',
    ratchet: '',
    init: false,
    update: false,
    json: false,
    help: false,
    skipMetrics: []
  }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === '-h' || a === '--help') opt.help = true
    else if (a === '--init') opt.init = true
    else if (a === '--update-ratchet') opt.update = true
    else if (a === '--json') opt.json = true
    else if (a === '--root' && i + 1 < argv.length) opt.root = argv[++i]
    else if (a.startsWith('--root=')) opt.root = a.slice(7)
    else if (a === '--anydb' && i + 1 < argv.length) opt.anydb = argv[++i]
    else if (a.startsWith('--anydb=')) opt.anydb = a.slice(8)
    else if (a === '--ratchet' && i + 1 < argv.length) opt.ratchet = argv[++i]
    else if (a.startsWith('--ratchet=')) opt.ratchet = a.slice(10)
    else if (a === '--skip-metrics' && i + 1 < argv.length) {
      opt.skipMetrics.push(
        ...argv[++i]
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean)
      )
    } else if (a.startsWith('--skip-metrics=')) {
      opt.skipMetrics.push(
        ...a
          .slice(15)
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean)
      )
    } else {
      throw new Error('未知选项: ' + a)
    }
  }
  return opt
}

const formatRatchetStatusLine = (prefix, totals, extra = '') =>
  `${prefix}${extra}: 吞错 ${totals.swallow_total} | doc(hidden) ${totals.doc_hidden} | expect ${totals.expect_attr} | 测试基线 no_assert=${totals.no_assert}/change=${totals.change_detectors}/seam=${totals.ungated_prod_test_seam}/dup=${totals.dup_test_clusters} | 贴顶文件 ${totals.near_limit_files}`

const executeRatchetCli = (deps, argv, hookOpt = {}) => {
  const {
    defaultRoot,
    defaultNearLimitMin,
    defaultMaxLines,
    resolveAnydbAndRatchetPaths,
    loadRatchetJson,
    scanRatchetState,
    buildRatchetBaseline,
    writeRatchetJson,
    evaluateRatchet
  } = deps
  const opt = parseRatchetCliArgs(argv, defaultRoot)
  if (opt.help) {
    console.log(
      '用法: bun ./tool/lib/ratchet.js [--root <dir>] [--anydb <dir>] [--ratchet <json>] [--init | --update-ratchet] [--skip-metrics <a,b>] [--json]'
    )
    return { exitCode: 0 }
  }
  const { anydbDir, ratchetPath } = resolveAnydbAndRatchetPaths(opt)
  if (!existsSync(anydbDir)) {
    throw new Error('找不到 anydb 目录: ' + anydbDir)
  }
  const prev = loadRatchetJson(ratchetPath)
  const state = scanRatchetState(anydbDir, {
    nearLimitMin: prev?.thresholds?.near_limit_min ?? defaultNearLimitMin,
    maxLines: prev?.thresholds?.max_lines ?? defaultMaxLines,
    collectTestQualityByMod: hookOpt.collectTestQualityByMod
  })

  if (opt.init) {
    const baseline = buildRatchetBaseline(state, prev)
    writeRatchetJson(ratchetPath, baseline)
    if (opt.json) {
      console.log(
        JSON.stringify(
          { mode: 'init', ok: true, ratchetPath, totals: baseline.totals },
          null,
          2
        )
      )
    } else {
      console.log(
        formatRatchetStatusLine(
          `棘轮台账已生成: ${ratchetPath} (工作区 ${Object.keys(baseline.workspaces).length}`,
          baseline.totals,
          ')'
        )
      )
    }
    return { exitCode: 0, baseline }
  }

  if (!prev) {
    throw new Error(`缺少棘轮台账 ${ratchetPath}（可先运行 --init 生成）`)
  }

  const res = evaluateRatchet(prev, state, { skipMetrics: opt.skipMetrics })
  let updated = false
  if (opt.update && res.ok && res.changed && res.tightenedBaseline) {
    writeRatchetJson(ratchetPath, res.tightenedBaseline)
    updated = true
  }

  if (opt.json) {
    console.log(
      JSON.stringify(
        {
          mode: opt.update ? 'update' : 'check',
          ok: res.ok,
          updated,
          ratchetPath,
          totals: state.totals,
          violations: res.violations,
          decreases: res.decreases
        },
        null,
        2
      )
    )
  } else {
    console.log(
      formatRatchetStatusLine(
        `棘轮检查${res.ok ? '通过' : '失败'}: 违例 ${res.violations.length} | 可收紧项 ${res.decreases.length}`,
        state.totals
      )
    )
    for (const v of res.violations) console.log(`- [${v.kind}] ${v.detail}`)
    if (updated) {
      console.log(`已自动收紧棘轮水位 -> ${ratchetPath}`)
    } else if (res.ok && res.changed && !opt.update) {
      console.log(
        `提示: 检测到 ${res.decreases.length} 项指标下降，可运行 --update-ratchet 收紧基线水位`
      )
    }
  }

  return { exitCode: res.ok ? 0 : 1, res, state, updated }
}

export { executeRatchetCli, formatRatchetStatusLine, parseRatchetCliArgs }
