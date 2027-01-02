#!/usr/bin/env bun
// Zero-external-dep unused public symbol & dependency scanner (cargo-unused + cargo-shear).
import { existsSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'

const EXIT_OK = 0
const EXIT_FAIL = 1
const EXIT_FOUND = 2
const SHEAR_FOUND = 1
const NOISE_LI = [
  'cargo_unused',
  'cargo-shear',
  'Running on',
  'Found ',
  'Generating SCIP'
]
const BIN_TARGET_RE =
  /(?:^|[\s"'`(])(?:[^\s"'`():]*[/\\])?src[/\\]bin[/\\][^\s:)]*/

const defaultSpawn = (cmd, opt = {}) => {
  try {
    const res = Bun.spawnSync(cmd, {
      cwd: opt.cwd,
      env: opt.env,
      stdin: 'ignore',
      stdout: 'pipe',
      stderr: 'pipe'
    })
    return {
      exitCode: res.exitCode ?? 1,
      stdout: res.stdout ? res.stdout.toString() : '',
      stderr: res.stderr ? res.stderr.toString() : ''
    }
  } catch (err) {
    return {
      exitCode: 1,
      stdout: '',
      stderr: err?.message ?? String(err)
    }
  }
}

const lineDrop = (text, noiseLi) =>
  String(text ?? '')
    .split('\n')
    .filter((line) => !noiseLi.some((hit) => line.includes(hit)))
    .join('\n')
    .trim()

const reportBinNoiseDrop = (text) =>
  String(text ?? '')
    .split('\n')
    .filter((line) => !BIN_TARGET_RE.test(line))
    .join('\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim()

const workspaceTopFind = (start) => {
  let cur = resolve(start)
  let top = ''
  if (!existsSync(cur)) return ''
  for (;;) {
    if (existsSync(join(cur, 'Cargo.toml'))) top = cur
    const parent = dirname(cur)
    if (parent === cur) break
    cur = parent
  }
  return top
}

const parseCliArgs = (argv) => {
  const opt = {
    target: '',
    noInstall: false,
    json: false,
    help: false
  }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === '-h' || a === '--help') opt.help = true
    else if (a === '--no-install') opt.noInstall = true
    else if (a === '--json') opt.json = true
    else if (a.startsWith('-')) throw new Error(`未知选项: ${a}`)
    else if (!opt.target) opt.target = a
    else throw new Error(`多余参数: ${a}`)
  }
  return opt
}

const ensureTool = (name, probeCmd, spawn, runOpt) => {
  const probe = spawn(probeCmd, runOpt)
  if (probe.exitCode === 0) return
  const dump = `${probe.stdout ?? ''}${probe.stderr ?? ''}`.trim()
  const hint = `缺少 ${name}，请先在离线镜像或构建环境预装 ${name}（禁止运行时执行 cargo install）`
  throw new Error(dump ? `${hint}: ${dump}` : hint)
}

const pubScan = (spawn, runOpt) => {
  const res = spawn(['cargo', 'unused'], runOpt)
  if (res.exitCode !== EXIT_OK && res.exitCode !== EXIT_FOUND) {
    const dump = `${res.stdout ?? ''}${res.stderr ?? ''}`.trim()
    return {
      code: EXIT_FAIL,
      report: '',
      error: dump || `cargo unused 执行失败 (${res.exitCode})`
    }
  }
  const raw = res.exitCode === EXIT_FOUND ? `${res.stdout ?? ''}${res.stderr ?? ''}` : res.stdout
  const report = reportBinNoiseDrop(lineDrop(raw, NOISE_LI))
  return {
    code: res.exitCode === EXIT_FOUND ? EXIT_FOUND : EXIT_OK,
    report,
    error: null
  }
}

const shearScan = (spawn, runOpt) => {
  const res = spawn(['cargo', 'shear', '--color', 'never'], runOpt)
  if (res.exitCode !== EXIT_OK && res.exitCode !== SHEAR_FOUND) {
    const dump = `${res.stdout ?? ''}${res.stderr ?? ''}`.trim()
    return {
      code: EXIT_FAIL,
      report: '',
      error: dump || `cargo shear 执行失败 (${res.exitCode})`
    }
  }
  const raw =
    res.exitCode === SHEAR_FOUND ? `${res.stdout ?? ''}${res.stderr ?? ''}` : res.stdout
  return {
    code: res.exitCode === SHEAR_FOUND ? EXIT_FOUND : EXIT_OK,
    report: String(raw ?? '').trim(),
    error: null
  }
}

const unusedScan = (target, opt = {}) => {
  const spawn = opt.spawn ?? defaultSpawn
  const env = {
    ...process.env,
    NO_COLOR: '1',
    CARGO_TERM_COLOR: 'never',
    RUST_LOG: 'off',
    ...(opt.env ?? {})
  }
  const top = workspaceTopFind(target || process.cwd())
  if (!top) {
    return {
      exitCode: EXIT_FAIL,
      ok: false,
      target: '',
      unused_pub: '',
      unused_deps: '',
      error: '目录不存在或缺少 Cargo.toml'
    }
  }
  const runOpt = { cwd: top, env }
  try {
    ensureTool('cargo-unused', ['cargo', 'unused', '--help'], spawn, runOpt)
    ensureTool('cargo-shear', ['cargo', 'shear', '--help'], spawn, runOpt)
  } catch (err) {
    return {
      exitCode: EXIT_FAIL,
      ok: false,
      target: top,
      unused_pub: '',
      unused_deps: '',
      error: err?.message ?? String(err)
    }
  }

  const pubRes = pubScan(spawn, runOpt)
  if (pubRes.code === EXIT_FAIL) {
    return {
      exitCode: EXIT_FAIL,
      ok: false,
      target: top,
      unused_pub: '',
      unused_deps: '',
      error: pubRes.error
    }
  }
  const shearRes = shearScan(spawn, runOpt)
  if (shearRes.code === EXIT_FAIL) {
    return {
      exitCode: EXIT_FAIL,
      ok: false,
      target: top,
      unused_pub: pubRes.report,
      unused_deps: '',
      error: shearRes.error
    }
  }
  const found = pubRes.code === EXIT_FOUND || shearRes.code === EXIT_FOUND
  return {
    exitCode: found ? EXIT_FOUND : EXIT_OK,
    ok: !found,
    target: top,
    unused_pub: pubRes.report,
    unused_deps: shearRes.report,
    error: null
  }
}

const runUnusedCli = (argv = process.argv.slice(2), opt = {}) => {
  const cli = parseCliArgs(argv)
  if (cli.help) {
    const usage =
      '用法: bun ./tool/unused.js [目录] [--no-install] [--json] [--help]'
    if (!opt.silent) console.log(usage)
    return { exitCode: EXIT_OK, ok: true, help: true, usage }
  }
  const res = unusedScan(cli.target || opt.cwd || process.cwd(), opt)
  if (!opt.silent) {
    if (cli.json) {
      console.log(
        JSON.stringify(
          {
            ok: res.ok,
            target: res.target,
            unused_pub: res.unused_pub,
            unused_deps: res.unused_deps,
            error: res.error
          },
          null,
          2
        )
      )
    } else if (res.error) {
      console.error(res.error)
    } else {
      console.log(
        `>>> 未引用 pub 方法${res.unused_pub ? '\n\n' + res.unused_pub : ': 无'}\n`
      )
      console.log(
        `>>> 未使用依赖${res.unused_deps ? '\n\n' + res.unused_deps : ': 无'}\n`
      )
    }
  }
  return res
}

export {
  EXIT_FAIL,
  EXIT_FOUND,
  EXIT_OK,
  parseCliArgs,
  runUnusedCli as run,
  unusedScan
}

if (import.meta.main) {
  try {
    const res = runUnusedCli()
    process.exit(res.exitCode)
  } catch (err) {
    console.error(err?.message ?? String(err))
    process.exit(EXIT_FAIL)
  }
}
