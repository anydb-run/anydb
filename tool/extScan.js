#!/usr/bin/env bun
import { resolve } from 'node:path'
import extScan, { dependencyText, reexportScan, verify } from './lib/extScan.js'

const usage = [
  '用法  ./tool/extScan.js [--json | --verify | --reexports | --help] [--external-root <目录>] [--no-cargo]',
  '扫描主仓工作区中 alg、hio 与可选 --external-root 目录的声明与使用者。路径依赖还需匹配源码目录。',
  '--external-root <目录>  额外纳入扫描的外部共享库根目录（可选）。',
  '--verify                与各工作区及独立适配器的成员声明对照，输出差异并在不一致时返回 1。',
  '--no-cargo              在 --verify 模式下跳过 cargo metadata，纯基于 TOML 与工作区成员声明校验。',
  '--reexports             检查 src 下公开转导依赖的直接 pub use 和 pub type，命中时列出文件、行号和包别名并返回 1。',
  '--json                  输出数组，每条依次为包名、源码目录、清单、依赖段、别名、版本要求、来源、是否可选、声明清单。'
].join('\n')

const arg_li = Bun.argv.slice(2)
let mode = '',
  externalRoot = '',
  noCargo = false,
  help = false

for (let i = 0; i < arg_li.length; i++) {
  const arg = arg_li[i]
  if (arg === '--help' || arg === '-h') {
    help = true
  } else if (arg === '--json' || arg === '--verify' || arg === '--reexports') {
    if (mode) {
      console.error(usage)
      process.exit(2)
    }
    mode = arg
  } else if (arg === '--no-cargo') {
    noCargo = true
  } else if (arg === '--external-root' && i + 1 < arg_li.length) {
    externalRoot = arg_li[++i]
  } else if (arg.startsWith('--external-root=')) {
    externalRoot = arg.slice('--external-root='.length)
  } else {
    console.error(usage)
    process.exit(2)
  }
}

if (help) {
  console.log(usage)
  process.exit(0)
}

const root = resolve(import.meta.dirname, '..')
if (mode === '--verify') {
  const changes = await verify(root, { externalRoot, noCargo })
  for (const [fields, n] of changes) console.log(n + '  ' + fields)
  process.exit(changes.length ? 1 : 0)
}
if (mode === '--reexports') {
  const hit_li = await reexportScan(root)
  for (const [path, line, name] of hit_li)
    console.log(path + ':' + line + '  ' + name)
  process.exit(hit_li.length ? 1 : 0)
}

const row_li = await extScan(root, { externalRoot })
if (mode === '--json') {
  console.log(JSON.stringify(row_li, null, 2))
} else {
  let last
  for (const row of row_li) {
    const [name, provider] = row
    if (last !== name) {
      last = name
      console.log(name + '  ' + provider)
    }
    console.log(dependencyText(row))
  }
}
