#!/usr/bin/env bun
import { resolve } from 'node:path'
import extScan, { dependencyText, reexportScan, verify } from './lib/extScan.js'

const arg_li = Bun.argv.slice(2),
  usage = [
    '用法  ./tool/extScan.js [--json | --verify | --reexports | --help]',
    '扫描主仓工作区中 alg、hio 和 ../../../i18n/rs 的声明与使用者。路径依赖还需匹配源码目录。',
    '--verify  与各工作区及独立适配器的 Cargo 元数据离线对照成员声明，输出差异并在不一致时返回 1。',
    '--reexports  检查 src 下公开转导依赖的直接 pub use 和 pub type，命中时列出文件、行号和包别名并返回 1。',
    '--json  输出数组，每条依次为包名、源码目录、清单、依赖段、别名、版本要求、来源、是否可选、声明清单。'
  ].join('\n')

if (
  arg_li.length > 1 ||
  (arg_li.length &&
    !['--help', '--json', '--verify', '--reexports'].includes(arg_li[0]))
) {
  console.error(usage)
  process.exit(2)
}
if (arg_li[0] === '--help') {
  console.log(usage)
  process.exit(0)
}

const root = resolve(import.meta.dirname, '..')
if (arg_li[0] === '--verify') {
  const changes = await verify(root)
  for (const [fields, n] of changes) console.log(n + '  ' + fields)
  process.exit(changes.length ? 1 : 0)
}
if (arg_li[0] === '--reexports') {
  const hit_li = await reexportScan(root)
  for (const [path, line, name] of hit_li)
    console.log(path + ':' + line + '  ' + name)
  process.exit(hit_li.length ? 1 : 0)
}

const row_li = await extScan(root)
if (arg_li[0] === '--json') {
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
