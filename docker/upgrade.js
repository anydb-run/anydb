#!/usr/bin/env bun
// Keep the development image label in sync with the release build.
import { parseArgs } from 'node:util'
import { rename, writeFile } from 'node:fs/promises'

const {
  values: { check }
} = parseArgs({ options: { check: { type: 'boolean' } } })
const manifest = Bun.file(import.meta.dir + '/../app/Cargo.toml')
const { version } = Bun.TOML.parse(await manifest.text()).workspace.package
if (!version) throw new Error('app/Cargo.toml 缺少 workspace.package.version')

const path = import.meta.dir + '/.env'
const current = await Bun.file(path).text()
const key = /^ANYDB_VERSION=.*$/m
const line = 'ANYDB_VERSION=' + version
const next = key.test(current)
  ? current.replace(key, line)
  : current + (current.endsWith('\n') ? '' : '\n') + line + '\n'

if (next === current) {
  console.log(line + ' 已同步')
} else if (check) {
  console.error('请运行 ./docker/upgrade.js 同步 ' + line)
  process.exitCode = 1
} else {
  const tmp = path + '.' + crypto.randomUUID()
  await writeFile(tmp, next, { flag: 'wx' })
  await rename(tmp, path)
  console.log('已更新 docker/.env 中的 ' + line)
}
