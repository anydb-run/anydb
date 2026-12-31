import { lstatSync, realpathSync } from 'node:fs'
import { join } from 'node:path'
import cargoPathCheck from './cargoPathCheck.js'
import {
  RELEASE_FILE,
  releaseCheckout,
  releasePathBlocked,
  releasePin,
  revisionList
} from './releaseRepo.js'
import { ROOT } from './repo.js'

const stat = (file) => lstatSync(file, { throwIfNoEntry: false }),
  external = 'worker/workerd',
  indexCheck = (root, modules) => {
    const result = Bun.spawnSync(
      ['git', '-C', root, 'ls-files', '--stage', '-z'],
      {
        env: { ...process.env, GIT_OPTIONAL_LOCKS: '0', GIT_NO_LAZY_FETCH: '1' }
      }
    )
    if (result.exitCode) throw new Error('无法读取主仓索引')
    const missing = new Set(
      modules.map((name) =>
        name === '.' ? 'Cargo.toml' : name + '/Cargo.toml'
      )
    )
    for (const entry of result.stdout.toString().split('\0')) {
      if (!entry) continue
      const [mode, , stage] = entry.slice(0, entry.indexOf('\t')).split(' '),
        path = entry.slice(entry.indexOf('\t') + 1)
      if (stage !== '0' || mode === '160000' || releasePathBlocked(path))
        throw new Error('主仓索引存在冲突或独立目录  ' + path)
      if (mode.startsWith('100')) missing.delete(path)
    }
    if (missing.size) throw new Error('主仓未跟踪  ' + [...missing].join(', '))
  }

export const syncRuntime = async (
  base = ROOT,
  dry = false,
  checkout = releaseCheckout
) => {
  const root = realpathSync(base)
  if (!stat(join(root, '.git'))) throw new Error('请从 AnyDB 主仓检出后运行')
  const modules = await cargoPathCheck(root, true)
  for (const name of modules) {
    if (name === '.') continue
    let dir = root
    for (const part of name.split('/')) {
      dir = join(dir, part)
      if (!stat(dir)?.isDirectory() || stat(join(dir, '.git')))
        throw new Error('模块目录含链接或嵌套仓  ' + name)
    }
  }
  indexCheck(root, modules)
  const pins = await Bun.file(join(root, RELEASE_FILE)).json(),
    revision = releasePin(pins),
    dir = join(root, external)
  if (stat(dir)) {
    if (!stat(dir).isDirectory() || revisionList(root)[0][1] !== revision)
      throw new Error('独立 workerd 与锁定版本不符，已保留现有目录')
    await cargoPathCheck(root)
    return '独立 workerd 已就绪，保留本地文件  ' + revision
  }
  if (dry) return '仅需检出独立 workerd  ' + revision
  await checkout(pins, root)
  await cargoPathCheck(root)
  return '已检出独立 workerd  ' + revision
}
