import { afterEach, beforeEach, expect, test } from 'bun:test'
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  symlinkSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { moduleRevisionList } from './releaseRepo.js'
import { syncRuntime } from './sync.js'

let root
const sha = 'a'.repeat(40),
  git = (...args) => {
    const result = Bun.spawnSync(['git', '-C', root, ...args])
    if (result.exitCode) throw new Error(result.stderr.toString())
    return result.stdout.toString()
  },
  write = (path, data) => writeFileSync(join(root, path), data),
  never = () => {
    throw new Error('unexpected checkout')
  }

beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), 'anydb-sync-'))
  git('init', '-q')
  for (const name of ['conf', 'worker', 'alg/codec'])
    mkdirSync(join(root, name), { recursive: true })
  write('conf/modules.js', "export default ['alg/codec', 'worker']")
  write('conf/release.json', JSON.stringify([['worker/workerd', sha]]))
  for (const name of ['.', 'worker', 'alg/codec'])
    write(name + '/Cargo.toml', '[workspace]\nmembers = []\n')
  git('add', '--', 'conf', 'Cargo.toml', 'alg', 'worker')
})
afterEach(() => rmSync(root, { recursive: true, force: true }))

test('preview leaves index and working tree unchanged', async () => {
  const snapshot = git('ls-files', '-s')
  expect(await syncRuntime(root, true, never)).toContain(sha)
  expect(git('ls-files', '-s')).toBe(snapshot)
  expect(existsSync(join(root, 'worker/workerd'))).toBe(false)
})
test('only a pinned independent runtime is requested', async () => {
  const calls = []
  await syncRuntime(root, false, (pins) => calls.push(pins))
  expect(calls).toEqual([[['worker/workerd', sha]]])
  write('conf/release.json', JSON.stringify([['alg/codec', sha]]))
  await expect(syncRuntime(root, true, never)).rejects.toThrow('worker/workerd')
})
test('refuses a missing tracked module or an embedded checkout', async () => {
  git('rm', '-q', '--cached', 'alg/codec/Cargo.toml')
  await expect(syncRuntime(root, false, never)).rejects.toThrow('未跟踪')
  mkdirSync(join(root, 'alg/.git'))
  await expect(syncRuntime(root, false, never)).rejects.toThrow('嵌套仓')
})
test('refuses gitlinks and private task paths', async () => {
  git('update-index', '--add', '--cacheinfo', '160000,' + sha + ',other')
  await expect(syncRuntime(root, false, never)).rejects.toThrow('other')
  git('update-index', '--force-remove', 'other')
  mkdirSync(join(root, 'issue'))
  write('issue/test', 'private')
  git('add', '-f', 'issue/test')
  await expect(syncRuntime(root, false, never)).rejects.toThrow('issue/test')
})
test.each([
  'worker/board/plan.md',
  'alg/codec/Boards/one.md',
  'worker/.env.local',
  'worker/Workerd/version'
])('rejects %s before checkout and release', async (path) => {
  mkdirSync(join(root, path, '..'), { recursive: true })
  write(path, 'fixture')
  git('add', '-f', path)
  await expect(syncRuntime(root, true, never)).rejects.toThrow(path)
  await expect(syncRuntime(root, false, never)).rejects.toThrow(path)
  git(
    '-c',
    'user.name=test',
    '-c',
    'user.email=test@example.org',
    '-c',
    'commit.gpgsign=false',
    '-c',
    'core.hooksPath=/dev/null',
    'commit',
    '-qm',
    'fixture'
  )
  expect(() => moduleRevisionList(root, ['alg/codec', 'worker'])).toThrow(path)
})
test('does not follow or replace a dangling runtime link', async () => {
  symlinkSync('missing', join(root, 'worker/workerd'))
  await expect(syncRuntime(root, false, never)).rejects.toThrow('保留')
})
