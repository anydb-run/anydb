import write from '@3-/write'
import { expect, test } from 'bun:test'
import { existsSync, realpathSync } from 'node:fs'
import {
  copyFile,
  mkdir,
  mkdtemp,
  readdir,
  rename,
  rm,
  symlink
} from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { parse } from 'yaml'
import module_li from '../conf/modules.js'
import cargoPathCheck from './lib/cargoPathCheck.js'
import {
  RELEASE_FILE,
  committedPin,
  moduleRevisionList,
  releaseCheckout,
  releasePin,
  releaseTag,
  revisionList,
  withReleaseSource
} from './lib/releaseRepo.js'

const ROOT = resolve(import.meta.dirname, '..'),
  WORKERD = 'worker/workerd',
  TAG = 'pg-v1.2.3',
  git = (dir, ...arg) => {
    const run = Bun.spawnSync([
      'git',
      '-C',
      dir,
      '-c',
      'user.name=test',
      '-c',
      'user.email=test@example.org',
      '-c',
      'commit.gpgsign=false',
      '-c',
      'tag.gpgsign=false',
      '-c',
      'core.hooksPath=/dev/null',
      ...arg
    ])
    if (run.exitCode) throw new Error(run.stderr.toString())
    return run.stdout.toString().trim()
  },
  commit = (dir) => {
    git(dir, 'add', '--all')
    git(dir, 'commit', '-qm', 'fixture')
    return git(dir, 'rev-parse', 'HEAD')
  },
  fixture = async (check) => {
    const temp = await mkdtemp(join(tmpdir(), 'anydb-release-test-')),
      root = join(temp, 'src'),
      runtime = join(root, WORKERD)
    try {
      await mkdir(runtime, { recursive: true })
      git(runtime, 'init', '-q')
      write(join(runtime, 'version'), 'first')
      write(join(runtime, '.npmrc'), 'fixture')
      const pin = commit(runtime)
      git(root, 'init', '-q')
      write(
        join(root, '.gitignore'),
        '/worker/workerd\n/node_modules\nissue/\n'
      )
      write(
        join(root, 'Cargo.toml'),
        '[workspace]\nmembers = ["spi/one", "mock/two", "new/other"]\n'
      )
      for (const path of ['spi/one', 'mock/two', 'new/other'])
        write(join(root, path, 'Cargo.toml'), '[package]\nname = "test"\n')
      write(join(root, 'new/unrelated.txt'), 'not a package')
      for (const path of module_li)
        write(join(root, path, 'Cargo.toml'), '[workspace]\n')
      for (const path of [
        '.cargo/config.toml',
        'Cargo.lock',
        'rust-toolchain.toml'
      ])
        write(join(root, path), '# fixture\n')
      for (const path of ['app/srv/src/config.rs', 'app/cli/src/cli.rs'])
        write(join(root, path), 'pub const VERSION: [u64; 3] = [1, 2, 3];\n')
      write(
        join(root, RELEASE_FILE),
        JSON.stringify([[WORKERD, pin]], null, 2) + '\n'
      )
      for (const path of [
        'conf/modules.js',
        'conf/repo.js',
        'dist.js',
        'tool/lib/releaseRepo.js',
        'ci/tool/pushTag.js',
        'ci/tool/lib/env.js',
        'ci/tool/lib/exec.js',
        'ci/entrypoint.sh',
        'ci/Dockerfile',
        'ci/env/base.env',
        'ci/env/ci.env',
        '.github/js/releaseCheckout.js',
        '.github/js/releasePlan.js',
        '.github/js/lib/gh.js'
      ]) {
        await mkdir(dirname(join(root, path)), { recursive: true })
        await copyFile(join(ROOT, path), join(root, path))
      }
      const revision = commit(root)
      await check(root, runtime, revision, pin, temp)
    } finally {
      await rm(temp, { recursive: true, force: true })
    }
  }

test('all public workspaces use the same commit and only workerd is fetched', () =>
  fixture(async (root, runtime, revision, pin, temp) => {
    expect(moduleRevisionList(root)).toEqual(
      module_li.map((path) => [path, revision])
    )
    const lock = revisionList(root)
    expect(lock).toEqual([[WORKERD, pin]])
    expect(committedPin(root)).toBe(pin)
    write(join(runtime, 'version'), 'second')
    commit(runtime)
    git(
      runtime,
      'clone',
      '--quiet',
      '--bare',
      '.',
      join(temp, 'anydb-workerd.git')
    )
    await rm(runtime, { recursive: true })
    for (const bad of [
      [],
      [lock[0], lock[0]],
      [['app', pin]],
      [[WORKERD, 'main']],
      [[WORKERD, pin, 'extra']]
    ]) {
      expect(() => releaseCheckout(bad, root, undefined, temp + '/')).toThrow()
      expect(existsSync(runtime)).toBe(false)
    }
    const worker = join(root, 'worker'),
      before = await readdir(worker)
    // A missing local mirror must not leave a partial checkout or block the retry.
    expect(() =>
      releaseCheckout(lock, root, undefined, temp + '/missing/')
    ).toThrow(WORKERD + ' @ ' + pin)
    expect(await readdir(worker)).toEqual(before)
    await mkdir(runtime)
    expect(() => releaseCheckout(lock, root, undefined, temp + '/')).toThrow(
      '目标目录'
    )
    expect(await readdir(runtime)).toEqual([])
    await rm(runtime, { recursive: true })
    releaseCheckout(lock, root, undefined, temp + '/')
    expect(revisionList(root)).toEqual(lock)
    expect(await Bun.file(join(runtime, 'version')).text()).toBe('first')
    expect(() => releaseCheckout(lock, root, undefined, temp + '/')).toThrow(
      '目标目录'
    )
    expect(() => releasePin(lock, [['app', 'anydb-app']])).toThrow('workerd')
    expect(git(root, 'status', '--porcelain')).toBe('')
  }))

test('a missing release directory identifies its checkout and pinned commit', () =>
  fixture(async (root, runtime, revision, pin, temp) => {
    const missing = async (path, expected) => {
      const dir = join(root, path)
      await rename(dir, dir + '-missing')
      try {
        await expect(
          withReleaseSource(
            () => {
              throw new Error('unexpected build')
            },
            true,
            root
          )
        ).rejects.toThrow(path + ' @ ' + expected)
      } finally {
        await rename(dir + '-missing', dir)
      }
    }
    await missing('alg/dist', revision)
    await missing(WORKERD, pin)
    const worker = join(root, 'worker'),
      outside = join(temp, 'outside'),
      rejectParent = () =>
        expect(() =>
          releaseCheckout([[WORKERD, pin]], root, undefined, temp + '/missing/')
        ).toThrow('目标目录已存在或路径不匹配 ' + WORKERD + ' @ ' + pin)
    await rename(worker, worker + '-missing')
    rejectParent()
    expect(existsSync(worker)).toBe(false)
    await mkdir(outside)
    await symlink(outside, worker)
    try {
      rejectParent()
      expect(await readdir(outside)).toEqual([])
    } finally {
      await rm(worker)
      await rename(worker + '-missing', worker)
    }
    await rm(join(root, 'alg/dist/Cargo.toml'))
    const next = commit(root)
    expect(() => moduleRevisionList(root)).toThrow(
      'alg/dist/Cargo.toml @ ' + next
    )
    expect(git(runtime, 'rev-parse', 'HEAD')).toBe(pin)
  }))

test('a file cannot substitute for a checked-out module directory', () =>
  fixture(async (root, _runtime, revision) => {
    const dir = join(root, 'alg/dist')
    await rename(dir, dir + '-missing')
    write(dir, 'not a directory')
    expect(() => moduleRevisionList(root)).toThrow('alg/dist @ ' + revision)
  }))

test('release checkout rebuilds identical commits in two empty checkouts', () =>
  fixture(async (root, runtime, revision, pin, temp) => {
    git(
      runtime,
      'clone',
      '--quiet',
      '--bare',
      '.',
      join(temp, 'anydb-workerd.git')
    )
    await rm(runtime, { recursive: true })
    const second = join(temp, 'second')
    git(root, 'clone', '--quiet', '--no-hardlinks', root, second)
    const config = join(temp, 'gitconfig')
    write(
      config,
      '[url "' +
        temp +
        '/anydb-workerd.git"]\n\tinsteadOf = https://atomgit.com/anydb/anydb-workerd.git\n'
    )
    const runCheckout = (dir) => {
      const result = Bun.spawnSync(
        [process.execPath, '--no-install', '.github/js/releaseCheckout.js'],
        {
          cwd: dir,
          env: {
            PATH: process.env.PATH,
            HOME: temp,
            GIT_CONFIG_NOSYSTEM: '1',
            GIT_CONFIG_GLOBAL: config,
            GIT_ALLOW_PROTOCOL: 'file',
            RELEASE_SHA: revision
          }
        }
      )
      if (result.exitCode) throw new Error(result.stderr.toString())
    }
    runCheckout(root)
    runCheckout(second)
    const pin_li = [[WORKERD, pin]]
    expect(revisionList(root)).toEqual(pin_li)
    expect(revisionList(second)).toEqual(revisionList(root))
    expect(moduleRevisionList(second)).toEqual(moduleRevisionList(root))
    expect(git(second, 'rev-parse', 'HEAD')).toBe(revision)
    expect(await Bun.file(join(second, WORKERD, 'version')).text()).toBe(
      'first'
    )
  }))

test('every missing module reports its path and pinned commit', () =>
  fixture(async (root, _runtime, revision) => {
    for (const path of module_li) {
      const dir = join(root, path),
        moved = dir + '-missing'
      await rename(dir, moved)
      try {
        expect(() => moduleRevisionList(root)).toThrow(path + ' @ ' + revision)
      } finally {
        await rename(moved, dir)
      }
    }
  }))

test('source export omits the working tree and rejects drift or private commits', () =>
  fixture(async (root, runtime, revision, pin) => {
    write(join(root, 'app/issue/todo/local.md'), 'not for build')
    write(join(root, 'app/.env.local'), 'not for build')
    write(join(root, 'app/Cargo.toml'), 'dirty')
    write(join(root, 'Cargo.toml'), 'dirty')
    write(join(runtime, 'version'), 'dirty')
    let exported
    await withReleaseSource(
      async (source) => {
        exported = source
        for (const path of [
          '.git',
          'app/issue',
          'app/.env.local',
          'worker/workerd/.git',
          'worker/workerd/.npmrc',
          'ci',
          'conf/repo.js',
          'conf/release.json',
          'new/unrelated.txt'
        ])
          expect(existsSync(join(source, path))).toBe(false)
        expect(await readdir(join(source, 'conf'))).toEqual(['modules.js'])
        expect(await cargoPathCheck(source)).toEqual(['.', ...module_li])
        expect(await Bun.file(join(source, 'app/Cargo.toml')).text()).toBe(
          '[workspace]\n'
        )
        expect(await Bun.file(join(source, WORKERD, 'version')).text()).toBe(
          'first'
        )
      },
      true,
      root
    )
    expect(existsSync(exported)).toBe(false)
    expect(() => moduleRevisionList(root, module_li, pin)).toThrow('不匹配')
    expect(() => moduleRevisionList(root, ['../app'])).toThrow()
    await mkdir(join(root, 'app/.git'))
    expect(() => moduleRevisionList(root)).toThrow('主仓目录')
    await rm(join(root, 'app/.git'), { recursive: true })
    git(root, 'tag', '-a', TAG, '-m', 'fixture')
    expect(releaseTag(TAG, root)).toBe(revision)
    commit(runtime)
    await expect(
      withReleaseSource(
        () => {
          throw new Error('unexpected build')
        },
        true,
        root
      )
    ).rejects.toThrow('workerd 提交不匹配')
    git(root, 'restore', 'Cargo.toml')
    git(root, 'add', '-f', 'app/issue/todo/local.md')
    commit(root)
    expect(() => moduleRevisionList(root)).toThrow('私有路径')
    expect(() => releaseTag(TAG, root)).toThrow('主仓提交不匹配')
  }))

test('release entry points plan one tag with no mutation or remote access', () =>
  fixture(async (root, runtime, revision, pin, temp) => {
    await symlink(
      realpathSync(join(ROOT, 'node_modules')),
      join(root, 'node_modules')
    )
    const run = (...args) => {
      const result = Bun.spawnSync(
        [process.execPath, '--no-install', ...args],
        {
          cwd: root,
          env: {
            PATH: process.env.PATH,
            HOME: temp,
            GIT_CONFIG_NOSYSTEM: '1',
            GIT_ALLOW_PROTOCOL: 'file',
            RELEASE_REF: TAG
          }
        }
      )
      if (result.exitCode) throw new Error(result.stderr.toString())
      return result.stdout.toString()
    }
    for (const output of [
      run('dist.js', 'patch', '--dry-run'),
      run('ci/tool/pushTag.js', TAG, '--dry-run')
    ]) {
      expect(output.match(/git tag -a/g)).toHaveLength(1)
      expect(output.match(/git push/g)).toHaveLength(2)
      expect(output).not.toMatch(/anydb-(app|pg)\.git/)
    }
    expect(git(root, 'status', '--porcelain')).toBe('')
    expect(git(root, 'tag', '--list')).toBe('')
    expect(git(root, 'rev-parse', 'HEAD')).toBe(revision)
    expect(git(runtime, 'rev-parse', 'HEAD')).toBe(pin)
    git(root, 'tag', '-a', TAG, '-m', 'fixture')
    expect(run('.github/js/releasePlan.js')).toContain('revision=' + revision)
  }))

test('all release jobs after planning check out the same SHA', async () => {
  const workflow = async (name) =>
      parse(
        await Bun.file(join(ROOT, '.github/workflows', name + '.yml')).text()
      ),
    { jobs } = await workflow('release'),
    checkout = (job) =>
      job.steps.filter((step) => step.uses?.startsWith('actions/checkout@'))
  for (const job of [jobs.builder, jobs.build, jobs.release]) {
    const step_li = checkout(job)
    expect(step_li).toHaveLength(1)
    expect(step_li[0].with.ref).toBe('${{ needs.plan.outputs.revision }}')
    expect(step_li[0].with['persist-credentials']).toBe(false)
  }
  expect(checkout((await workflow('builder-update')).jobs.update)).toHaveLength(
    1
  )
})

test('invalid, missing and linked root member manifests cannot enter an archive', () =>
  fixture(async (root) => {
    for (const path of ['../outside', 'new/*', 'worker/workerd', 'missing']) {
      write(
        join(root, 'Cargo.toml'),
        '[workspace]\nmembers = ["' + path + '"]\n'
      )
      commit(root)
      expect(() => moduleRevisionList(root)).toThrow(
        path === 'missing' ? '缺少文件' : '成员路径无效'
      )
    }
    write(join(root, 'Cargo.toml'), '[workspace]\nmembers = ["linked"]\n')
    await mkdir(join(root, 'linked'))
    await symlink('../new/other/Cargo.toml', join(root, 'linked/Cargo.toml'))
    commit(root)
    expect(() => moduleRevisionList(root)).toThrow('缺少文件')
  }))
