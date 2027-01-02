import { expect, test } from 'bun:test'
import {
  copyFileSync,
  cpSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const setupPreCommitRepo = (cwd) => {
  const root = join(import.meta.dirname, '..')
  copyFileSync(join(root, 'bunfig.toml'), join(cwd, 'bunfig.toml'))
  cpSync(join(root, 'tool/fastGate.js'), join(cwd, 'tool/fastGate.js'))
  cpSync(join(root, 'tool/topoCheck.js'), join(cwd, 'tool/topoCheck.js'))
  cpSync(join(root, 'tool/lib'), join(cwd, 'tool/lib'), { recursive: true })
  mkdirSync(join(cwd, 'conf'), { recursive: true })
  copyFileSync(join(root, 'conf/layers.json'), join(cwd, 'conf/layers.json'))
  copyFileSync(join(root, '.husky/pre-commit'), join(cwd, 'hook'))
  writeFileSync(
    join(cwd, '.git/hooks/pre-commit'),
    '#!/bin/sh\nexec sh -e hook\n',
    {
      mode: 0o755
    }
  )
}

const makeGitHelpers = (cwd) => {
  const gitRaw = (...args) =>
    Bun.spawnSync(['git', ...args], {
      cwd,
      env: {
        HOME: cwd,
        PATH: cwd + ':' + process.env.PATH,
        GIT_CONFIG_NOSYSTEM: '1'
      }
    })
  const git = (...args) => {
    const result = gitRaw(...args)
    if (result.exitCode) throw new Error(result.stderr.toString())
    return result.stdout.toString()
  }
  return { git, gitRaw }
}

test('pre-commit preserves partial staging and unrelated tracked edits', () => {
  const cwd = mkdtempSync(join(tmpdir(), 'anydb staged ')),
    file = (name) => join(cwd, name),
    { git } = makeGitHelpers(cwd)
  try {
    git('init', '-q')
    git('config', 'user.name', 'Test')
    git('config', 'user.email', 'test@example.invalid')
    writeFileSync(file('codegraph'), '#!/bin/sh\nexit 0\n', { mode: 0o755 })
    writeFileSync(file('a.js'), 'const a = 0;\n')
    writeFileSync(file('b.txt'), 'base')
    writeFileSync(file('part.txt'), 'base')
    git('add', 'a.js', 'b.txt', 'part.txt')
    git('commit', '-qm', 'base')
    setupPreCommitRepo(cwd)
    writeFileSync(file('a.js'), 'const a=1;\n')
    writeFileSync(file('part.txt'), 'selected')
    git('add', 'a.js', 'part.txt')
    writeFileSync(file('part.txt'), 'later')
    writeFileSync(file('b.txt'), 'unrelated')
    git('commit', '-qm', 'selected')
    expect(git('diff', '--name-only', 'HEAD^', 'HEAD')).toBe('a.js\npart.txt\n')
    expect(git('show', 'HEAD:a.js')).toBe('const a = 1\n')
    expect(git('show', 'HEAD:part.txt')).toBe('selected')
    expect(readFileSync(file('part.txt'), 'utf8')).toBe('later')
    expect(readFileSync(file('b.txt'), 'utf8')).toBe('unrelated')
    git('add', 'b.txt')
    writeFileSync(file('a.js'), 'const a = 3;\n')
    git('commit', '-qm', 'one path', '--only', '--', 'a.js')
    expect(git('show', 'HEAD:a.js')).toBe('const a = 3\n')
    expect(git('show', 'HEAD:b.txt')).toBe('base')
    expect(git('show', ':b.txt')).toBe('unrelated')
  } finally {
    rmSync(cwd, { recursive: true, force: true })
  }
})

test('pre-commit blocks staged Rust redlines via fastGate without || true', () => {
  const cwd = mkdtempSync(join(tmpdir(), 'anydb hook gate ')),
    file = (name) => join(cwd, name),
    { git, gitRaw } = makeGitHelpers(cwd)
  try {
    git('init', '-q')
    git('config', 'user.name', 'Test')
    git('config', 'user.email', 'test@example.invalid')
    writeFileSync(file('README.md'), 'init\n')
    git('add', 'README.md')
    git('commit', '-qm', 'base')
    setupPreCommitRepo(cwd)

    mkdirSync(file('src'), { recursive: true })
    writeFileSync(file('src/bad.rs'), '#[cfg(test)]\nmod bad_inline {}\n')
    git('add', 'src/bad.rs')
    const blocked = gitRaw('commit', '-qm', 'should block')
    expect(blocked.exitCode).not.toBe(0)
    expect(blocked.stdout.toString() + blocked.stderr.toString()).toContain(
      'cfg_test_in_src'
    )
  } finally {
    rmSync(cwd, { recursive: true, force: true })
  }
})
