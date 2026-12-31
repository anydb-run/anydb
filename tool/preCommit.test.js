import { expect, test } from 'bun:test'
import {
  copyFileSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

test('pre-commit preserves partial staging and unrelated tracked edits', () => {
  const cwd = mkdtempSync(join(tmpdir(), 'anydb staged ')),
    file = (name) => join(cwd, name),
    git = (...args) => {
      const result = Bun.spawnSync(['git', ...args], {
        cwd,
        env: {
          HOME: cwd,
          PATH: cwd + ':' + process.env.PATH,
          GIT_CONFIG_NOSYSTEM: '1'
        }
      })
      if (result.exitCode) throw new Error(result.stderr.toString())
      return result.stdout.toString()
    }
  try {
    git('init', '-q')
    git('config', 'user.name', 'Test')
    git('config', 'user.email', 'test@example.invalid')
    for (const name of ['cargo', 'codegraph'])
      writeFileSync(file(name), '#!/bin/sh\nexit 0\n', { mode: 0o755 })
    writeFileSync(file('a.js'), 'const a = 0;\n')
    writeFileSync(file('b.txt'), 'base')
    writeFileSync(file('part.txt'), 'base')
    git('add', 'a.js', 'b.txt', 'part.txt')
    git('commit', '-qm', 'base')
    const hook = file('.git/hooks/pre-commit')
    const root = join(import.meta.dirname, '..')
    copyFileSync(join(root, 'bunfig.toml'), file('bunfig.toml'))
    copyFileSync(join(root, '.husky/pre-commit'), file('hook'))
    writeFileSync(hook, '#!/bin/sh\nexec sh -e hook\n', { mode: 0o755 })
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
