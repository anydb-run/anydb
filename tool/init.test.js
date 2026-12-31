import { expect, test } from 'bun:test'
import {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readlinkSync,
  readdirSync,
  rmSync,
  symlinkSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const bashBin = Bun.which('bash') ?? 'bash'

const fixture = (fn) => {
  const root = mkdtempSync(join(tmpdir(), 'anydb init ')),
    shared = join(root, '.local/share/cargo_sh'),
    file = (name) => join(root, name),
    run = (fail = '') =>
      Bun.spawnSync([bashBin, 'init.sh'], {
        cwd: root,
        env: {
          HOME: root,
          PATH: `${root}:${process.env.PATH ?? '/bin:/usr/bin'}`,
          FAIL: fail
        }
      }).exitCode
  try {
    copyFileSync(join(import.meta.dirname, '../init.sh'), file('init.sh'))
    for (const [cmd, script] of Object.entries({
      git: `if [ "$1" = clone ]; then
  echo clone >> "$HOME/log"; mkdir "$4/.git"; [ "$FAIL" != git ]
else
  case "$3" in
    rev-parse) cd "$2"; pwd -P ;;
    remote) if [ "$FAIL" = unrelated ]; then echo unrelated; else echo git@atomgit.com:i18n-site/cargo_sh.git; fi ;;
    pull) echo -C >> "$HOME/log"; [ "$4" = --ff-only ] && [ "$5" = origin ];;
    *) exit 1;;
  esac
fi`,
      bun: '[ "$FAIL" != bun ]',
      mise: 'exit 0'
    })) {
      writeFileSync(file(cmd), '#!/bin/sh\nset -eu\n' + script + '\n')
      chmodSync(file(cmd), 0o755)
    }
    fn({ file, shared, run })
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
}

test('one clone followed by fast-forward updates', () =>
  fixture(({ file, shared, run }) => {
    expect(run()).toBe(0)
    expect(readlinkSync(file('sh'))).toBe(shared)
    expect(existsSync(file('sh/.git'))).toBe(true)
    expect(run()).toBe(0)
    expect(readFileSync(file('log'), 'utf8')).toBe('clone\n-C\n')
  }))
test('failed clone or install can be retried with a dangling expected link', () =>
  fixture(({ file, shared, run }) => {
    symlinkSync(shared, file('sh'))
    for (const step of ['git', 'bun']) {
      expect(run(step)).not.toBe(0)
      expect(readdirSync(file('.local/share'))).toEqual([])
    }
    expect(run()).toBe(0)
    expect(existsSync(file('sh/.git'))).toBe(true)
  }))
test('existing unrelated paths are left intact', () =>
  fixture(({ file, run }) => {
    mkdirSync(file('sh'))
    expect(run()).not.toBe(0)
    expect(readdirSync(file('sh'))).toEqual([])
    expect(existsSync(file('log'))).toBe(false)
  }))

test('a different checkout never receives a pull', () =>
  fixture(({ file, run }) => {
    mkdirSync(file('other/.git'), { recursive: true })
    symlinkSync(file('other'), file('sh'))
    expect(run('unrelated')).not.toBe(0)
    expect(existsSync(file('log'))).toBe(false)
  }))
