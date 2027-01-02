import { afterEach, beforeEach, expect, test } from 'bun:test'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import {
  EXIT_FAIL,
  EXIT_FOUND,
  EXIT_OK,
  parseCliArgs,
  run,
  unusedScan
} from './unused.js'

const UNUSED_BIN = resolve(import.meta.dirname, 'unused.js')

let tempDir
beforeEach(() => {
  tempDir = mkdtempSync(join(tmpdir(), 'anydb-unused-test-'))
  mkdirSync(join(tempDir, 'sub'), { recursive: true })
  writeFileSync(
    join(tempDir, 'Cargo.toml'),
    '[workspace]\nmembers = ["sub"]\n'
  )
  writeFileSync(
    join(tempDir, 'sub/Cargo.toml'),
    '[package]\nname = "sub"\nversion = "0.1.0"\n'
  )
})

afterEach(() => {
  rmSync(tempDir, { recursive: true, force: true })
})

test('parseCliArgs supports --no-install, --json, --help, and rejects unknown flags', () => {
  expect(parseCliArgs(['--no-install', '--json', 'sub'])).toEqual({
    target: 'sub',
    noInstall: true,
    json: true,
    help: false
  })
  expect(parseCliArgs(['-h']).help).toBe(true)
  expect(() => parseCliArgs(['--bad-flag'])).toThrow()
})

test('fails closed when cargo-unused or cargo-shear is absent without ever invoking cargo install', () => {
  const calls = []
  const res = unusedScan(join(tempDir, 'sub'), {
    spawn: (cmd) => {
      calls.push(cmd.join(' '))
      if (cmd[1] === 'unused') {
        return { exitCode: 101, stdout: '', stderr: 'no such subcommand: unused' }
      }
      return { exitCode: 0, stdout: '', stderr: '' }
    }
  })
  expect(res.exitCode).toBe(EXIT_FAIL)
  expect(res.ok).toBe(false)
  expect(res.target).toBe(tempDir)
  expect(res.error).toContain('cargo-unused')
  expect(calls.some((c) => c.includes('install'))).toBe(false)

  // Real CLI invocation with --no-install --json on isolated empty PATH must fail closed.
  const cli = Bun.spawnSync(
    [
      process.execPath,
      UNUSED_BIN,
      tempDir,
      '--no-install',
      '--json'
    ],
    {
      env: { ...process.env, PATH: '/nonexistent-bin-dir' },
      stdout: 'pipe',
      stderr: 'pipe'
    }
  )
  expect(cli.exitCode).toBe(EXIT_FAIL)
  const parsed = JSON.parse(cli.stdout.toString())
  expect(parsed.ok).toBe(false)
  expect(parsed.error).toContain('cargo-unused')
})

test('returns EXIT_OK when both scanners are clean and EXIT_FOUND on unused findings', () => {
  const cleanRes = unusedScan(tempDir, {
    spawn: () => ({ exitCode: 0, stdout: '', stderr: '' })
  })
  expect(cleanRes).toEqual({
    exitCode: EXIT_OK,
    ok: true,
    target: tempDir,
    unused_pub: '',
    unused_deps: '',
    error: null
  })

  const foundRes = unusedScan(tempDir, {
    spawn: (cmd) => {
      if (cmd[1] === 'unused' && cmd[2] === '--help') {
        return { exitCode: 0, stdout: '', stderr: '' }
      }
      if (cmd[1] === 'shear' && cmd[2] === '--help') {
        return { exitCode: 0, stdout: '', stderr: '' }
      }
      if (cmd[1] === 'unused') {
        return {
          exitCode: 2,
          stdout:
            'Running on sub\nsub/src/lib.rs:3 pub fn dead_api\n\nsub/src/bin/cli.rs:1 pub fn main_helper',
          stderr: ''
        }
      }
      return {
        exitCode: 1,
        stdout: 'unused dependency `serde` in sub/Cargo.toml',
        stderr: ''
      }
    }
  })
  expect(foundRes.exitCode).toBe(EXIT_FOUND)
  expect(foundRes.ok).toBe(false)
  expect(foundRes.unused_pub).toContain('sub/src/lib.rs:3 pub fn dead_api')
  expect(foundRes.unused_pub).not.toContain('/src/bin/')
  expect(foundRes.unused_deps).toContain('serde')
  expect(foundRes.error).toBeNull()
})

test('handles --help and missing Cargo.toml cleanly', () => {
  const helpOut = run(['--help'], { silent: true })
  expect(helpOut.exitCode).toBe(EXIT_OK)
  expect(helpOut.help).toBe(true)

  const missingOut = unusedScan(join(tempDir, 'does-not-exist'))
  expect(missingOut.exitCode).toBe(EXIT_FAIL)
  expect(missingOut.ok).toBe(false)
})

test('GV11_25: drops only exact /src/bin/ target lines without swallowing adjacent library warnings in the same block', () => {
  const res = unusedScan(tempDir, {
    spawn: (cmd) => {
      if (cmd[2] === '--help') return { exitCode: 0, stdout: '', stderr: '' }
      if (cmd[1] === 'unused') {
        return {
          exitCode: 2,
          stdout: [
            'Running on workspace',
            'sub/src/lib.rs:3 pub fn dead_api',
            'sub/src/bin/cli.rs:1 pub fn main_helper',
            'src/bin/tool.rs:4 pub fn bin_only',
            'sub/src/lib.rs:9 pub fn format_src_bin_name'
          ].join('\n'),
          stderr: ''
        }
      }
      return { exitCode: 0, stdout: '', stderr: '' }
    }
  })
  expect(res.exitCode).toBe(EXIT_FOUND)
  expect(res.ok).toBe(false)
  expect(res.unused_pub).toContain('sub/src/lib.rs:3 pub fn dead_api')
  expect(res.unused_pub).toContain('sub/src/lib.rs:9 pub fn format_src_bin_name')
  expect(res.unused_pub).not.toContain('sub/src/bin/cli.rs')
  expect(res.unused_pub).not.toContain('src/bin/tool.rs')
})
