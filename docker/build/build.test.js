import { describe, expect, test } from 'bun:test'
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { parseArgs } from './build.js'
import { LINUX_ARCHIVES, computeReleasePlan } from './ci/plan.js'
import { builderTag } from './lib/builder.js'
import {
  createWorkMount,
  crossCachePaths,
  linuxCachePaths,
  platformToArch
} from './lib/cache.js'
import { CMD_CODE, cmdCapture } from './lib/cmd.js'
import {
  archiveNameFor,
  archiveNameForTarget,
  packRelease,
  writeChecksums
} from './lib/pack.js'

describe('cache.js', () => {
  test('maps platforms and preserves host cache layout', () => {
    expect(platformToArch('linux/amd64')).toBe('amd64')
    expect(platformToArch('linux/arm64')).toBe('arm64')
    expect(() => platformToArch('linux/riscv64')).toThrow()

    const linux = linuxCachePaths('arm64', {
      ANYDB_DOCKER_CACHE: '/tmp/cache-root'
    })
    expect(linux).toEqual({
      base: '/tmp/cache-root',
      cargo: '/tmp/cache-root/cargo',
      target: '/tmp/cache-root/target/docker-linux-arm64',
      bazelDisk: '/tmp/cache-root/bazel/disk-arm64',
      bazelRepo: '/tmp/cache-root/bazel/repo'
    })

    const cross = crossCachePaths('x86_64-pc-windows-msvc', {
      ANYDB_DOCKER_CACHE: '/tmp/cache-root'
    })
    expect(cross).toEqual({
      base: '/tmp/cache-root',
      cargoReg: '/tmp/cache-root/cargo/registry',
      cargoGit: '/tmp/cache-root/cargo/git',
      target: '/tmp/cache-root/target/cross-x86_64-pc-windows-msvc',
      zig: '/tmp/cache-root/zig',
      xwin: '/tmp/cache-root/xwin'
    })
  })

  test('uses named volume locally and temp dir in GitHub Actions', () => {
    const local = createWorkMount('anydb', 'arm64', undefined, {})
    expect(local.arg).toBe('anydb-builder-work-anydb-arm64:/work')
    local.cleanup()

    const ci = createWorkMount('anydb', 'amd64', tmpdir(), {
      GITHUB_ACTIONS: 'true'
    })
    expect(ci.arg.endsWith(':/work')).toBe(true)
    const dir = ci.arg.slice(0, -':/work'.length)
    expect(existsSync(dir)).toBe(true)
    ci.cleanup()
    expect(existsSync(dir)).toBe(false)
  })
})

describe('builder.js', () => {
  test('computes deterministic content-addressed builder tags', () => {
    const dir = mkdtempSync(join(tmpdir(), 'anydb-builder-test-'))
    try {
      const df = join(dir, 'Dockerfile')
      const rs = join(dir, 'run.sh')
      writeFileSync(df, 'FROM scratch\n')
      writeFileSync(rs, '#!/bin/sh\necho hi\n')

      const t1 = builderTag('anydb', df, rs, 'arm64')
      const t2 = builderTag('anydb', df, rs, 'arm64')
      const t3 = builderTag('anydb', df, rs, 'arm64', 'A=1')
      const t4 = builderTag('anydb', df, rs, 'amd64')

      expect(t1).toMatch(/^anydb-builder\/anydb:[0-9a-f]{12}-arm64$/)
      expect(t1).toBe(t2)
      expect(t1).not.toBe(t3)
      expect(t4.endsWith('-amd64')).toBe(true)

      writeFileSync(rs, '#!/bin/sh\necho changed\n')
      expect(builderTag('anydb', df, rs, 'arm64')).not.toBe(t1)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})

describe('pack.js', () => {
  test('formats archive names for OS/arch and triples', () => {
    expect(archiveNameFor('linux', 'aarch64')).toBe(
      'anydb-linux-aarch64.tar.xz'
    )
    expect(archiveNameForTarget('aarch64-apple-darwin')).toBe(
      'anydb-macos-aarch64.tar.xz'
    )
    expect(archiveNameForTarget('x86_64-pc-windows-msvc')).toBe(
      'anydb-windows-x86_64.tar.xz'
    )
    expect(() => archiveNameForTarget('x86_64-unknown-freebsd')).toThrow()
  })

  test('packs Linux tar.xz with single anydb/ root, service unit, license, and no AppleDouble junk', () => {
    const dir = mkdtempSync(join(tmpdir(), 'anydb-pack-linux-'))
    try {
      const binDir = join(dir, 'bin')
      const outDir = join(dir, 'out')
      writeFileSync(join(dir, 'LICENSE'), 'MulanPSL-2.0\n')
      mkdirSync(binDir)
      writeFileSync(join(binDir, 'anydbd'), '#!/bin/sh\n')
      writeFileSync(join(binDir, 'anydb'), '#!/bin/sh\n')
      chmodSync(join(binDir, 'anydbd'), 0o755)
      chmodSync(join(binDir, 'anydb'), 0o755)

      const { archiveName, archivePath } = packRelease({
        binDir,
        outDir,
        os: 'linux',
        arch: 'aarch64',
        version: '0.1.0',
        licensePath: join(dir, 'LICENSE')
      })
      expect(archiveName).toBe('anydb-linux-aarch64.tar.xz')

      const listed = cmdCapture(['tar', '-tJf', archivePath], dir)
      expect(listed[CMD_CODE]).toBe(0)
      const entries = listed[1]
        .split(/\r?\n/)
        .map((s) => s.trim())
        .filter(Boolean)

      expect(entries.some((e) => e.includes('._'))).toBe(false)
      expect(
        entries.every(
          (e) => e === 'anydb' || e === 'anydb/' || e.startsWith('anydb/')
        )
      ).toBe(true)
      expect(entries).toContain('anydb/anydbd')
      expect(entries).toContain('anydb/anydb')
      expect(entries).toContain('anydb/conf/node.nt')
      expect(entries).toContain('anydb/conf/obj.nt')
      expect(entries).toContain('anydb/conf/pg.nt')
      expect(entries).toContain('anydb/conf/s3.nt')
      expect(entries).toContain('anydb/conf/valkey.nt')
      expect(entries).toContain('anydb/anydb.service')
      expect(entries).toContain('anydb/LICENSE')

      const { path: sumPath } = writeChecksums(outDir, [archiveName])
      const sums = readFileSync(sumPath, 'utf8').trim()
      expect(sums).toMatch(/^[0-9a-f]{64}  anydb-linux-aarch64\.tar\.xz$/)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test('packs Windows tar.xz with .exe binaries and without anydb.service', () => {
    const dir = mkdtempSync(join(tmpdir(), 'anydb-pack-win-'))
    try {
      const binDir = join(dir, 'bin')
      const outDir = join(dir, 'out')
      writeFileSync(join(dir, 'LICENSE'), 'MulanPSL-2.0\n')
      mkdirSync(binDir)
      writeFileSync(join(binDir, 'anydbd.exe'), 'MZ')
      writeFileSync(join(binDir, 'anydb.exe'), 'MZ')

      const { archiveName, archivePath } = packRelease({
        binDir,
        outDir,
        target: 'x86_64-pc-windows-msvc',
        licensePath: join(dir, 'LICENSE')
      })
      expect(archiveName).toBe('anydb-windows-x86_64.tar.xz')

      const listed = cmdCapture(['tar', '-tJf', archivePath], dir)
      expect(listed[CMD_CODE]).toBe(0)
      const entries = listed[1]
        .split(/\r?\n/)
        .map((s) => s.trim())
        .filter(Boolean)

      expect(entries).toContain('anydb/anydbd.exe')
      expect(entries).toContain('anydb/anydb.exe')
      expect(entries).toContain('anydb/conf/node.nt')
      expect(entries).toContain('anydb/conf/valkey.nt')
      expect(entries).toContain('anydb/LICENSE')
      expect(entries).not.toContain('anydb/anydb.service')
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})

describe('build.js parseArgs', () => {
  test('parses defaults and overrides', () => {
    const def = parseArgs([])
    expect(def.target).toBe('linux')
    expect(def.docker).toBe(true)
    expect(def.tar).toBe(true)
    expect(def.smoke).toBe(true)
    expect(def.tags).toEqual(['anydb/anydb:latest'])

    const cross = parseArgs([
      '--target',
      'cross',
      '--triple',
      'aarch64-apple-darwin',
      '--env',
      'ci',
      '--out',
      '/tmp/out',
      '--no-docker',
      '--no-smoke',
      '--rebuild-builder'
    ])
    expect(cross.target).toBe('cross')
    expect(cross.triple).toBe('aarch64-apple-darwin')
    expect(cross.envMode).toBe('ci')
    expect(cross.outDir).toBe('/tmp/out')
    expect(cross.docker).toBe(false)
    expect(cross.smoke).toBe(false)
    expect(cross.rebuildBuilder).toBe(true)

    expect(() => parseArgs(['--triple', 'aarch64-apple-darwin'])).toThrow()
    expect(() => parseArgs(['--target', 'invalid'])).toThrow()
  })
})

describe('ci/plan.js computeReleasePlan', () => {
  const workerdSha = 'e4de16dde3a9687a1ace6572ed80cc2409b2f066'

  test('computes full release plan for stable v* tag', () => {
    const plan = computeReleasePlan({
      ref: 'v0.1.0',
      revision: 'a'.repeat(40),
      workerdSha
    })
    expect(plan).toEqual({
      ref: 'v0.1.0',
      version: '0.1.0',
      revision: 'a'.repeat(40),
      workerd_sha: workerdSha,
      is_prerelease: false,
      cross_targets: [
        'aarch64-apple-darwin',
        'x86_64-apple-darwin',
        'x86_64-pc-windows-msvc',
        'aarch64-pc-windows-msvc'
      ],
      skip_docker: false,
      skip_cross: false,
      export_only: false,
      push_docker: true,
      expected_archives: [
        'anydb-linux-aarch64.tar.xz',
        'anydb-linux-x86_64.tar.xz',
        'anydb-macos-aarch64.tar.xz',
        'anydb-macos-x86_64.tar.xz',
        'anydb-windows-aarch64.tar.xz',
        'anydb-windows-x86_64.tar.xz'
      ]
    })
  })

  test('marks prerelease and honors skip flags', () => {
    const plan = computeReleasePlan({
      ref: 'v0.2.0-rc.1',
      skipDocker: 'true',
      skipCross: true,
      exportOnly: false,
      workerdSha
    })
    expect(plan.version).toBe('0.2.0-rc.1')
    expect(plan.is_prerelease).toBe(true)
    expect(plan.skip_docker).toBe(true)
    expect(plan.skip_cross).toBe(true)
    expect(plan.push_docker).toBe(false)
    expect(plan.cross_targets).toEqual([])
    expect(plan.expected_archives).toEqual([...LINUX_ARCHIVES].sort())

    const exported = computeReleasePlan({
      ref: 'v0.2.0',
      exportOnly: 'true',
      workerdSha
    })
    expect(exported.export_only).toBe(true)
    expect(exported.push_docker).toBe(false)
  })

  test('rejects invalid tags and workerd SHAs', () => {
    for (const bad of ['', 'pg-v0.1.0', '0.1.0', 'v0.1', 'v1.2.3 bad']) {
      expect(() => computeReleasePlan({ ref: bad, workerdSha })).toThrow()
    }
    expect(() =>
      computeReleasePlan({ ref: 'v0.1.0', workerdSha: 'not-a-sha' })
    ).toThrow()
  })
})
