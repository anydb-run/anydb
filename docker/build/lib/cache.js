// Shared host/CI cache path layout and native Linux workspace mounting.

import { mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { join } from 'node:path'

const PLATFORM_ARCH = {
  'linux/amd64': 'amd64',
  'linux/arm64': 'arm64'
}

export const nativePlatform = () => {
  if (process.arch === 'x64') return 'linux/amd64'
  if (process.arch === 'arm64') return 'linux/arm64'
  throw new Error('Unsupported host arch: ' + process.arch)
}

export const platformToArch = (platform) => {
  const arch = PLATFORM_ARCH[platform]
  if (!arch) throw new Error('Unsupported platform: ' + platform)
  return arch
}

export const cacheRoot = (env = process.env) =>
  env.ANYDB_DOCKER_CACHE || join(homedir(), '.cache', 'anydb-docker')

export const linuxCachePaths = (arch, env = process.env) => {
  const base = cacheRoot(env)
  const targetRoot = env.CARGO_TARGET_DIR || join(base, 'target')
  return {
    base,
    cargo: join(base, 'cargo'),
    target: join(targetRoot, 'docker-linux-' + arch),
    bazelDisk: join(base, 'bazel', 'disk-' + arch),
    bazelRepo: join(base, 'bazel', 'repo')
  }
}

export const crossCachePaths = (target, env = process.env) => {
  const base = cacheRoot(env)
  const targetRoot = env.CARGO_TARGET_DIR || join(base, 'target')
  return {
    base,
    cargoReg: join(base, 'cargo', 'registry'),
    cargoGit: join(base, 'cargo', 'git'),
    target: join(targetRoot, 'cross-' + target),
    zig: join(base, 'zig'),
    xwin: join(base, 'xwin')
  }
}

export const ensureCacheDirs = (paths) => {
  const dirs = [paths.target]
  if (paths.cargo) dirs.push(paths.cargo)
  if (paths.cargoReg) dirs.push(paths.cargoReg)
  if (paths.cargoGit) dirs.push(paths.cargoGit)
  if (paths.bazelDisk) dirs.push(paths.bazelDisk)
  if (paths.bazelRepo) dirs.push(paths.bazelRepo)
  if (paths.zig) dirs.push(paths.zig)
  if (paths.xwin) dirs.push(paths.xwin)
  for (const dir of dirs) mkdirSync(dir, { recursive: true })
}

export const createWorkMount = (
  kind,
  arch,
  runnerTemp = process.env.RUNNER_TEMP,
  env = process.env
) => {
  if (env.GITHUB_ACTIONS === 'true') {
    const dir = mkdtempSync(
      join(runnerTemp || tmpdir(), 'anydb-work-' + kind + '-')
    )
    return {
      arg: dir + ':/work',
      cleanup: () => rmSync(dir, { recursive: true, force: true })
    }
  }
  return {
    arg: 'anydb-builder-work-' + kind + '-' + arch + ':/work',
    cleanup: () => {}
  }
}
