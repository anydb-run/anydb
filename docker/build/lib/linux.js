// Native Linux once-compile builder producing both Docker image and release .tar.xz.

import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ensureBuilder } from './builder.js'
import {
  createWorkMount,
  ensureCacheDirs,
  linuxCachePaths,
  platformToArch
} from './cache.js'
import { BUILD_DIR, cmdRun, dockerCmd } from './cmd.js'
import { packRelease, platformToReleaseArch } from './pack.js'

export const buildLinux = async ({
  sourceDir,
  workerdDir,
  platform,
  ctx = '',
  envMode = process.env.GITHUB_ACTIONS === 'true' ? 'ci' : 'local',
  rebuildBuilder = false,
  tags = [],
  revision = 'unknown',
  version = '0.1.0',
  outDir = '',
  docker = true,
  tar = true,
  metadataFile = '',
  outputArgs = ['--load'],
  ghaCache = false,
  runnerTemp
}) => {
  const arch = platformToArch(platform)
  const releaseArch = platformToReleaseArch(platform)
  const builderBaseImage =
    process.env.ANYDB_BUILDER_BASE_IMAGE ||
    (envMode === 'local'
      ? 'docker.m.daocloud.io/rustlang/rust:nightly-trixie'
      : '')
  const runtimeBaseImage =
    process.env.ANYDB_RUNTIME_BASE_IMAGE ||
    (envMode === 'local'
      ? 'gcr.m.daocloud.io/distroless/cc-debian13:nonroot'
      : '')
  const builder = await ensureBuilder({
    ctx,
    kind: 'anydb',
    dockerfile: join(BUILD_DIR, 'linux', 'Dockerfile.builder'),
    runScript: join(BUILD_DIR, 'linux', 'run.sh'),
    contextDir: BUILD_DIR,
    platform,
    arch,
    buildArgs: builderBaseImage ? { BASE_IMAGE: builderBaseImage } : {},
    rebuild: rebuildBuilder,
    ghaCacheScope: ghaCache ? 'anydb-builder-' + arch : ''
  })

  const paths = linuxCachePaths(arch)
  ensureCacheDirs(paths)
  const work = createWorkMount('anydb', arch, runnerTemp)
  const binDir = mkdtempSync(join(tmpdir(), 'anydb-out-'))
  const archives = []

  try {
    const runCmd = [
      ...dockerCmd(ctx),
      'run',
      '--rm',
      '--platform',
      platform,
      '-v',
      sourceDir + ':/src-anydb:ro',
      '-v',
      workerdDir + ':/src-workerd:ro',
      '-v',
      paths.target + ':/cache/target',
      '-v',
      paths.cargo + ':/cache/cargo',
      '-v',
      paths.bazelDisk + ':/cache/bazel/disk',
      '-v',
      paths.bazelRepo + ':/cache/bazel/repo',
      '-v',
      work.arg,
      '-v',
      binDir + ':/out'
    ]
    for (const key of [
      'GITHUB_ACTIONS',
      'CARGO_PROFILE_RELEASE_LTO',
      'CARGO_PROFILE_RELEASE_CODEGEN_UNITS'
    ]) {
      if (process.env[key]) runCmd.push('-e', key)
    }
    runCmd.push(builder)
    await cmdRun(runCmd, BUILD_DIR, 'anydb linux builder run')

    if (tar) {
      if (!outDir) throw new Error('outDir is required when tar=true')
      const { archiveName } = packRelease({
        binDir,
        outDir,
        os: 'linux',
        arch: releaseArch,
        version,
        sourceDir
      })
      archives.push(archiveName)
    }

    if (docker) {
      const packCmd = [
        ...dockerCmd(ctx),
        'buildx',
        'build',
        '--platform',
        platform,
        '-f',
        join(BUILD_DIR, 'linux', 'Dockerfile.runtime'),
        '--build-context',
        'bin=' + binDir,
        '--build-context',
        'conf=' + join(BUILD_DIR, 'conf'),
        '--build-arg',
        'VERSION=' + version,
        '--build-arg',
        'REVISION=' + revision,
        '--label',
        'org.opencontainers.image.revision=' + revision
      ]
      if (runtimeBaseImage)
        packCmd.push('--build-arg', 'BASE_IMAGE=' + runtimeBaseImage)
      for (const tag of tags) packCmd.push('-t', tag)
      if (metadataFile) packCmd.push('--metadata-file', metadataFile)
      packCmd.push(...outputArgs, BUILD_DIR)
      await cmdRun(packCmd, BUILD_DIR, 'buildx runtime anydb')
    }
  } finally {
    work.cleanup()
    rmSync(binDir, { recursive: true, force: true })
  }

  return { archives }
}
