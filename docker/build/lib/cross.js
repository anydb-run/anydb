// Cross-platform container builder for macOS (cargo-zigbuild) and Windows MSVC (cargo-xwin).

import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ensureBuilder } from './builder.js'
import {
  crossCachePaths,
  ensureCacheDirs,
  nativePlatform,
  platformToArch
} from './cache.js'
import { BUILD_DIR, cmdRun, dockerCmd } from './cmd.js'
import { packRelease } from './pack.js'

export const CROSS_TARGETS = [
  'aarch64-apple-darwin',
  'x86_64-apple-darwin',
  'x86_64-pc-windows-msvc',
  'aarch64-pc-windows-msvc'
]

const parseEnvFile = (filePath) => {
  const out = {}
  const text = readFileSync(filePath, 'utf8')
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim()
    if (!line || line.startsWith('#')) continue
    const eq = line.indexOf('=')
    if (eq === -1) continue
    const key = line.slice(0, eq).trim()
    let val = line.slice(eq + 1).trim()
    if (
      (val.startsWith('"') && val.endsWith('"')) ||
      (val.startsWith("'") && val.endsWith("'"))
    ) {
      val = val.slice(1, -1)
    }
    out[key] = val
  }
  return out
}

const loadCrossEnv = (envMode) => {
  const envDir = join(BUILD_DIR, 'cross', 'env')
  const base = parseEnvFile(join(envDir, 'base.env'))
  const overlay = parseEnvFile(join(envDir, envMode + '.env'))
  return { ...base, ...overlay }
}

export const buildCross = async ({
  sourceDir,
  target,
  envMode = process.env.GITHUB_ACTIONS === 'true' ? 'ci' : 'local',
  ctx = '',
  platform = nativePlatform(),
  rebuildBuilder = false,
  outDir,
  version = '0.1.0',
  ghaCache = false
}) => {
  if (!CROSS_TARGETS.includes(target)) {
    throw new Error(
      'Unsupported cross target ' +
        target +
        '; expected one of: ' +
        CROSS_TARGETS.join(', ')
    )
  }
  if (!outDir) throw new Error('outDir is required for buildCross')

  const cfg = loadCrossEnv(envMode)
  const arch = platformToArch(platform)
  const crossDir = join(BUILD_DIR, 'cross')
  const baseImage =
    cfg.DOCKER_REGISTRY +
    '/' +
    cfg.BASE_IMAGE_REPO +
    ':' +
    cfg.BASE_IMAGE_TAG +
    '@' +
    cfg.BASE_IMAGE_DIGEST

  const builder = await ensureBuilder({
    ctx,
    kind: 'cross',
    dockerfile: join(crossDir, 'Dockerfile'),
    runScript: join(crossDir, 'run.sh'),
    contextDir: crossDir,
    platform,
    arch,
    buildArgs: {
      BASE_IMAGE: baseImage,
      RUST_NIGHTLY: cfg.RUST_NIGHTLY,
      ZIG_VERSION: cfg.ZIG_VERSION,
      CARGO_ZIGBUILD_VERSION: cfg.CARGO_ZIGBUILD_VERSION,
      CARGO_XWIN_VERSION: cfg.CARGO_XWIN_VERSION,
      APPLE_CODESIGN_VERSION: cfg.APPLE_CODESIGN_VERSION,
      MACOS_SDK_VERSION: cfg.MACOS_SDK_VERSION,
      XWIN_ARCH: cfg.XWIN_ARCH,
      TARGETS: cfg.TARGETS,
      APT_MIRROR: cfg.APT_MIRROR,
      RUSTUP_DIST_SERVER: cfg.RUSTUP_DIST_SERVER,
      RUSTUP_UPDATE_ROOT: cfg.RUSTUP_UPDATE_ROOT,
      GH_PROXY: cfg.GH_PROXY,
      ZIG_MIRROR: cfg.ZIG_MIRROR
    },
    rebuild: rebuildBuilder,
    ghaCacheScope: ghaCache ? 'anydb-cross-' + arch : ''
  })

  const paths = crossCachePaths(target)
  ensureCacheDirs(paths)
  const stageOut = mkdtempSync(join(tmpdir(), 'anydb-cross-out-'))

  try {
    const runCmd = [
      ...dockerCmd(ctx),
      'run',
      '--rm',
      '--platform',
      platform,
      '-v',
      sourceDir + ':/src:ro',
      '-v',
      stageOut + ':/out',
      '-v',
      paths.cargoReg + ':/usr/local/cargo/registry',
      '-v',
      paths.cargoGit + ':/usr/local/cargo/git',
      '-v',
      paths.target + ':/target',
      '-v',
      paths.zig + ':/root/.cache/zig',
      '-v',
      paths.xwin + ':/cache/xwin',
      '-e',
      'RUST_NIGHTLY=' + cfg.RUST_NIGHTLY,
      '-e',
      'MACOS_DEPLOY_TARGET=' + cfg.MACOS_DEPLOY_TARGET,
      '-e',
      'OUT_DIR=/out'
    ]
    if (cfg.CARGO_REGISTRY_MIRROR) {
      runCmd.push('-e', 'CARGO_REGISTRY_MIRROR=' + cfg.CARGO_REGISTRY_MIRROR)
    }
    for (const key of ['HTTP_PROXY', 'HTTPS_PROXY', 'NO_PROXY']) {
      if (process.env[key]) runCmd.push('-e', key)
    }
    runCmd.push(builder, target)
    await cmdRun(runCmd, crossDir, 'anydb cross builder ' + target)

    const { archiveName } = packRelease({
      binDir: join(stageOut, target),
      outDir,
      target,
      version,
      sourceDir
    })
    return { archiveName }
  } finally {
    rmSync(stageOut, { recursive: true, force: true })
  }
}
