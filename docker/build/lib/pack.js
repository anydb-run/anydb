// Release .tar.xz staging, packing, and SHA-256 checksum generation.

import { createHash } from 'node:crypto'
import {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ANYDB_DIR, BUILD_DIR, CMD_CODE, CMD_ERR, cmdCapture } from './cmd.js'

const TARGET_INFO = {
  'x86_64-unknown-linux-gnu': { os: 'linux', arch: 'x86_64', ext: '' },
  'aarch64-unknown-linux-gnu': { os: 'linux', arch: 'aarch64', ext: '' },
  'aarch64-apple-darwin': { os: 'macos', arch: 'aarch64', ext: '' },
  'x86_64-apple-darwin': { os: 'macos', arch: 'x86_64', ext: '' },
  'x86_64-pc-windows-msvc': { os: 'windows', arch: 'x86_64', ext: '.exe' },
  'aarch64-pc-windows-msvc': { os: 'windows', arch: 'aarch64', ext: '.exe' }
}

const CONF_FILES = ['node.nt', 'obj.nt', 'pg.nt', 's3.nt', 'valkey.nt']

export const targetInfo = (triple) => {
  const info = TARGET_INFO[triple]
  if (!info) throw new Error('Unsupported target triple: ' + triple)
  return info
}

export const platformToReleaseArch = (platform) => {
  if (platform === 'linux/amd64') return 'x86_64'
  if (platform === 'linux/arm64') return 'aarch64'
  throw new Error('Unsupported platform: ' + platform)
}

export const archiveNameFor = (os, arch) =>
  'anydb-' + os + '-' + arch + '.tar.xz'

export const archiveNameForTarget = (triple) => {
  const { os, arch } = targetInfo(triple)
  return archiveNameFor(os, arch)
}

export const resolveLicensePath = (
  explicitPath = '',
  sourceDir = ANYDB_DIR
) => {
  if (explicitPath) {
    if (!existsSync(explicitPath)) {
      throw new Error('License file not found: ' + explicitPath)
    }
    return explicitPath
  }
  const candidates = [
    join(sourceDir, 'LICENSE'),
    join(sourceDir, 'hio', 'LICENSE')
  ]
  for (const file of candidates) {
    if (existsSync(file)) return file
  }
  throw new Error('No license file found; checked: ' + candidates.join(', '))
}

const copyWithMode = (src, dest, mode) => {
  copyFileSync(src, dest)
  chmodSync(dest, mode)
}

export const packRelease = ({
  binDir,
  outDir,
  target = '',
  os = '',
  arch = '',
  version = '',
  licensePath = '',
  sourceDir = ANYDB_DIR,
  confDir = join(BUILD_DIR, 'conf')
}) => {
  let resolvedOs = os
  let resolvedArch = arch
  let ext = ''
  if (target) {
    const info = targetInfo(target)
    resolvedOs = resolvedOs || info.os
    resolvedArch = resolvedArch || info.arch
    ext = info.ext
  } else if (resolvedOs === 'windows') {
    ext = '.exe'
  }
  if (!resolvedOs || !resolvedArch) {
    throw new Error('packRelease requires target or both os and arch')
  }

  const archiveName = archiveNameFor(resolvedOs, resolvedArch)
  const license = resolveLicensePath(licensePath, sourceDir)
  const serverBin = join(binDir, 'anydbd' + ext)
  const cliBin = join(binDir, 'anydb' + ext)
  if (!existsSync(serverBin)) throw new Error('Missing binary: ' + serverBin)
  if (!existsSync(cliBin)) throw new Error('Missing binary: ' + cliBin)

  mkdirSync(outDir, { recursive: true })
  const stageRoot = mkdtempSync(join(tmpdir(), 'anydb-pack-'))
  const tmpArchive = join(outDir, '.' + archiveName + '.tmp.' + process.pid)
  const finalArchive = join(outDir, archiveName)

  try {
    const pkgDir = join(stageRoot, 'anydb')
    const pkgConfDir = join(pkgDir, 'conf')
    mkdirSync(pkgConfDir, { recursive: true })

    copyWithMode(serverBin, join(pkgDir, 'anydbd' + ext), 0o755)
    copyWithMode(cliBin, join(pkgDir, 'anydb' + ext), 0o755)

    for (const file of CONF_FILES) {
      copyWithMode(join(confDir, file), join(pkgConfDir, file), 0o644)
    }
    if (resolvedOs === 'linux') {
      copyWithMode(
        join(confDir, 'anydb.service'),
        join(pkgDir, 'anydb.service'),
        0o644
      )
    }
    copyWithMode(license, join(pkgDir, 'LICENSE'), 0o644)

    // COPYFILE_DISABLE prevents macOS bsdtar from embedding AppleDouble ._* metadata entries.
    const res = cmdCapture(
      ['tar', '-cJf', tmpArchive, '-C', stageRoot, 'anydb'],
      stageRoot,
      { ...process.env, COPYFILE_DISABLE: '1' }
    )
    if (res[CMD_CODE] !== 0) {
      throw new Error(
        'tar -cJf failed for ' + archiveName + ': ' + res[CMD_ERR].trim()
      )
    }
    renameSync(tmpArchive, finalArchive)
    const tag = version ? ' (v' + version + ')' : ''
    console.log('Packed ' + finalArchive + tag)
    return { archiveName, archivePath: finalArchive }
  } catch (err) {
    rmSync(tmpArchive, { force: true })
    throw err
  } finally {
    rmSync(stageRoot, { recursive: true, force: true })
  }
}

export const writeChecksums = (distDir, expectedFiles) => {
  const files = expectedFiles
    ? [...new Set(expectedFiles)].sort()
    : readdirSync(distDir)
        .filter((name) => name.endsWith('.tar.xz'))
        .sort()

  if (!files.length) {
    throw new Error('No .tar.xz release archives found in ' + distDir)
  }

  const lines = []
  for (const name of files) {
    const file = join(distDir, name)
    if (!existsSync(file)) {
      throw new Error('Expected release archive missing: ' + file)
    }
    const digest = createHash('sha256').update(readFileSync(file)).digest('hex')
    lines.push(digest + '  ' + name)
  }

  const outPath = join(distDir, 'SHA256SUMS.txt')
  writeFileSync(outPath, lines.join('\n') + '\n')
  console.log('Wrote ' + outPath + ' (' + files.length + ' entries)')
  return { path: outPath, files }
}
