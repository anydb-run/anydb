#!/usr/bin/env bun
import { createHash } from 'node:crypto'
import { existsSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DIST_DIR, envLoad } from './lib/env.js'
import { dockerContextDetect, dockerPrefixFor, runCapture } from './lib/exec.js'

const USAGE = `Usage: bun ./ci/tool/verify.js [--env <local|ci>] [--target <triple>] [-h|--help]`

const ELF_MACHINE = {
  x86_64: 62,
  aarch64: 183
}

const MACHO_CPU = {
  x86_64: 0x01000007,
  aarch64: 0x0100000c
}

const PE_MACHINE = {
  x86_64: 0x8664,
  aarch64: 0xaa64
}

const parseArgs = (argv) => {
  const opts = {
    env: process.env.ANYDB_CI_ENV || 'local',
    targets: []
  }
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '-h' || arg === '--help') {
      console.log(USAGE)
      process.exit(0)
    } else if (arg === '--env') {
      if (i + 1 >= argv.length) throw new Error('Missing value for --env')
      opts.env = argv[++i]
    } else if (arg.startsWith('--env=')) {
      opts.env = arg.slice(6)
    } else if (arg === '--target') {
      if (i + 1 >= argv.length) throw new Error('Missing value for --target')
      for (const item of argv[++i]
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)) {
        opts.targets.push(item)
      }
    } else if (arg.startsWith('--target=')) {
      for (const item of arg
        .slice(9)
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)) {
        opts.targets.push(item)
      }
    } else {
      throw new Error(`Unknown argument: ${arg}`)
    }
  }
  return opts
}

const sha256File = async (path) => {
  const buf = await Bun.file(path).arrayBuffer()
  return createHash('sha256').update(new Uint8Array(buf)).digest('hex')
}

const loadChecksums = async () => {
  const path = join(DIST_DIR, 'SHA256SUMS.txt')
  if (!existsSync(path)) {
    throw new Error(`Missing checksum file: ${path}`)
  }
  const text = await Bun.file(path).text()
  const map = new Map()
  for (const line of text.split('\n')) {
    const match = line.trim().match(/^([0-9a-f]{64})\s+(.+)$/)
    if (match) map.set(match[2], match[1])
  }
  return map
}

const assertBinaryFormat = async (binPath, item) => {
  const buf = Buffer.from(await Bun.file(binPath).arrayBuffer())
  if (buf.length < 64) {
    throw new Error(`Binary too small (${buf.length} bytes): ${binPath}`)
  }
  if (item.isLinux) {
    if (
      buf[0] !== 0x7f ||
      buf[1] !== 0x45 ||
      buf[2] !== 0x4c ||
      buf[3] !== 0x46
    ) {
      throw new Error(`Not an ELF binary: ${binPath}`)
    }
    const machine = buf.readUInt16LE(18)
    const want = ELF_MACHINE[item.arch]
    if (machine !== want) {
      throw new Error(
        `ELF e_machine=${machine} expected=${want} for ${item.target} (${binPath})`
      )
    }
  } else if (item.isMacos) {
    const magic = buf.readUInt32LE(0)
    if (magic !== 0xfeedfacf) {
      throw new Error(
        `Not a 64-bit Mach-O binary (magic=0x${magic.toString(16)}): ${binPath}`
      )
    }
    const cpu = buf.readUInt32LE(4)
    const want = MACHO_CPU[item.arch]
    if (cpu !== want) {
      throw new Error(
        `Mach-O cputype=0x${cpu.toString(16)} expected=0x${want.toString(16)} for ${item.target} (${binPath})`
      )
    }
  } else if (item.isWindows) {
    if (buf[0] !== 0x4d || buf[1] !== 0x5a) {
      throw new Error(`Not a PE/MZ executable: ${binPath}`)
    }
    const peOff = buf.readUInt32LE(0x3c)
    if (
      peOff + 6 > buf.length ||
      buf.subarray(peOff, peOff + 4).toString('ascii') !== 'PE\0\0'
    ) {
      throw new Error(`Invalid PE header in ${binPath}`)
    }
    const machine = buf.readUInt16LE(peOff + 4)
    const want = PE_MACHINE[item.arch]
    if (machine !== want) {
      throw new Error(
        `PE machine=0x${machine.toString(16)} expected=0x${want.toString(16)} for ${item.target} (${binPath})`
      )
    }
  }
  return buf.length
}

const formatMiB = (bytes) => `${(bytes / (1024 * 1024)).toFixed(2)} MiB`

const listArchiveEntries = (archivePath) => {
  const proc = Bun.spawnSync(
    ['sh', '-c', 'zstd -dc "$1" | tar -tf -', '_', archivePath],
    {
      stdout: 'pipe',
      stderr: 'pipe'
    }
  )
  if (proc.exitCode !== 0) {
    throw new Error(
      `Failed to list ${archivePath}: ${proc.stderr.toString().trim()}`
    )
  }
  return proc.stdout
    .toString()
    .split('\n')
    .map((line) => line.trim().replace(/^\.\//, ''))
    .filter(Boolean)
    .sort()
}

const extractArchive = (archivePath, destDir) => {
  const proc = Bun.spawnSync(
    [
      'sh',
      '-c',
      'zstd -dc "$1" | tar -xf - -C "$2"',
      '_',
      archivePath,
      destDir
    ],
    {
      stdout: 'pipe',
      stderr: 'pipe'
    }
  )
  if (proc.exitCode !== 0) {
    throw new Error(
      `Failed to extract ${archivePath}: ${proc.stderr.toString().trim()}`
    )
  }
}

const smokeRunMacos = (dir) => {
  const srv = join(dir, 'anydbd')
  const cli = join(dir, 'anydb')
  if (Bun.which('codesign')) {
    const csSrv = runCapture(['codesign', '--verify', '--strict', srv])
    if (csSrv.code !== 0)
      throw new Error(`codesign verify failed for anydbd: ${csSrv.stderr}`)
    const csCli = runCapture(['codesign', '--verify', '--strict', cli])
    if (csCli.code !== 0)
      throw new Error(`codesign verify failed for anydb: ${csCli.stderr}`)
  }
  const srvHelp = runCapture([srv, '--help'])
  if (srvHelp.code !== 0)
    throw new Error(`macOS anydbd --help failed: ${srvHelp.stderr}`)
  const cliVer = runCapture([cli, '--version'])
  if (cliVer.code !== 0)
    throw new Error(`macOS anydb --version failed: ${cliVer.stderr}`)
  console.log(`  macOS runtime check ok (anydb: ${cliVer.stdout})`)
}

const smokeRunLinuxInDocker = (dir, baseImage) => {
  const context = dockerContextDetect()
  const docker = dockerPrefixFor(context)
  const srv = runCapture([
    ...docker,
    'run',
    '--rm',
    '-v',
    `${dir}:/bin-test:ro`,
    baseImage,
    '/bin-test/anydbd',
    '--help'
  ])
  if (srv.code !== 0)
    throw new Error(`Linux anydbd --help failed in container: ${srv.stderr}`)
  const cli = runCapture([
    ...docker,
    'run',
    '--rm',
    '-v',
    `${dir}:/bin-test:ro`,
    baseImage,
    '/bin-test/anydb',
    '--version'
  ])
  if (cli.code !== 0)
    throw new Error(`Linux anydb --version failed in container: ${cli.stderr}`)
  console.log(`  Linux runtime check ok (anydb: ${cli.stdout})`)
}

const main = async () => {
  const opts = parseArgs(process.argv.slice(2))
  const { map: envMap, targets: allTargets } = await envLoad(opts.env)
  const selected =
    opts.targets.length > 0
      ? allTargets.filter((item) => opts.targets.includes(item.target))
      : allTargets

  if (selected.length === 0) {
    throw new Error('No matching targets to verify.')
  }

  const checksums = await loadChecksums()
  const hostArch =
    process.arch === 'arm64'
      ? 'aarch64'
      : process.arch === 'x64'
        ? 'x86_64'
        : process.arch
  let dockerArch = ''
  try {
    const context = dockerContextDetect()
    const docker = dockerPrefixFor(context)
    const info = runCapture([
      ...docker,
      'info',
      '--format',
      '{{.Architecture}}'
    ])
    if (info.code === 0)
      dockerArch = info.stdout === 'arm64' ? 'aarch64' : info.stdout
  } catch {
    dockerArch = ''
  }

  for (const item of selected) {
    const archivePath = join(DIST_DIR, item.archive)
    if (!existsSync(archivePath)) {
      throw new Error(`Missing archive: ${archivePath}`)
    }
    const wantSum = checksums.get(item.archive)
    if (!wantSum) {
      throw new Error(`Missing SHA256SUMS.txt entry for ${item.archive}`)
    }
    const gotSum = await sha256File(archivePath)
    if (gotSum !== wantSum) {
      throw new Error(
        `Checksum mismatch for ${item.archive}: got ${gotSum}, expected ${wantSum}`
      )
    }

    const expectedEntries = [`anydb${item.ext}`, `anydbd${item.ext}`].sort()
    const entries = listArchiveEntries(archivePath)
    if (JSON.stringify(entries) !== JSON.stringify(expectedEntries)) {
      throw new Error(
        `Unexpected entries in ${item.archive}: got [${entries.join(', ')}], expected [${expectedEntries.join(', ')}]`
      )
    }

    const tmp = await mkdtemp(join(tmpdir(), 'anydb-verify-'))
    try {
      extractArchive(archivePath, tmp)
      const srvBytes = await assertBinaryFormat(
        join(tmp, `anydbd${item.ext}`),
        item
      )
      const cliBytes = await assertBinaryFormat(
        join(tmp, `anydb${item.ext}`),
        item
      )
      const arcBytes = (await Bun.file(archivePath).stat()).size
      console.log(
        `[OK] ${item.archive} (${formatMiB(arcBytes)}) | anydbd ${formatMiB(srvBytes)} | anydb ${formatMiB(cliBytes)}`
      )

      if (
        item.isMacos &&
        process.platform === 'darwin' &&
        item.arch === hostArch
      ) {
        smokeRunMacos(tmp)
      } else if (item.isLinux && dockerArch && item.arch === dockerArch) {
        smokeRunLinuxInDocker(tmp, envMap.BASE_IMAGE)
      }
    } finally {
      await rm(tmp, { recursive: true, force: true })
    }
  }

  console.log(`\nVerified ${selected.length} archive(s).`)
}

await main()
