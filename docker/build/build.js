#!/usr/bin/env bun
// Unified entry point for AnyDB container image and cross-platform .tar.xz release builds.

import { readFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { nativePlatform } from './lib/cache.js'
import { ANYDB_DIR, CMD_CODE, CMD_OUT, cmdCapture } from './lib/cmd.js'
import { CROSS_TARGETS, buildCross } from './lib/cross.js'
import { buildLinux } from './lib/linux.js'
import { writeChecksums } from './lib/pack.js'
import { smokeAnydb } from './lib/smoke.js'

const VERSION_CONST_RE =
  /pub const VERSION: \[u64; 3\] = \[(\d+),\s*(\d+),\s*(\d+)\];/

const detectVersion = () => {
  try {
    const text = readFileSync(join(ANYDB_DIR, 'app/srv/src/config.rs'), 'utf8')
    const match = VERSION_CONST_RE.exec(text)
    if (match) return match[1] + '.' + match[2] + '.' + match[3]
  } catch {
    // Fallback below.
  }
  return '0.1.0'
}

const detectRevision = () => {
  const res = cmdCapture(['git', 'rev-parse', 'HEAD'], ANYDB_DIR)
  return res[CMD_CODE] === 0 ? res[CMD_OUT].trim() : 'unknown'
}

export const parseArgs = (argv) => {
  const opts = {
    target: 'linux',
    triple: '',
    platform: process.env.DOCKER_PLATFORM || nativePlatform(),
    ctx: process.env.DOCKER_CONTEXT || '',
    outDir: join(ANYDB_DIR, 'dist'),
    version: '',
    revision: '',
    tags: [],
    docker: true,
    tar: true,
    smoke: true,
    rebuildBuilder: false,
    envMode: process.env.GITHUB_ACTIONS === 'true' ? 'ci' : 'local',
    ghaCache: false,
    help: false
  }

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    const next = () => {
      if (i + 1 >= argv.length) throw new Error('Missing value for ' + arg)
      return argv[++i]
    }
    if (arg === '-h' || arg === '--help') opts.help = true
    else if (arg === '--target') opts.target = next()
    else if (arg.startsWith('--target=')) opts.target = arg.slice(9)
    else if (arg === '--triple') opts.triple = next()
    else if (arg.startsWith('--triple=')) opts.triple = arg.slice(9)
    else if (arg === '--platform') opts.platform = next()
    else if (arg.startsWith('--platform=')) opts.platform = arg.slice(11)
    else if (arg === '--context') opts.ctx = next()
    else if (arg.startsWith('--context=')) opts.ctx = arg.slice(10)
    else if (arg === '--out') opts.outDir = resolve(next())
    else if (arg.startsWith('--out=')) opts.outDir = resolve(arg.slice(6))
    else if (arg === '--version') opts.version = next()
    else if (arg.startsWith('--version=')) opts.version = arg.slice(10)
    else if (arg === '--revision') opts.revision = next()
    else if (arg.startsWith('--revision=')) opts.revision = arg.slice(11)
    else if (arg === '--tag') opts.tags.push(next())
    else if (arg.startsWith('--tag=')) opts.tags.push(arg.slice(6))
    else if (arg === '--no-docker') opts.docker = false
    else if (arg === '--no-tar') opts.tar = false
    else if (arg === '--no-smoke') opts.smoke = false
    else if (arg === '--rebuild-builder') opts.rebuildBuilder = true
    else if (arg === '--env') opts.envMode = next()
    else if (arg.startsWith('--env=')) opts.envMode = arg.slice(6)
    else if (arg === '--gha-cache') opts.ghaCache = true
    else throw new Error('Unknown argument: ' + arg)
  }

  if (!['linux', 'cross', 'all'].includes(opts.target)) {
    throw new Error(
      'Invalid --target: ' + opts.target + ' (expected linux, cross, or all)'
    )
  }
  if (!['local', 'ci'].includes(opts.envMode)) {
    throw new Error(
      'Invalid --env: ' + opts.envMode + ' (expected local or ci)'
    )
  }
  if (opts.triple && opts.target !== 'cross') {
    throw new Error('--triple is only valid with --target cross')
  }
  if (!opts.tags.length) opts.tags.push('anydb/anydb:latest')
  return opts
}

const printHelp = () => {
  console.log(
    [
      'Usage: ./docker/build/build.js [options]',
      '',
      'Options:',
      '  --target <linux|cross|all>     Build target group (default: linux)',
      '  --triple <triple>              Single cross target triple (with --target cross)',
      '  --platform <linux/amd64|arm64> Container platform (default: host arch)',
      '  --context <name>               Docker context name',
      '  --out <dir>                    Release archive output directory (default: dist)',
      '  --version <ver>                Release version metadata',
      '  --revision <sha>               Git revision label for Docker image',
      '  --tag <ref>                    Docker image tag (repeatable; default: anydb/anydb:latest)',
      '  --no-docker                    Skip building Docker runtime image',
      '  --no-tar                       Skip packing .tar.xz release archive',
      '  --no-smoke                     Skip disposable container smoke test',
      '  --rebuild-builder              Rebuild builder image even if cached',
      '  --env <local|ci>               Cross-builder mirror overlay (default: auto)',
      '  --gha-cache                    Use BuildKit GitHub Actions cache',
      '  -h, --help                     Show help'
    ].join('\n')
  )
}

const main = async () => {
  const opts = parseArgs(Bun.argv.slice(2))
  if (opts.help) {
    printHelp()
    return
  }

  const version = opts.version || detectVersion()
  const revision = opts.revision || detectRevision()
  const workerdDir = join(ANYDB_DIR, 'worker/workerd')
  const builtArchives = []

  if (opts.target === 'linux' || opts.target === 'all') {
    const { archives } = await buildLinux({
      sourceDir: ANYDB_DIR,
      workerdDir,
      platform: opts.platform,
      ctx: opts.ctx,
      envMode: opts.envMode,
      rebuildBuilder: opts.rebuildBuilder,
      tags: opts.tags,
      revision,
      version,
      outDir: opts.outDir,
      docker: opts.docker,
      tar: opts.tar,
      ghaCache: opts.ghaCache
    })
    builtArchives.push(...archives)

    if (opts.docker && opts.smoke) {
      await smokeAnydb(opts.tags[0], { ctx: opts.ctx })
    }
  }

  if (opts.target === 'cross' || opts.target === 'all') {
    const triples = opts.triple ? [opts.triple] : CROSS_TARGETS
    for (const triple of triples) {
      const { archiveName } = await buildCross({
        sourceDir: ANYDB_DIR,
        target: triple,
        envMode: opts.envMode,
        ctx: opts.ctx,
        platform: opts.platform,
        rebuildBuilder: opts.rebuildBuilder,
        outDir: opts.outDir,
        version,
        ghaCache: opts.ghaCache
      })
      builtArchives.push(archiveName)
    }
  }

  if (builtArchives.length) {
    writeChecksums(opts.outDir, builtArchives)
  }
}

if (import.meta.main) {
  await main()
}
