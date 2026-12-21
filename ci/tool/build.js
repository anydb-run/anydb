#!/usr/bin/env bun
import { createHash } from 'node:crypto'
import { existsSync } from 'node:fs'
import { mkdir, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { COMPOSE_PATH, DIST_DIR, composeEnvFor, envLoad } from './lib/env.js'
import {
  dockerContextDetect,
  dockerPrefixFor,
  runCapture,
  runChecked
} from './lib/exec.js'
import { prefetchAndServe } from './lib/prefetch.js'

const USAGE = `Usage: bun ./ci/tool/build.js [options]

Options:
  --env <local|ci>     Select mirror/network profile (default: local)
  --target <triple>    Build only selected target(s) (repeatable or comma-separated)
  --rebuild-image      Force rebuilding the local Docker builder image
  --no-build-image     Fail instead of building if the builder image is missing
  --smoke              Run toolchain smoke check only
  -h, --help           Show help`

const parseArgs = (argv) => {
  const opts = {
    env: process.env.ANYDB_CI_ENV || 'local',
    targets: [],
    rebuildImage: false,
    noBuildImage: false,
    smoke: false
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
    } else if (arg === '--rebuild-image') {
      opts.rebuildImage = true
    } else if (arg === '--no-build-image') {
      opts.noBuildImage = true
    } else if (arg === '--smoke') {
      opts.smoke = true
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

const writeChecksums = async (targetList) => {
  const lines = []
  const archiveNames = targetList.map((t) => t.archive).sort()
  for (const name of archiveNames) {
    const full = join(DIST_DIR, name)
    if (!existsSync(full)) continue
    const digest = await sha256File(full)
    lines.push(`${digest}  ${name}`)
  }
  if (lines.length > 0) {
    const outPath = join(DIST_DIR, 'SHA256SUMS.txt')
    await Bun.write(outPath, `${lines.join('\n')}\n`)
    console.log(`Wrote ${outPath} (${lines.length} entries)`)
  }
}

const main = async () => {
  const opts = parseArgs(process.argv.slice(2))
  const loaded = await envLoad(opts.env)
  const { map: envMap, envFiles, targets: allTargets } = loaded
  const targetMap = new Map(allTargets.map((item) => [item.target, item]))

  const selected =
    opts.targets.length > 0
      ? opts.targets.map((t) => {
          const found = targetMap.get(t)
          if (!found) {
            throw new Error(
              `Target "${t}" is not listed in ci/env/base.env TARGETS: ${allTargets.map((x) => x.target).join(', ')}`
            )
          }
          return found
        })
      : allTargets

  const context = dockerContextDetect()
  const docker = dockerPrefixFor(context)
  const envFileArgs = envFiles.flatMap((file) => ['--env-file', file])
  const composeBase = [...docker, 'compose', ...envFileArgs, '-f', COMPOSE_PATH]
  const childEnv = composeEnvFor(loaded)
  const builderImage = envMap.BUILDER_IMAGE

  console.log(`Env profile    : ${loaded.profile} (${envFiles.length} file(s))`)
  console.log(`Docker context : ${context || 'default'}`)
  console.log(`Base image     : ${envMap.BASE_IMAGE}`)
  console.log(`Builder image  : ${builderImage}`)
  console.log(`Targets        : ${selected.map((t) => t.target).join(', ')}`)
  for (const key of [
    'APT_MIRROR',
    'RUSTUP_DIST_SERVER',
    'RUSTUP_UPDATE_ROOT',
    'ZIG_MIRROR',
    'GH_PROXY'
  ]) {
    if (envMap[key]) console.log(`Mirror         : ${key}=${envMap[key]}`)
  }

  const imageExists =
    runCapture([...docker, 'image', 'inspect', builderImage]).code === 0
  if (opts.rebuildImage || !imageExists) {
    if (opts.noBuildImage) {
      throw new Error(
        `Builder image ${builderImage} not found locally and --no-build-image was set`
      )
    }
    console.log('\n>>> Building Docker builder image...')
    if (loaded.profile === 'local') {
      const mirror = await prefetchAndServe(envMap, docker)
      try {
        await runChecked(
          [...composeBase, 'build', 'builder'],
          undefined,
          'docker compose build',
          { ...childEnv, ZIG_MIRROR: mirror.url, GH_PROXY: mirror.url }
        )
      } finally {
        mirror.close()
      }
    } else {
      await runChecked(
        [...composeBase, 'build', 'builder'],
        undefined,
        'docker compose build',
        childEnv
      )
    }
  }

  if (opts.smoke) {
    console.log('\n>>> Running builder smoke check...')
    await runChecked(
      [...composeBase, 'run', '--rm', '-e', 'SMOKE_ONLY=1', 'builder'],
      undefined,
      'builder smoke check',
      childEnv
    )
    return
  }

  await mkdir(DIST_DIR, { recursive: true })
  if (opts.targets.length === 0) {
    // Clean only expected artifacts when performing a full build.
    for (const item of allTargets) {
      await rm(join(DIST_DIR, item.archive), { force: true })
    }
  }

  for (const item of selected) {
    console.log(`\n>>> Building ${item.target} (${item.archive})...`)
    await runChecked(
      [
        ...composeBase,
        'run',
        '--rm',
        '-e',
        `TARGET=${item.target}`,
        '-e',
        'SMOKE_ONLY=0',
        'builder'
      ],
      undefined,
      `build ${item.target}`,
      childEnv
    )
  }

  await writeChecksums(allTargets)
}

await main()
