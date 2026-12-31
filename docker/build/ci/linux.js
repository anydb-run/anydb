#!/usr/bin/env bun
// CI entry point for native Linux builds (Docker image + release .tar.xz + smoke test).

import { readFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { platformToArch } from '../lib/cache.js'
import {
  ANYDB_DIR,
  CMD_CODE,
  CMD_ERR,
  CMD_OUT,
  cmdCapture,
  cmdRun
} from '../lib/cmd.js'
import { buildLinux } from '../lib/linux.js'
import { smokeAnydb } from '../lib/smoke.js'
import {
  ensureWorkerdCheckout,
  fixCacheOwnership,
  ghOutputAppend,
  parseBool
} from './gh.js'

const DIGEST_RE = /^sha256:[a-f0-9]{64}$/
const NAMESPACE_RE = /^[a-z0-9][a-z0-9_-]+$/

const resolveRevision = () => {
  if (process.env.RELEASE_REVISION) return process.env.RELEASE_REVISION.trim()
  const res = cmdCapture(['git', 'rev-parse', 'HEAD'], ANYDB_DIR)
  if (res[CMD_CODE] !== 0) {
    throw new Error('Failed to read git HEAD revision: ' + res[CMD_ERR].trim())
  }
  return res[CMD_OUT].trim()
}

const resolveVersion = () => {
  if (process.env.RELEASE_VERSION) return process.env.RELEASE_VERSION.trim()
  const ref = (process.env.RELEASE_REF || '').trim()
  if (ref.startsWith('v')) return ref.slice(1)
  return '0.1.0'
}

const main = async () => {
  const platform = Bun.argv[2] || ''
  const arch = platformToArch(platform)
  const skipDocker = parseBool(process.env.SKIP_DOCKER)
  const exportOnly = parseBool(process.env.EXPORT_ONLY)
  const pushDocker = !skipDocker && !exportOnly
  const namespace = (process.env.DOCKERHUB_NAMESPACE || 'anydb').trim()
  const runnerTemp = process.env.RUNNER_TEMP || tmpdir()
  const version = resolveVersion()
  const revision = resolveRevision()
  const workerdDir = join(ANYDB_DIR, 'worker/workerd')

  if (pushDocker && !NAMESPACE_RE.test(namespace)) {
    throw new Error('Invalid DOCKERHUB_NAMESPACE: ' + namespace)
  }

  try {
    ensureWorkerdCheckout()

    const repo = namespace + '/anydb'
    const localTag = 'anydb-build/anydb:' + arch
    const metadataFile = pushDocker ? join(runnerTemp, 'image.json') : ''
    const outputArgs = pushDocker
      ? [
          '--output',
          'type=image,name=' +
            repo +
            ',push-by-digest=true,name-canonical=true,push=true'
        ]
      : ['--load']
    const tags = !skipDocker && exportOnly ? [localTag] : []

    await buildLinux({
      sourceDir: ANYDB_DIR,
      workerdDir,
      platform,
      envMode: 'ci',
      ghaCache: true,
      docker: !skipDocker,
      tar: true,
      outDir: join(ANYDB_DIR, 'dist'),
      version,
      revision,
      tags,
      metadataFile,
      outputArgs,
      runnerTemp
    })

    if (pushDocker) {
      const meta = JSON.parse(readFileSync(metadataFile, 'utf8'))
      const digest = meta['containerimage.digest'] || ''
      if (!DIGEST_RE.test(digest)) {
        throw new Error('Missing or invalid image digest in ' + metadataFile)
      }
      const imageByDigest = repo + '@' + digest
      await cmdRun(
        ['docker', 'pull', '--platform', platform, imageByDigest],
        ANYDB_DIR,
        'docker pull by digest'
      )
      await smokeAnydb(imageByDigest)
      ghOutputAppend({ [arch]: digest })
    } else if (!skipDocker) {
      await smokeAnydb(localTag)
    }
  } finally {
    fixCacheOwnership()
  }
}

await main()
