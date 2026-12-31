#!/usr/bin/env bun
// CI entry point to merge Docker Hub multi-arch manifest, sync README, and write SHA256SUMS.txt.

import { join } from 'node:path'
import {
  ANYDB_DIR,
  CMD_CODE,
  CMD_ERR,
  CMD_OUT,
  cmdCapture,
  cmdRun
} from '../lib/cmd.js'
import { CROSS_TARGETS } from '../lib/cross.js'
import { syncDockerHubReadme } from '../lib/dockerHubReadme.js'
import { archiveNameForTarget, writeChecksums } from '../lib/pack.js'
import { parseBool } from './gh.js'
import { LINUX_ARCHIVES } from './plan.js'

const DIGEST_RE = /^sha256:[a-f0-9]{64}$/
const NAMESPACE_RE = /^[a-z0-9][a-z0-9_-]+$/

const inspectManifest = (ref) => {
  const res = cmdCapture(
    [
      'docker',
      'buildx',
      'imagetools',
      'inspect',
      ref,
      '--format',
      '{{json .Manifest}}'
    ],
    ANYDB_DIR
  )
  if (res[CMD_CODE] !== 0) {
    throw new Error(
      'Failed to inspect manifest for ' + ref + ': ' + res[CMD_ERR].trim()
    )
  }
  const manifest = JSON.parse(res[CMD_OUT])
  const arches = new Set(
    (manifest.manifests || [])
      .filter((entry) => entry?.platform?.os === 'linux')
      .map((entry) => entry.platform.architecture)
  )
  if (!arches.has('amd64') || !arches.has('arm64')) {
    throw new Error(
      'Manifest ' + ref + ' does not cover both linux/amd64 and linux/arm64'
    )
  }
  if (!DIGEST_RE.test(manifest.digest || '')) {
    throw new Error('Manifest ' + ref + ' is missing a valid digest')
  }
  return manifest.digest
}

const main = async () => {
  const skipDocker = parseBool(process.env.SKIP_DOCKER)
  const exportOnly = parseBool(process.env.EXPORT_ONLY)
  const skipCross = parseBool(process.env.SKIP_CROSS)
  const isPrerelease = parseBool(process.env.IS_PRERELEASE)
  const version = (
    process.env.RELEASE_VERSION ||
    (process.env.RELEASE_REF || '').trim().replace(/^v/, '')
  ).trim()

  if (!skipDocker && !exportOnly) {
    const namespace = (process.env.DOCKERHUB_NAMESPACE || 'anydb').trim()
    if (!NAMESPACE_RE.test(namespace)) {
      throw new Error('Invalid DOCKERHUB_NAMESPACE: ' + namespace)
    }
    if (!version) {
      throw new Error(
        'RELEASE_VERSION (or RELEASE_REF) is required for Docker Hub publish'
      )
    }
    const amd64 = (process.env.AMD64 || '').trim()
    const arm64 = (process.env.ARM64 || '').trim()
    if (!DIGEST_RE.test(amd64) || !DIGEST_RE.test(arm64)) {
      throw new Error('Missing or invalid AMD64/ARM64 image digests')
    }

    const repo = namespace + '/anydb'
    const versionTag = repo + ':' + version
    const latestTag = repo + ':latest'
    const tagArgs = ['-t', versionTag]
    if (!isPrerelease) tagArgs.push('-t', latestTag)

    await cmdRun(
      [
        'docker',
        'buildx',
        'imagetools',
        'create',
        ...tagArgs,
        repo + '@' + amd64,
        repo + '@' + arm64
      ],
      ANYDB_DIR,
      'docker buildx imagetools create'
    )

    const versionDigest = inspectManifest(versionTag)
    if (!isPrerelease) {
      const latestDigest = inspectManifest(latestTag)
      if (latestDigest !== versionDigest) {
        throw new Error(
          'Multi-arch digest mismatch between ' +
            versionTag +
            ' and ' +
            latestTag
        )
      }
    }

    await syncDockerHubReadme({
      namespace,
      image: 'anydb',
      username: process.env.DOCKERHUB_USERNAME || '',
      token: process.env.DOCKERHUB_TOKEN || ''
    })
  }

  const expectedArchives = skipCross
    ? [...LINUX_ARCHIVES]
    : [...LINUX_ARCHIVES, ...CROSS_TARGETS.map(archiveNameForTarget)]
  writeChecksums(join(ANYDB_DIR, 'dist'), expectedArchives)
}

await main()
