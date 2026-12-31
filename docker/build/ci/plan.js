#!/usr/bin/env bun
// Compute validated release metadata and outputs for the GitHub Actions release workflow.

import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import {
  ANYDB_DIR,
  CMD_CODE,
  CMD_ERR,
  CMD_OUT,
  cmdCapture
} from '../lib/cmd.js'
import { CROSS_TARGETS } from '../lib/cross.js'
import { archiveNameFor, archiveNameForTarget } from '../lib/pack.js'
import { ghOutputAppend, parseBool } from './gh.js'

export const RELEASE_TAG_RE = /^v(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)$/
const SHA_RE = /^[0-9a-f]{40}$/
const WORKERD_KEY = 'worker/workerd'

export const LINUX_ARCHIVES = [
  archiveNameFor('linux', 'aarch64'),
  archiveNameFor('linux', 'x86_64')
]

export const readWorkerdSha = (
  releaseFile = join(ANYDB_DIR, 'conf/release.json')
) => {
  const data = JSON.parse(readFileSync(releaseFile, 'utf8'))
  const entry = Array.isArray(data)
    ? data.find((item) => Array.isArray(item) && item[0] === WORKERD_KEY)
    : null
  const sha = entry?.[1] || ''
  if (!SHA_RE.test(sha)) {
    throw new Error(
      'Invalid or missing ' + WORKERD_KEY + ' SHA in ' + releaseFile
    )
  }
  return sha
}

const readHeadRevision = () => {
  const res = cmdCapture(['git', 'rev-parse', 'HEAD'], ANYDB_DIR)
  if (res[CMD_CODE] !== 0) {
    throw new Error('Failed to read git HEAD revision: ' + res[CMD_ERR].trim())
  }
  const sha = res[CMD_OUT].trim()
  if (!SHA_RE.test(sha)) {
    throw new Error('Invalid git HEAD revision: ' + sha)
  }
  return sha
}

export const computeReleasePlan = ({
  ref,
  revision = '',
  skipDocker = false,
  skipCross = false,
  exportOnly = false,
  workerdSha = ''
}) => {
  const cleanRef = (ref || '').trim()
  const match = RELEASE_TAG_RE.exec(cleanRef)
  if (!match) {
    throw new Error(
      'Invalid release tag "' +
        cleanRef +
        '". Expected format vX.Y.Z (optional -prerelease).'
    )
  }
  const resolvedWorkerdSha = workerdSha || readWorkerdSha()
  if (!SHA_RE.test(resolvedWorkerdSha)) {
    throw new Error('Invalid workerd SHA: ' + resolvedWorkerdSha)
  }

  const version = match[1]
  const skipDockerFlag = parseBool(skipDocker)
  const skipCrossFlag = parseBool(skipCross)
  const exportOnlyFlag = parseBool(exportOnly)
  const crossTargets = skipCrossFlag ? [] : [...CROSS_TARGETS]
  const expectedArchives = (
    skipCrossFlag
      ? [...LINUX_ARCHIVES]
      : [...LINUX_ARCHIVES, ...CROSS_TARGETS.map(archiveNameForTarget)]
  ).sort()

  return {
    ref: cleanRef,
    version,
    revision: revision ? revision.trim() : '',
    workerd_sha: resolvedWorkerdSha,
    is_prerelease: version.includes('-'),
    cross_targets: crossTargets,
    skip_docker: skipDockerFlag,
    skip_cross: skipCrossFlag,
    export_only: exportOnlyFlag,
    push_docker: !skipDockerFlag && !exportOnlyFlag,
    expected_archives: expectedArchives
  }
}

if (import.meta.main) {
  const ref = process.env.RELEASE_REF || process.env.GITHUB_REF_NAME || ''
  const plan = computeReleasePlan({
    ref,
    revision: readHeadRevision(),
    skipDocker: process.env.SKIP_DOCKER,
    skipCross: process.env.SKIP_CROSS,
    exportOnly: process.env.EXPORT_ONLY
  })
  ghOutputAppend({
    ref: plan.ref,
    version: plan.version,
    revision: plan.revision,
    workerd_sha: plan.workerd_sha,
    is_prerelease: String(plan.is_prerelease),
    cross_targets: JSON.stringify(plan.cross_targets),
    skip_docker: String(plan.skip_docker),
    skip_cross: String(plan.skip_cross),
    export_only: String(plan.export_only)
  })
}
