#!/usr/bin/env bun
import { builderContentTag, envLoad } from '../../ci/tool/lib/env.js'
import { capture, ghEnvAppend, ghOutputAppend, run } from './lib/gh.js'

const ENV_EXPORT_KEYS = [
  'BASE_IMAGE',
  'RUST_NIGHTLY',
  'ZIG_VERSION',
  'CARGO_ZIGBUILD_VERSION',
  'CARGO_XWIN_VERSION',
  'APPLE_CODESIGN_VERSION',
  'MACOS_SDK_VERSION',
  'XWIN_ARCH',
  'TARGETS',
  'BUILDER_IMAGE',
  'BUILDER_CACHE_IMAGE'
]

await run(['bun', './ci/tool/bump.js'])

const status = capture([
  'git',
  'status',
  '--porcelain',
  'ci/env/base.env',
  '.github/workflows/'
])
if (status.code !== 0) {
  throw new Error(`git status failed: ${status.stderr}`)
}
const changed = status.stdout.length > 0
ghOutputAppend({ changed: String(changed) })

if (changed) {
  const diffStat = capture([
    'git',
    'diff',
    '--stat',
    'ci/env/base.env',
    '.github/workflows/'
  ])
  if (diffStat.stdout) console.log(diffStat.stdout)
}

const [{ map: envMap }, contentTag] = await Promise.all([
  envLoad('ci'),
  builderContentTag()
])
const dateTag = new Date().toISOString().slice(0, 10).replaceAll('-', '')
const pairs = {
  DATE_TAG: dateTag,
  BUILDER_CONTENT_IMAGE: `${envMap.BUILDER_IMAGE_REPO}:${contentTag}`,
  BUILDER_DATED_IMAGE: `${envMap.BUILDER_IMAGE_REPO}:${dateTag}`
}
for (const key of ENV_EXPORT_KEYS) {
  pairs[key] = envMap[key] || ''
}
ghEnvAppend(pairs)
