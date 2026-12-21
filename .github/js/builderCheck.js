#!/usr/bin/env bun
import { builderContentTag, envLoad } from '../../ci/tool/lib/env.js'
import { capture, ghEnvAppend, ghOutputAppend } from './lib/gh.js'

const BUILD_ARG_KEYS = [
  'BASE_IMAGE',
  'RUST_NIGHTLY',
  'ZIG_VERSION',
  'CARGO_ZIGBUILD_VERSION',
  'CARGO_XWIN_VERSION',
  'APPLE_CODESIGN_VERSION',
  'MACOS_SDK_VERSION',
  'XWIN_ARCH',
  'TARGETS'
]

const [{ map: envMap }, contentTag] = await Promise.all([
  envLoad('ci'),
  builderContentTag()
])

const contentImage = `${envMap.BUILDER_IMAGE_REPO}:${contentTag}`
const dateTag = new Date().toISOString().slice(0, 10).replaceAll('-', '')
const pairs = {
  DATE_TAG: dateTag,
  BUILDER_IMAGE: envMap.BUILDER_IMAGE,
  BUILDER_CONTENT_IMAGE: contentImage,
  BUILDER_DATED_IMAGE: `${envMap.BUILDER_IMAGE_REPO}:${dateTag}`,
  BUILDER_CACHE_IMAGE: envMap.BUILDER_CACHE_IMAGE
}
for (const key of BUILD_ARG_KEYS) {
  pairs[key] = envMap[key] || ''
}
ghEnvAppend(pairs)

const probe = capture(['docker', 'manifest', 'inspect', contentImage])
const exists = probe.code === 0
console.log(
  exists
    ? `Builder image ready: ${contentImage}`
    : `Builder image missing: ${contentImage}`
)
ghOutputAppend({ exists: String(exists) })
