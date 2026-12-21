#!/usr/bin/env bun
import { builderContentTag, envLoad } from '../../ci/tool/lib/env.js'
import { ghOutputAppend } from './lib/gh.js'

const [{ map: envMap, targets: targetList }, contentTag] = await Promise.all([
  envLoad('ci'),
  builderContentTag()
])
const targets = targetList.map((item) => item.target)
const ref = (process.env.RELEASE_REF || '').trim()

if (!ref) {
  throw new Error('RELEASE_REF environment variable is required')
}
if (targets.length === 0) {
  throw new Error('No targets defined in ci/env/base.env')
}

const versionPart = ref.replace(/^[a-z]+-v/, '')

ghOutputAppend({
  ref,
  targets: JSON.stringify(targets),
  target_count: String(targets.length),
  builder_image: `${envMap.BUILDER_IMAGE_REPO}:${contentTag}`,
  builder_latest_image: envMap.BUILDER_IMAGE,
  builder_cache_image: envMap.BUILDER_CACHE_IMAGE,
  is_prerelease: String(versionPart.includes('-'))
})
