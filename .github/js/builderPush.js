#!/usr/bin/env bun
import { run } from './lib/gh.js'

const builderImage = (process.env.BUILDER_IMAGE || '').trim()
const contentImage = (process.env.BUILDER_CONTENT_IMAGE || '').trim()
const dateTag = (process.env.DATE_TAG || '').trim()
const smokeImage = (process.env.SMOKE_IMAGE || 'anydb-builder:smoke').trim()

if (!builderImage || !dateTag) {
  throw new Error('BUILDER_IMAGE and DATE_TAG are required')
}

const colon = builderImage.lastIndexOf(':')
const imageRepo = colon >= 0 ? builderImage.slice(0, colon) : builderImage
const targets = [builderImage, `${imageRepo}:${dateTag}`]
if (contentImage) targets.push(contentImage)

for (const target of targets) {
  await run(['docker', 'tag', smokeImage, target])
  await run(['docker', 'push', target])
}
