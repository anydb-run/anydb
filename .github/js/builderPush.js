#!/usr/bin/env bun
import { run } from './lib/gh.js'

const builderImage = (process.env.BUILDER_IMAGE || '').trim()
const dateTag = (process.env.DATE_TAG || '').trim()
const smokeImage = (process.env.SMOKE_IMAGE || 'anydb-builder:smoke').trim()

if (!builderImage || !dateTag) {
  throw new Error('BUILDER_IMAGE and DATE_TAG are required')
}

const colon = builderImage.lastIndexOf(':')
const imageRepo = colon >= 0 ? builderImage.slice(0, colon) : builderImage
const datedImage = `${imageRepo}:${dateTag}`

await run(['docker', 'tag', smokeImage, builderImage])
await run(['docker', 'tag', smokeImage, datedImage])
await run(['docker', 'push', builderImage])
await run(['docker', 'push', datedImage])
