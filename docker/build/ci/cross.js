#!/usr/bin/env bun
// CI entry point for cross-platform macOS and Windows MSVC .tar.xz release builds.

import { join } from 'node:path'
import { ANYDB_DIR } from '../lib/cmd.js'
import { CROSS_TARGETS, buildCross } from '../lib/cross.js'
import { ensureWorkerdCheckout, fixCacheOwnership } from './gh.js'

const resolveVersion = () => {
  if (process.env.RELEASE_VERSION) return process.env.RELEASE_VERSION.trim()
  const ref = (process.env.RELEASE_REF || '').trim()
  if (ref.startsWith('v')) return ref.slice(1)
  return '0.1.0'
}

const main = async () => {
  const target = Bun.argv[2] || ''
  if (!CROSS_TARGETS.includes(target)) {
    throw new Error(
      'Unsupported cross target "' +
        target +
        '"; expected one of: ' +
        CROSS_TARGETS.join(', ')
    )
  }

  try {
    ensureWorkerdCheckout()
    await buildCross({
      sourceDir: ANYDB_DIR,
      target,
      envMode: 'ci',
      ghaCache: true,
      outDir: join(ANYDB_DIR, 'dist'),
      version: resolveVersion()
    })
  } finally {
    fixCacheOwnership()
  }
}

await main()
