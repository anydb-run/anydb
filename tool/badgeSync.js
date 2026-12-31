#!/usr/bin/env -S bun
import { realpathSync } from 'node:fs'
import { basename, resolve } from 'node:path'
import { readmeSync, SYNC_TOTAL, SYNC_UPDATED } from './readme.js'

const targetDir = resolve(Bun.argv[2] ?? '.'),
  repoName = Bun.argv[3],
  res = readmeSync(targetDir, repoName)

console.log(
  `${repoName || basename(realpathSync(targetDir))}: scanned ${res[SYNC_TOTAL]} README.mdt, updated ${res[SYNC_UPDATED]}`
)
