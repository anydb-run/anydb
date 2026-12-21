#!/usr/bin/env bun
import { createHash } from 'node:crypto'
import { join } from 'node:path'
import { DIST_DIR, envLoad } from '../../ci/tool/lib/env.js'

const { targets } = await envLoad('ci')
const expected = Number(process.env.EXPECTED_COUNT || targets.length)

const glob = new Bun.Glob('*.tar.zst')
const names = []
for await (const name of glob.scan({ cwd: DIST_DIR })) {
  names.push(name)
}
names.sort()

if (names.length !== expected) {
  throw new Error(
    `Expected ${expected} archives in ${DIST_DIR}, found ${names.length}: [${names.join(', ')}]`
  )
}

const lines = await Promise.all(
  names.map(async (name) => {
    const buf = await Bun.file(join(DIST_DIR, name)).arrayBuffer()
    const digest = createHash('sha256')
      .update(new Uint8Array(buf))
      .digest('hex')
    return `${digest}  ${name}`
  })
)

const content = `${lines.join('\n')}\n`
await Bun.write(join(DIST_DIR, 'SHA256SUMS.txt'), content)
process.stdout.write(content)
