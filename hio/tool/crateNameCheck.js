#!/usr/bin/env -S bun
// Checks whether every workspace package name is still free on crates.io.
//
// A 404 means the name is available, a 200 means it is taken. The check runs
// before the first release because renaming after publication touches every
// path dependency and every document. Each name is retried, and a run that
// cannot reach the registry prints `unknown` instead of guessing.
//
// ```sh
// ./tool/crateNameCheck.js
// ./tool/crateNameCheck.js --json
// ```

import { exit, stderr } from 'node:process'
import { $ } from 'zx'
import { ROOT } from './lib/base/const.js'
import { cliPass } from './lib/cli/arg.js'

const USAGE =
    'usage: $0 [--json]\n\n' +
    'Check every workspace package name against crates.io.\n\n' +
    '  --json  print one JSON document instead of a table\n',
  ATTEMPT_MAX = 4,
  TIMEOUT_MS = 15000,
  USER_AGENT = 'hio-crate-name-check (https://atomgit.com/net3/hio)'

const [argv] = cliPass('tool/crateNameCheck.js', USAGE, (cli) =>
  cli.option('json', {
    type: 'boolean',
    default: false,
    describe: 'print one JSON document instead of a table'
  })
)

const meta = await $({
    cwd: ROOT
  })`cargo metadata --no-deps --format-version 1`.quiet(),
  name_li = JSON.parse(meta.stdout)
    .packages.map((pkg) => pkg.name)
    .sort()

const check = async (name) => {
  for (let attempt = 1; attempt <= ATTEMPT_MAX; ++attempt) {
    try {
      const res = await fetch(
        'https://crates.io/api/v1/crates/' + encodeURIComponent(name),
        {
          headers: { 'user-agent': USER_AGENT },
          signal: AbortSignal.timeout(TIMEOUT_MS)
        }
      )
      if (res.status === 404) return { name, status: 'free' }
      if (res.status === 200) return { name, status: 'taken' }
      if (attempt === ATTEMPT_MAX) {
        return { name, status: 'unknown', detail: 'HTTP ' + res.status }
      }
    } catch (err) {
      if (attempt === ATTEMPT_MAX) {
        return { name, status: 'unknown', detail: err.message }
      }
    }
    await Bun.sleep(attempt * 500)
  }
}

const row_li = []
for (const name of name_li) {
  const row = await check(name)
  row_li.push(row)
  if (!argv.json) {
    stderr.write(
      row.name.padEnd(16) +
        ' ' +
        row.status +
        (row.detail ? ' (' + row.detail + ')' : '') +
        '\n'
    )
  }
}

if (argv.json) {
  console.log(JSON.stringify({ row_li }, null, 2))
} else {
  const unknown = row_li.filter((row) => row.status === 'unknown')
  const taken = row_li.filter((row) => row.status === 'taken')
  stderr.write(
    '\n' +
      row_li.length +
      ' names: ' +
      taken.length +
      ' taken, ' +
      unknown.length +
      ' unknown\n'
  )
}
if (row_li.some((row) => row.status !== 'free')) exit(1)
