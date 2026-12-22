#!/usr/bin/env bun
// Public sync entry: pulls every public repository of the anydb project into
// the layout this repository expects. Pull-only by design: it never commits and
// never pushes, so a contributor without write access can run it safely.
//
// Usage: ./sync.js [repo ...]
//   A name may be a local directory (kv, hio/core, db/pg), a remote repository
//   name (anydb-kv, hio-core), a directory prefix (alg, hio, proto) or an
//   unambiguous short name (hash, rel, s3).
import { ERR_SYNC_FAIL, syncAll } from './tool/lib/sync.js'

const arg_li = process.argv.slice(2),
  conc_idx = arg_li.indexOf('--concurrency'),
  conc_n = conc_idx >= 0 ? Number.parseInt(arg_li[conc_idx + 1], 10) || 0 : 0

const main = async () => {
  const repo_li = arg_li.filter(
    (arg, idx) => !arg.startsWith('-') && arg_li[idx - 1] !== '--concurrency'
  )
  try {
    await syncAll(
      repo_li.length > 0 ? repo_li : null,
      undefined,
      undefined,
      conc_n > 0 ? { concurrency: conc_n } : undefined
    )
  } catch (err) {
    if (Array.isArray(err) && err[0] === ERR_SYNC_FAIL) {
      for (const [repo, reason] of err[1]) {
        console.error('sync fail (' + repo + '): ' + String(reason))
      }
    } else {
      console.error(String(err))
    }
    process.exit(1)
  }
}

await main()
