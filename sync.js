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

const main = async () => {
  const repo_li = process.argv.slice(2).filter((arg) => !arg.startsWith('-'))
  try {
    await syncAll(repo_li.length > 0 ? repo_li : null)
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
