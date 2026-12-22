#!/usr/bin/env bun
// Public sync entry: pulls every public repository of the anydb project into
// the layout this repository expects. Pull-only by design: it never commits and
// never pushes, so a contributor without write access can run it safely.
// Run it without arguments.
import { ERR_SYNC_FAIL, syncAll } from './tool/lib/sync.js'

const main = async () => {
  try {
    await syncAll(null)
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
