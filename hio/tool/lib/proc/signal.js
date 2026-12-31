// Single-flight signal handling: stop every tracked child, run the registered
// cleanups, then exit with the shell's signal status.

import process, { exit } from 'node:process'
import { cleanTimeout } from './clean.js'
import { procKillAll } from './run.js'

// Exit status of a run interrupted by a signal, as seen by a POSIX shell.
const SIGNAL_EXIT = { SIGINT: 130, SIGTERM: 143, SIGHUP: 129 }

// A second signal reuses the cleanup already in progress instead of killing the
// child processes a second time. The returned getter lets the main flow defer
// its cleanup and exit to the handler, so the signal's exit code is never
// replaced by a plain failure exit.
export const sigTrap = (onClean, timeout_ms = 8000) => {
  let stopping = false,
    clean_promise = null
  const cleanOnce = () => {
    clean_promise ??= (async () => {
      await procKillAll()
      await cleanTimeout(onClean, timeout_ms)
    })()
    return clean_promise
  }
  for (const [sig, sig_code] of Object.entries(SIGNAL_EXIT)) {
    process.on(sig, async () => {
      stopping = true
      await cleanOnce()
      exit(sig_code)
    })
  }
  return () => stopping
}
