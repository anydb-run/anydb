// Child-process lifecycle helpers. A long-running child is tracked here so a
// signal can stop the whole in-flight run instead of waiting for a test binary
// that never ends.

import { exit, stderr } from 'node:process'
import { which } from 'zx'
import { ERR_EXEC } from '../base/const.js'

const PROC_KILL_WAIT_MS = 200,
  proc_set = new Set(),
  // `proc.kill()` throws synchronously when the child never started or has
  // already settled, and returns a promise otherwise, so both are absorbed.
  killSafe = async (proc, sig) => {
    try {
      if (proc.isRunning() && proc.pid) await proc.kill(sig)
    } catch {
      // The child settled between the check and the kill; nothing left to stop.
    }
  }

export const procKillAll = async () => {
    const proc_li = [...proc_set].filter((proc) => proc.isRunning())
    if (proc_li.length === 0) return
    await Promise.allSettled(proc_li.map((proc) => killSafe(proc, 'SIGTERM')))
    // Wait for the children to settle, but never longer than the grace period:
    // a test binary that ignores SIGTERM must not hold the exit open.
    let timer
    try {
      await Promise.race([
        Promise.allSettled(proc_li),
        new Promise((res) => {
          timer = setTimeout(res, PROC_KILL_WAIT_MS)
        })
      ])
    } finally {
      clearTimeout(timer)
    }
    const alive_li = proc_li.filter((proc) => proc.isRunning())
    if (alive_li.length !== 0) {
      await Promise.allSettled(
        alive_li.map((proc) => killSafe(proc, 'SIGKILL'))
      )
    }
  },
  binCheck = async (cmd_li) => {
    const found_li = await Promise.all(
        cmd_li.map((cmd) => which(cmd, { nothrow: true }))
      ),
      miss_li = cmd_li.filter((_, i) => !found_li[i])
    if (miss_li.length !== 0) {
      stderr.write(
        'error: missing required command: ' + miss_li.join(' ') + '\n'
      )
      exit(ERR_EXEC)
    }
  },
  // Track a long-running child so `sigTrap` can stop it; a settled child is
  // removed immediately and never killed twice.
  procRun = async (promise) => {
    proc_set.add(promise)
    try {
      return await promise
    } finally {
      proc_set.delete(promise)
    }
  }
