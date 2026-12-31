// Cleanup registry: the running scripts register their scratch directories
// here, so both the normal exit path and the signal handler drain one list.

const clean_li = []

export const cleanTry = async (fn) => {
    try {
      await fn()
    } catch {
      // Cleanup is best effort: a failure must not mask the test result, and a
      // signal handler must still reach its exit.
    }
  },
  cleanTimeout = async (onClean, timeout_ms) => {
    let timer
    const clean = cleanTry(onClean),
      timeout = new Promise((res) => {
        timer = setTimeout(res, timeout_ms)
      })
    try {
      await Promise.race([clean, timeout])
    } finally {
      clearTimeout(timer)
    }
  },
  cleanAdd = (fn) => clean_li.push(fn),
  cleanDel = (fn) => {
    const at = clean_li.indexOf(fn)
    if (at !== -1) clean_li.splice(at, 1)
  },
  cleanAll = () => Promise.all(clean_li.splice(0).map(cleanTry))
