export const cleanupTick = async (now_ms, task_li, on_fail) => {
  const results = []
  for (const [idx, [clean]] of task_li.entries()) {
    try {
      results.push([0, await clean(now_ms)])
    } catch (err) {
      console.warn('Certificate cleanup request failed')
      try {
        await on_fail?.(idx, err)
      } catch {
        console.warn('Certificate cleanup failure report failed')
      }
      results.push([1])
    }
  }
  return results
}
