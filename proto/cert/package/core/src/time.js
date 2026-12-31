export const MIN_PER_DAY = 1440,
  nowMin = (now_ms = Date.now()) => Math.floor(now_ms / 60000),
  renewAt = (start, expiry) => {
    const lead = Math.ceil((expiry - start) / 10)
    return expiry - Math.min(10 * MIN_PER_DAY, Math.max(MIN_PER_DAY, lead))
  }
