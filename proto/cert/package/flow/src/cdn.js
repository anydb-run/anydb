const NO_CERT = 2,
  FAILED = 4

export const cdnTick = async (now_ms, min, lease, rows, targets, finish) => {
  if (!rows?.length) return []
  const results = await Promise.all(
    rows.map(async ([id, cdn_id, crt, key]) => {
      try {
        if (!crt || !key) throw Error('Missing certificate')
        const target = targets.get(String(cdn_id))
        if (!target) throw Error('Missing CDN target')
        const [domain, sync] = target
        await sync(domain, crt, key, now_ms)
        return [String(id), 0]
      } catch {
        console.error('CDN retry cdn_job=' + id)
        return [String(id), !crt || !key ? NO_CERT : FAILED]
      }
    })
  )
  await finish(min, lease, results)
  return results
}
