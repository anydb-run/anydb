import { PUSH_MAX } from './constant.js'

export const pushTick = async (rows, push_fn, finish, min, lease) => {
  if (!rows?.length) return []
  const results = []
  for (const row of rows.slice(0, PUSH_MAX)) {
    const [job_id, , kind, endpoint, domain, crt_pem, key] = row
    try {
      await push_fn(kind, endpoint, domain, crt_pem, key)
      results.push([String(job_id), 0])
    } catch {
      results.push([String(job_id), 1])
    }
  }
  if (finish) await finish(min, lease, results)
  return results
}
