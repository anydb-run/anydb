export const alertTick = async (rows, send_fn, finish, min, lease) => {
  if (!rows?.length) return []
  const results = []
  for (const row of rows) {
    const [id, module, biz_key, err_code, err_msg, retry, occurred_ts] = row
    try {
      await send_fn(id, module, biz_key, err_code, err_msg, retry, occurred_ts)
      results.push([String(id), 0])
    } catch {
      results.push([String(id), 1])
    }
  }
  if (finish) await finish(min, lease, results)
  return results
}
