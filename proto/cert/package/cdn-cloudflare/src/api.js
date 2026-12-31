const CF_API_BASE = 'https://api.cloudflare.com/client/v4'

export default async (
  token,
  path,
  method = 'GET',
  body,
  fetch_impl = fetch,
  signal
) => {
  const headers = Array.isArray(token)
      ? { 'X-Auth-Email': token[0], 'X-Auth-Key': token[1] }
      : { Authorization: 'Bearer ' + token },
    init = {
      method,
      headers,
      redirect: 'manual',
      signal: signal ?? AbortSignal.timeout(15000)
    }
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json'
    init.body = JSON.stringify(body)
  }
  const res = await fetch_impl(CF_API_BASE + path, init),
    data = await res.json().catch(() => null)
  if (!res.ok || !data?.success) {
    const errors = Array.isArray(data?.errors) ? data.errors : [],
      detail = errors
        .map((item) => item.code)
        .filter(Number.isInteger)
        .join('; '),
      err = Error(
        'Cloudflare API ' +
          method +
          ' failed (' +
          res.status +
          '): ' +
          (detail || 'Invalid API response')
      )
    err.status = res.status
    err.apiCode = errors[0]?.code
    err.accessDenied =
      res.status === 403 &&
      errors.some(
        ({ code, message }) =>
          code === 10000 || message === 'request is not authorized'
      )
    throw err
  }
  return data.result
}
