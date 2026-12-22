// Numeric error codes and structured error construction for the PG client.

export const ERR_PROTOCOL = 1,
  ERR_AUTH = 2,
  ERR_SOCKET = 3,
  ERR_CLOSED = 4,
  ERR_TYPE = 5,
  ERR_PG = 6,
  ERR_CONFIG = 7,
  ERR_LIMIT = 8,
  ERR_TLS = 9

export const pgErr = (code, message, field_li = []) => {
  const err = new Error(message)
  err.code = code
  for (let i = 0; i < field_li.length; ++i) {
    const [key, val] = field_li[i]
    if (val !== undefined && val !== null) err[key] = val
  }
  return err
}
