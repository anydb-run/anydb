// workerd and Hyperdrive socket adapter backed by cloudflare:sockets.

import { connect as cfConnect } from 'cloudflare:sockets'

import { ERR_SOCKET, ERR_TLS, pgErr } from './pgErr.js'
import { optGet } from './pgUtil.js'
import { SOCK_OPT_HOST, SOCK_OPT_PORT, SOCK_OPT_TLS } from './sockIo.js'

const socketBind = (socket) => {
  let reader = socket.readable.getReader(),
    writer = socket.writable.getWriter(),
    last = socket
  const read = async () => {
    const { value, done } = await reader.read()
    return done ? new Uint8Array(0) : value
  }
  const write = async (bytes) => {
    try {
      await writer.write(bytes)
    } catch (err) {
      throw pgErr(ERR_SOCKET, 'socket write failed: ' + String(err))
    }
  }
  const end = async () => {
    await writer.close()
  }
  const close = async () => {
    try {
      await reader.cancel()
    } catch {}
    try {
      await writer.abort()
    } catch {}
  }
  const startTls = async () => {
    if (typeof last.startTls !== 'function')
      throw pgErr(ERR_TLS, 'STARTTLS is not supported by this socket')
    last = await last.startTls()
    reader = last.readable.getReader()
    writer = last.writable.getWriter()
  }
  return [read, write, end, close, startTls]
}

export const sockCfConnect = async (opt_li) => {
  const host = optGet(opt_li, SOCK_OPT_HOST, '127.0.0.1'),
    port = optGet(opt_li, SOCK_OPT_PORT, 5432),
    use_tls = Boolean(optGet(opt_li, SOCK_OPT_TLS, false)),
    socket = cfConnect(
      { hostname: host, port },
      { secureTransport: use_tls ? 'on' : 'starttls' }
    )
  try {
    await socket.opened
  } catch (err) {
    throw pgErr(ERR_SOCKET, 'socket connect failed: ' + String(err))
  }
  return socketBind(socket)
}
