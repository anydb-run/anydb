// Node and Bun TCP/TLS socket adapter with STARTTLS upgrade.

import { connect as netConnect, isIP } from 'node:net'
import { connect as tlsConnect } from 'node:tls'

import { ERR_SOCKET, ERR_TLS, pgErr } from './pgErr.js'
import { optGet } from './pgUtil.js'
import {
  SOCK_OPT_CA,
  SOCK_OPT_HOST,
  SOCK_OPT_INSECURE,
  SOCK_OPT_PORT,
  SOCK_OPT_SERVER_NAME,
  SOCK_OPT_TLS
} from './sockIo.js'

const waitEvent = (emitter, ok_event, err_event) =>
  new Promise((resolve, reject) => {
    const on_ok = () => {
      emitter.off(err_event, on_err)
      resolve()
    }
    const on_err = (err) => {
      emitter.off(ok_event, on_ok)
      reject(pgErr(ERR_SOCKET, 'socket connect failed: ' + err.message))
    }
    emitter.once(ok_event, on_ok)
    emitter.once(err_event, on_err)
  })

export const sockNodeConnect = async (opt_li) => {
  const host = optGet(opt_li, SOCK_OPT_HOST, '127.0.0.1'),
    port = optGet(opt_li, SOCK_OPT_PORT, 5432),
    use_tls = Boolean(optGet(opt_li, SOCK_OPT_TLS, false)),
    server_name = optGet(opt_li, SOCK_OPT_SERVER_NAME, host),
    insecure = Boolean(optGet(opt_li, SOCK_OPT_INSECURE, false)),
    ca = optGet(opt_li, SOCK_OPT_CA, undefined),
    data_li = [],
    waiter_li = []
  let current = null,
    closed = false,
    ended = false,
    read_err = null

  const on_data = (chunk) => {
    const bytes = new Uint8Array(
      chunk.buffer,
      chunk.byteOffset,
      chunk.byteLength
    ).slice()
    if (waiter_li.length > 0) {
      const [resolve] = waiter_li.shift()
      resolve(bytes)
    } else {
      data_li.push(bytes)
    }
  }
  const finishAll = () => {
    ended = true
    while (waiter_li.length > 0) {
      const [resolve] = waiter_li.shift()
      resolve(new Uint8Array(0))
    }
  }
  const on_end = () => {
    if (data_li.length === 0) finishAll()
    else data_li.push(null)
  }
  const on_close = () => {
    if (data_li.length === 0) finishAll()
    else data_li.push(null)
  }
  const on_error = (err) => {
    read_err = pgErr(ERR_SOCKET, 'socket error: ' + err.message)
    while (waiter_li.length > 0) {
      const [, reject] = waiter_li.shift()
      reject(read_err)
    }
  }
  const bind = (sock) => {
    current = sock
    sock.on('data', on_data)
    sock.on('end', on_end)
    sock.on('close', on_close)
    sock.on('error', on_error)
  }
  const unbind = (sock) => {
    sock.off('data', on_data)
    sock.off('end', on_end)
    sock.off('close', on_close)
    sock.off('error', on_error)
  }

  if (use_tls) {
    const opt = {
      host,
      port,
      rejectUnauthorized: !insecure
    }
    if (!isIP(server_name)) opt.servername = server_name
    if (ca !== undefined) opt.ca = ca
    const sock = tlsConnect(opt)
    await waitEvent(sock, 'secureConnect', 'error')
    bind(sock)
  } else {
    const sock = netConnect({ host, port })
    await waitEvent(sock, 'connect', 'error')
    bind(sock)
  }

  const read = () => {
    if (data_li.length > 0) {
      const item = data_li.shift()
      return Promise.resolve(item === null ? new Uint8Array(0) : item)
    }
    if (read_err) return Promise.reject(read_err)
    if (ended) return Promise.resolve(new Uint8Array(0))
    return new Promise((resolve, reject) => {
      waiter_li.push([resolve, reject])
    })
  }

  const write = (bytes) => {
    if (!current || current.destroyed) {
      return Promise.reject(pgErr(ERR_SOCKET, 'socket is closed'))
    }
    const data = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes)
    return new Promise((resolve, reject) => {
      current.write(data, (err) => {
        if (err)
          reject(pgErr(ERR_SOCKET, 'socket write failed: ' + err.message))
        else resolve()
      })
    })
  }

  const end = () => {
    if (!current || current.destroyed) return Promise.resolve()
    return new Promise((resolve) => {
      current.end(() => resolve())
    })
  }

  const close = () => {
    if (closed) return Promise.resolve()
    closed = true
    if (current && !current.destroyed) current.destroy()
    finishAll()
    return Promise.resolve()
  }

  const startTls = async (tls_server_name) => {
    if (!current || use_tls)
      throw pgErr(ERR_TLS, 'STARTTLS not available on this socket')
    const plain = current
    unbind(plain)
    const name = tls_server_name || server_name,
      opt = {
        socket: plain,
        rejectUnauthorized: !insecure
      }
    if (isIP(name)) opt.host = name
    else opt.servername = name
    if (ca !== undefined) opt.ca = ca
    const sock = tlsConnect(opt)
    await waitEvent(sock, 'secureConnect', 'error')
    bind(sock)
  }

  return [read, write, end, close, startTls]
}
