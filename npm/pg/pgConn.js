// Minimal zero-dependency PostgreSQL v3 connection driver used by D1 wrappers.

import {
  AUTH_CLEARTEXT,
  AUTH_MD5,
  AUTH_OK,
  AUTH_SASL,
  AUTH_SASL_CONTINUE,
  AUTH_SASL_FINAL,
  DESCRIBE_PORTAL,
  MSG_AUTHENTICATION,
  MSG_BACKEND_KEY_DATA,
  MSG_BIND_COMPLETE,
  MSG_CLOSE_COMPLETE,
  MSG_COMMAND_COMPLETE,
  MSG_DATA_ROW,
  MSG_EMPTY_QUERY_RESPONSE,
  MSG_ERROR_RESPONSE,
  MSG_NO_DATA,
  MSG_NOTICE_RESPONSE,
  MSG_PARAMETER_STATUS,
  MSG_PARSE_COMPLETE,
  MSG_READY_FOR_QUERY,
  MSG_ROW_DESCRIPTION,
  authDecode,
  bindEncode,
  commandCompleteDecode,
  dataRowDecode,
  describeEncode,
  errorFieldDecode,
  errorFieldMap,
  executeEncode,
  frameExtract,
  parseEncode,
  passwordEncode,
  queryEncode,
  readyForQueryDecode,
  rowDescriptionDecode,
  saslInitialEncode,
  saslResponseEncode,
  sslRequestEncode,
  startupEncode,
  syncEncode,
  terminateEncode
} from './pgWire.js'
import {
  cleartextPasswordGet,
  md5PasswordCreate,
  scramContinue,
  scramFirstCreate,
  scramNonceCreate,
  scramVerify
} from './pgAuth.js'
import { paramEncode, rowDecode } from './pgType.js'
import {
  ERR_AUTH,
  ERR_CLOSED,
  ERR_CONFIG,
  ERR_PG,
  ERR_PROTOCOL,
  ERR_TLS,
  pgErr
} from './pgErr.js'
import { byteConcat, optGet, utf8Dec } from './pgUtil.js'
import {
  SOCK_CLOSE,
  SOCK_END,
  SOCK_OPT_CA,
  SOCK_OPT_HOST,
  SOCK_OPT_INSECURE,
  SOCK_OPT_PORT,
  SOCK_OPT_SERVER_NAME,
  SOCK_OPT_TLS,
  SOCK_READ,
  SOCK_START_TLS,
  SOCK_WRITE
} from './sockIo.js'

export const PG_OPT_HOST = 1,
  PG_OPT_PORT = 2,
  PG_OPT_USER = 3,
  PG_OPT_PASSWORD = 4,
  PG_OPT_DATABASE = 5,
  PG_OPT_SSL = 6,
  PG_OPT_TLS = 7,
  PG_OPT_APPLICATION = 8,
  PG_OPT_CA = 9,
  PG_OPT_INSECURE = 10,
  PG_OPT_SOCKET = 11,
  SSL_DISABLE = 0,
  SSL_PREFER = 1,
  SSL_REQUIRE = 2,
  CONN_EXTENDED = 0,
  CONN_SIMPLE = 1,
  CONN_BATCH = 2,
  CONN_CLOSE = 3

const errorFromBody = (body) => {
  const field_li = errorFieldMap(errorFieldDecode(body)),
    extra_li = []
  let message = 'postgres error'
  for (let i = 0; i < field_li.length; ++i) {
    const [key, val] = field_li[i]
    if (key === 'message') message = val
    else extra_li.push([key, val])
  }
  return pgErr(ERR_PG, message, extra_li)
}

export const pgConnOpen = async (connect_fn, opt_li) => {
  const user = optGet(opt_li, PG_OPT_USER, 'postgres'),
    password = optGet(opt_li, PG_OPT_PASSWORD, ''),
    database = optGet(opt_li, PG_OPT_DATABASE, user),
    host = optGet(opt_li, PG_OPT_HOST, '127.0.0.1'),
    port = optGet(opt_li, PG_OPT_PORT, 5432),
    ssl_mode = optGet(opt_li, PG_OPT_SSL, SSL_DISABLE),
    use_tls = Boolean(optGet(opt_li, PG_OPT_TLS, false)),
    application = optGet(opt_li, PG_OPT_APPLICATION, ''),
    ca = optGet(opt_li, PG_OPT_CA, undefined),
    insecure = Boolean(optGet(opt_li, PG_OPT_INSECURE, false)),
    injected_sock = optGet(opt_li, PG_OPT_SOCKET, null),
    sock_opt_li = [
      [SOCK_OPT_HOST, host],
      [SOCK_OPT_PORT, port],
      [SOCK_OPT_TLS, use_tls],
      [SOCK_OPT_SERVER_NAME, host],
      [SOCK_OPT_INSECURE, insecure]
    ]
  if (ca !== undefined) sock_opt_li.push([SOCK_OPT_CA, ca])
  if (!injected_sock && typeof connect_fn !== 'function')
    throw pgErr(ERR_CONFIG, 'missing socket connector')
  const sock = injected_sock || (await connect_fn(sock_opt_li))

  let carry = new Uint8Array(0),
    msg_li = [],
    sock_closed = false,
    conn_closed = false,
    chain = Promise.resolve()

  const lock = async () => {
    const prev = chain
    let release
    chain = new Promise((resolve) => {
      release = resolve
    })
    await prev
    return release
  }

  const readChunk = async () => {
    const chunk = await sock[SOCK_READ]()
    if (chunk.length === 0) {
      sock_closed = true
      throw pgErr(ERR_CLOSED, 'postgres connection closed')
    }
    return chunk
  }

  const readByte = async () => {
    if (carry.length === 0) carry = await readChunk()
    const val = carry[0]
    carry = carry.subarray(1)
    return val
  }

  const readMsg = async () => {
    while (msg_li.length === 0) {
      const chunk = await readChunk(),
        [parsed_li, rest] = frameExtract(carry, chunk)
      carry = rest
      for (let i = 0; i < parsed_li.length; ++i) msg_li.push(parsed_li[i])
    }
    return msg_li.shift()
  }

  const writeBytes = async (bytes) => {
    if (conn_closed) throw pgErr(ERR_CLOSED, 'postgres connection closed')
    await sock[SOCK_WRITE](bytes)
  }

  // Half-close first so the peer sees EOF rather than a reset, then destroy.
  const sockClose = async () => {
    if (!sock_closed) {
      try {
        await sock[SOCK_END]()
      } catch {}
    }
    try {
      await sock[SOCK_CLOSE]()
    } catch {}
  }

  const startupRun = async () => {
    if (ssl_mode !== SSL_DISABLE) {
      await writeBytes(sslRequestEncode())
      const reply = await readByte()
      if (reply === 0x53) {
        await sock[SOCK_START_TLS](host)
      } else if (reply === 0x4e) {
        if (ssl_mode === SSL_REQUIRE)
          throw pgErr(ERR_TLS, 'postgres server refused TLS')
      } else {
        throw pgErr(ERR_PROTOCOL, 'unexpected SSLRequest reply byte ' + reply)
      }
    }

    const startup_param_li = [
      ['user', user],
      ['database', database],
      ['client_encoding', 'UTF8']
    ]
    if (application) startup_param_li.push(['application_name', application])
    await writeBytes(startupEncode(startup_param_li))

    let auth_ok = false,
      scram_bare = '',
      scram_nonce = '',
      scram_expected_sig = '',
      scram_verified = false

    while (true) {
      const [type, body] = await readMsg()
      if (type === MSG_AUTHENTICATION) {
        const [auth_code, extra] = authDecode(body)
        if (auth_code === AUTH_OK) {
          if (scram_expected_sig && !scram_verified)
            throw pgErr(
              ERR_AUTH,
              'server completed authentication without SCRAM proof'
            )
          auth_ok = true
        } else if (auth_code === AUTH_CLEARTEXT) {
          await writeBytes(passwordEncode(cleartextPasswordGet(password)))
        } else if (auth_code === AUTH_MD5) {
          await writeBytes(
            passwordEncode(md5PasswordCreate(user, password, extra))
          )
        } else if (auth_code === AUTH_SASL) {
          if (!extra.includes('SCRAM-SHA-256'))
            throw pgErr(ERR_AUTH, 'server offered no supported SASL mechanism')
          scram_nonce = scramNonceCreate()
          const [bare, full] = scramFirstCreate(scram_nonce)
          scram_bare = bare
          await writeBytes(saslInitialEncode('SCRAM-SHA-256', full))
        } else if (auth_code === AUTH_SASL_CONTINUE) {
          const [client_final, server_sig] = await scramContinue(
            password,
            scram_bare,
            utf8Dec.decode(extra),
            'n,,',
            scram_nonce
          )
          scram_expected_sig = server_sig
          await writeBytes(saslResponseEncode(client_final))
        } else if (auth_code === AUTH_SASL_FINAL) {
          scramVerify(utf8Dec.decode(extra), scram_expected_sig)
          scram_verified = true
        } else {
          throw pgErr(
            ERR_AUTH,
            'unsupported authentication method ' + auth_code
          )
        }
      } else if (
        type === MSG_PARAMETER_STATUS ||
        type === MSG_BACKEND_KEY_DATA
      ) {
        continue
      } else if (type === MSG_NOTICE_RESPONSE) {
        continue
      } else if (type === MSG_ERROR_RESPONSE) {
        throw errorFromBody(body)
      } else if (type === MSG_READY_FOR_QUERY) {
        if (!auth_ok)
          throw pgErr(ERR_AUTH, 'ready for query before authentication')
        break
      } else {
        throw pgErr(ERR_PROTOCOL, 'unexpected startup message type ' + type)
      }
    }
  }

  // A failed handshake leaves no session to terminate, and the transport
  // still has to go away: the server keeps waiting on several of these paths.
  try {
    await startupRun()
  } catch (err) {
    await sockClose()
    throw err
  }

  const simpleRun = async (sql) => {
    await writeBytes(queryEncode(sql))
    let cur_col_li = [],
      cur_row_li = [],
      result_li = [],
      saved_err = null
    while (true) {
      const [type, body] = await readMsg()
      if (type === MSG_ROW_DESCRIPTION) {
        cur_col_li = rowDescriptionDecode(body)
        cur_row_li = []
      } else if (type === MSG_DATA_ROW) {
        cur_row_li.push(rowDecode(cur_col_li, dataRowDecode(body)))
      } else if (type === MSG_COMMAND_COMPLETE) {
        result_li.push([cur_col_li, cur_row_li, commandCompleteDecode(body)])
        cur_col_li = []
        cur_row_li = []
      } else if (type === MSG_EMPTY_QUERY_RESPONSE) {
        result_li.push([[], [], 'EMPTY'])
      } else if (type === MSG_ERROR_RESPONSE) {
        saved_err = errorFromBody(body)
      } else if (type === MSG_NOTICE_RESPONSE) {
        continue
      } else if (type === MSG_READY_FOR_QUERY) {
        break
      } else if (
        type === MSG_PARSE_COMPLETE ||
        type === MSG_BIND_COMPLETE ||
        type === MSG_CLOSE_COMPLETE ||
        type === MSG_NO_DATA
      ) {
        continue
      } else {
        throw pgErr(
          ERR_PROTOCOL,
          'unexpected simple query message type ' + type
        )
      }
    }
    if (saved_err) throw saved_err
    return result_li
  }

  const extendedRun = async (sql, val_li = []) => {
    const enc_li = val_li.map((val) => paramEncode(val)),
      oid_li = enc_li.map((item) => item[0]),
      fmt_li = enc_li.map((item) => item[1]),
      bytes_li = enc_li.map((item) => item[2]),
      payload = byteConcat([
        parseEncode('', sql, oid_li),
        bindEncode('', '', fmt_li, bytes_li, []),
        describeEncode(DESCRIBE_PORTAL, ''),
        executeEncode('', 0),
        syncEncode()
      ])
    await writeBytes(payload)
    let col_li = [],
      row_li = [],
      tag = '',
      saved_err = null
    while (true) {
      const [type, body] = await readMsg()
      if (type === MSG_ROW_DESCRIPTION) {
        col_li = rowDescriptionDecode(body)
      } else if (type === MSG_DATA_ROW) {
        row_li.push(rowDecode(col_li, dataRowDecode(body)))
      } else if (type === MSG_COMMAND_COMPLETE) {
        tag = commandCompleteDecode(body)
      } else if (type === MSG_ERROR_RESPONSE) {
        saved_err = errorFromBody(body)
      } else if (type === MSG_READY_FOR_QUERY) {
        break
      } else if (
        type === MSG_PARSE_COMPLETE ||
        type === MSG_BIND_COMPLETE ||
        type === MSG_NO_DATA ||
        type === MSG_EMPTY_QUERY_RESPONSE ||
        type === MSG_NOTICE_RESPONSE ||
        type === MSG_PARAMETER_STATUS
      ) {
        continue
      } else {
        throw pgErr(
          ERR_PROTOCOL,
          'unexpected extended query message type ' + type
        )
      }
    }
    if (saved_err) throw saved_err
    return [col_li, row_li, tag]
  }

  const withLock = async (fn) => {
    const release = await lock()
    try {
      return await fn()
    } finally {
      release()
    }
  }

  const extended = (sql, val_li = []) =>
    withLock(() => extendedRun(sql, val_li))
  const simple = (sql) => withLock(() => simpleRun(sql))
  const batch = (item_li) =>
    withLock(async () => {
      await simpleRun('BEGIN')
      const out_li = []
      try {
        for (let i = 0; i < item_li.length; ++i) {
          const [sql, val_li] = item_li[i]
          out_li.push(await extendedRun(sql, val_li))
        }
        await simpleRun('COMMIT')
        return out_li
      } catch (err) {
        try {
          await simpleRun('ROLLBACK')
        } catch {}
        throw err
      }
    })
  const close = async () => {
    if (conn_closed) return
    conn_closed = true
    if (!sock_closed) {
      try {
        await sock[SOCK_WRITE](terminateEncode())
      } catch {}
    }
    await sockClose()
  }

  return [extended, simple, batch, close]
}
