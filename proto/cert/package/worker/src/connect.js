const decoder = new TextDecoder()
const encoder = new TextEncoder()

const tcpConnect = async (hostname, port, secure = 'on') => {
  const { connect } = await import('cloudflare:sockets')
  return connect({ hostname, port }, { secureTransport: secure })
}

export const tcpPush = async (
  endpoint,
  domain,
  crt_pem,
  key,
  connect_fn = tcpConnect
) => {
  const sep = endpoint.lastIndexOf(':'),
    hostname = sep > 0 ? endpoint.slice(0, sep) : endpoint,
    port = Number(sep > 0 ? endpoint.slice(sep + 1) : 443)
  if (!hostname || !Number.isInteger(port) || port < 1 || port > 65535)
    throw Error('Invalid TCP push endpoint')
  const sock = await connect_fn(hostname, port, 'on'),
    payload = JSON.stringify({
      domain,
      pem_len: crt_pem.length,
      crt_pem,
      key_len: key ? key.length : 0
    })
  try {
    const writer = sock.writable.getWriter()
    try {
      await writer.write(encoder.encode(payload))
    } finally {
      writer.releaseLock()
    }
    const reader = sock.readable.getReader()
    let chunk
    try {
      chunk = await reader.read()
    } finally {
      reader.releaseLock()
    }
    const reply = decoder.decode(chunk?.value ?? new Uint8Array())
    if (!reply.startsWith('ACK:')) throw Error('tcp bad ack')
    return reply
  } finally {
    await sock.close()
  }
}
