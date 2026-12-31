const ENC = new TextEncoder(),
  DEC = new TextDecoder(),
  CHUNK = 0x8000,
  SUB_CHAR_RE = /[!'()*]/g,
  PEM_BLOCK_RE = /-----BEGIN ([A-Z0-9 ]+)-----([\s\S]*?)-----END \1-----/,
  escape = (val) =>
    encodeURIComponent(String(val)).replace(
      SUB_CHAR_RE,
      (ch) => '%' + ch.charCodeAt(0).toString(16).toUpperCase()
    ),
  bytesToBin = (bytes) => {
    let bin = ''
    for (let i = 0; i < bytes.length; i += CHUNK)
      bin += String.fromCharCode(...bytes.subarray(i, i + CHUNK))
    return bin
  },
  binToBytes = (bin) => {
    const out = new Uint8Array(bin.length)
    for (let i = 0; i < bin.length; ++i) out[i] = bin.charCodeAt(i)
    return out
  },
  b64Encode = (bytes) => btoa(bytesToBin(bytes)),
  b64Decode = (str) => binToBytes(atob(str.replace(/\s+/g, '')))

export const utf8 = (str) => ENC.encode(str),
  textDecode = (bytes) => DEC.decode(bytes),
  hex = (bytes) => {
    let out = ''
    for (let i = 0; i < bytes.length; ++i)
      out += bytes[i].toString(16).padStart(2, '0')
    return out
  },
  rfc3986 = escape,
  b64uEncode = (bytes) =>
    b64Encode(bytes)
      .replaceAll('+', '-')
      .replaceAll('/', '_')
      .replace(/=+$/, ''),
  b64uDecode = (str) => {
    const norm = str.replaceAll('-', '+').replaceAll('_', '/'),
      pad = (4 - (norm.length % 4)) % 4
    return b64Decode(norm + '='.repeat(pad))
  },
  b64uStr = (str) => b64uEncode(utf8(str)),
  b64uJson = (val) => b64uStr(JSON.stringify(val)),
  pemToDer = (pem) => {
    const match = PEM_BLOCK_RE.exec(pem)
    if (!match) throw Error('Invalid PEM input')
    return b64Decode(match[2])
  },
  derToPem = (der, label) => {
    const b64 = b64Encode(der),
      line_li = []
    for (let i = 0; i < b64.length; i += 64) line_li.push(b64.slice(i, i + 64))
    return (
      '-----BEGIN ' +
      label +
      '-----\n' +
      line_li.join('\n') +
      '\n-----END ' +
      label +
      '-----\n'
    )
  },
  pemFirst = (pem_chain) => {
    const match = PEM_BLOCK_RE.exec(pem_chain)
    if (!match) throw Error('Invalid PEM certificate chain')
    return match[0]
  }
