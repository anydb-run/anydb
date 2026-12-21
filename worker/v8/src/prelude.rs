//! JavaScript prelude and virtual Cloudflare module sources (`cloudflare:workers`, `cloudflare:sockets`).

/// Virtual ESM source for `cloudflare:workers`.
pub const MOD_CF_WORKERS: &str = r#"
export const env = globalThis.__anydb_env;
export function waitUntil(promise) {
  return globalThis.__anydb_wait_until(promise);
}
export class WorkerEntrypoint {
  constructor(ctx, envArg) {
    this.ctx = ctx;
    this.env = envArg;
  }
}
"#;

/// Virtual ESM source for `cloudflare:sockets`.
pub const MOD_CF_SOCKETS: &str = r#"
export function connect(address, options) {
  const host = typeof address === 'string' ? address.split(':')[0] : address.hostname;
  const port = typeof address === 'string'
    ? Number(address.split(':')[1] || 80)
    : Number(address.port);
  const tls = Boolean(options && options.secureTransport === 'on');
  return {
    host,
    port,
    tls,
    async sendAndRecv(bytes) {
      const payload = bytes instanceof Uint8Array
        ? bytes
        : new TextEncoder().encode(String(bytes));
      return globalThis.__anydb_connect_io(host, port, tls, payload);
    },
    async close() {},
  };
}
"#;

/// Runtime prelude installed once per warm `v8::Context`.
pub const PRELUDE_JS: &str = r#"
globalThis.__anydb_wait_until_li = [];
globalThis.__anydb_wait_until = function (p) {
  globalThis.__anydb_wait_until_li.push(Promise.resolve(p));
};

class Headers {
  constructor(init) {
    this._map = new Map();
    if (init instanceof Headers) {
      for (const [k, v] of init._map.entries()) this._map.set(k, v);
    } else if (Array.isArray(init)) {
      for (const [k, v] of init) this._map.set(String(k).toLowerCase(), String(v));
    } else if (init && typeof init === 'object') {
      for (const [k, v] of Object.entries(init)) this._map.set(k.toLowerCase(), String(v));
    }
  }
  get(name) { return this._map.get(String(name).toLowerCase()) ?? null; }
  set(name, val) { this._map.set(String(name).toLowerCase(), String(val)); }
  has(name) { return this._map.has(String(name).toLowerCase()); }
  delete(name) { this._map.delete(String(name).toLowerCase()); }
  entries() { return this._map.entries(); }
  toPairs() { return Array.from(this._map.entries()); }
}

class Request {
  constructor(input, init) {
    this.url = typeof input === 'string' ? input : String(input.url);
    this.method = (init && init.method ? String(init.method) : 'GET').toUpperCase();
    this.headers = new Headers(init && init.headers);
    this._body = init && init.body != null ? init.body : null;
  }
  async text() {
    if (this._body == null) return '';
    if (typeof this._body === 'string') return this._body;
    return new TextDecoder().decode(this._body);
  }
  async json() { return JSON.parse(await this.text()); }
  async arrayBuffer() {
    if (this._body == null) return new ArrayBuffer(0);
    if (this._body instanceof ArrayBuffer) return this._body;
    if (this._body instanceof Uint8Array) return this._body.buffer.slice(this._body.byteOffset, this._body.byteOffset + this._body.byteLength);
    return new TextEncoder().encode(String(this._body)).buffer;
  }
}

class Response {
  constructor(body, init) {
    this.status = (init && init.status) || 200;
    this.headers = new Headers(init && init.headers);
    this._body = body == null ? '' : body;
  }
  get ok() { return this.status >= 200 && this.status < 300; }
  async text() {
    if (typeof this._body === 'string') return this._body;
    if (this._body instanceof Uint8Array) return new TextDecoder().decode(this._body);
    if (this._body instanceof ArrayBuffer) return new TextDecoder().decode(new Uint8Array(this._body));
    return String(this._body);
  }
  async json() { return JSON.parse(await this.text()); }
  async arrayBuffer() {
    if (this._body instanceof ArrayBuffer) return this._body;
    if (this._body instanceof Uint8Array) return this._body.buffer.slice(this._body.byteOffset, this._body.byteOffset + this._body.byteLength);
    return new TextEncoder().encode(String(this._body)).buffer;
  }
  static json(data, init) {
    const headers = new Headers(init && init.headers);
    if (!headers.has('content-type')) headers.set('content-type', 'application/json');
    return new Response(JSON.stringify(data), { status: (init && init.status) || 200, headers });
  }
}

class TextEncoder {
  encode(str) {
    const s = String(str ?? '');
    const out = [];
    for (let i = 0; i < s.length; i++) {
      let c = s.charCodeAt(i);
      if (c < 0x80) out.push(c);
      else if (c < 0x800) out.push(0xc0 | (c >> 6), 0x80 | (c & 0x3f));
      else if (c >= 0xd800 && c <= 0xdbff && i + 1 < s.length) {
        const next = s.charCodeAt(++i);
        c = 0x10000 + (((c & 0x3ff) << 10) | (next & 0x3ff));
        out.push(0xf0 | (c >> 18), 0x80 | ((c >> 12) & 0x3f), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f));
      } else out.push(0xe0 | (c >> 12), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f));
    }
    return new Uint8Array(out);
  }
}

class TextDecoder {
  decode(buf) {
    const bytes = buf instanceof Uint8Array ? buf : new Uint8Array(buf);
    let out = '';
    for (let i = 0; i < bytes.length; ) {
      const b = bytes[i++];
      if (b < 0x80) out += String.fromCharCode(b);
      else if ((b & 0xe0) === 0xc0) out += String.fromCharCode(((b & 0x1f) << 6) | (bytes[i++] & 0x3f));
      else if ((b & 0xf0) === 0xe0) out += String.fromCharCode(((b & 0x0f) << 12) | ((bytes[i++] & 0x3f) << 6) | (bytes[i++] & 0x3f));
      else {
        const cp = ((b & 0x07) << 18) | ((bytes[i++] & 0x3f) << 12) | ((bytes[i++] & 0x3f) << 6) | (bytes[i++] & 0x3f);
        const u = cp - 0x10000;
        out += String.fromCharCode(0xd800 + (u >> 10), 0xdc00 + (u & 0x3ff));
      }
    }
    return out;
  }
}

globalThis.Headers = Headers;
globalThis.Request = Request;
globalThis.Response = Response;
globalThis.TextEncoder = TextEncoder;
globalThis.TextDecoder = TextDecoder;

class URLSearchParams {
  constructor(init) {
    this._pairLi = [];
    if (!init) return;
    if (init instanceof URLSearchParams) {
      for (const [k, v] of init._pairLi) this._pairLi.push([k, v]);
    } else if (typeof init === 'string') {
      const s = init.startsWith('?') ? init.slice(1) : init;
      if (!s) return;
      for (const part of s.split('&')) {
        if (!part) continue;
        const eq = part.indexOf('=');
        const k = decodeURIComponent((eq >= 0 ? part.slice(0, eq) : part).replace(/\+/g, ' '));
        const v = decodeURIComponent((eq >= 0 ? part.slice(eq + 1) : '').replace(/\+/g, ' '));
        this._pairLi.push([k, v]);
      }
    } else if (Array.isArray(init)) {
      for (const [k, v] of init) this._pairLi.push([String(k), String(v)]);
    } else if (typeof init === 'object') {
      for (const [k, v] of Object.entries(init)) this._pairLi.push([String(k), String(v)]);
    }
  }
  get(name) {
    const k = String(name);
    const hit = this._pairLi.find(([x]) => x === k);
    return hit ? hit[1] : null;
  }
  set(name, val) {
    const k = String(name);
    const v = String(val);
    let found = false;
    const next = [];
    for (const pair of this._pairLi) {
      if (pair[0] === k) {
        if (!found) {
          next.push([k, v]);
          found = true;
        }
      } else next.push(pair);
    }
    if (!found) next.push([k, v]);
    this._pairLi = next;
  }
  append(name, val) { this._pairLi.push([String(name), String(val)]); }
  delete(name) {
    const k = String(name);
    this._pairLi = this._pairLi.filter(([x]) => x !== k);
  }
  toString() {
    return this._pairLi
      .map(([k, v]) => encodeURIComponent(k) + '=' + encodeURIComponent(v))
      .join('&');
  }
}

class URL {
  constructor(input, base) {
    let raw = String(input);
    if (base && !/^[a-zA-Z][a-zA-Z0-9+.-]*:/.test(raw)) {
      const b = base instanceof URL ? base.toString() : String(base);
      const mBase = /^([a-zA-Z][a-zA-Z0-9+.-]*:\/\/[^/?#]+)/.exec(b);
      if (mBase && raw.startsWith('/')) raw = mBase[1] + raw;
      else raw = b.replace(/\/[^/]*$/, '/') + raw;
    }
    const m = /^([a-zA-Z][a-zA-Z0-9+.-]*:)\/\/([^/?#]+)(\/[^?#]*)?(\?[^#]*)?(#.*)?$/.exec(raw);
    if (!m) throw new TypeError('Invalid URL: ' + raw);
    this.protocol = m[1].toLowerCase();
    this.host = m[2];
    const colon = this.host.lastIndexOf(':');
    if (colon >= 0 && !this.host.endsWith(']')) {
      this.hostname = this.host.slice(0, colon);
      this.port = this.host.slice(colon + 1);
    } else {
      this.hostname = this.host;
      this.port = '';
    }
    this.pathname = m[3] || '/';
    this._search = m[4] || '';
    this.hash = m[5] || '';
    this.searchParams = new URLSearchParams(this._search);
  }
  get search() {
    const s = this.searchParams.toString();
    return s ? '?' + s : '';
  }
  set search(val) {
    this._search = String(val || '');
    this.searchParams = new URLSearchParams(this._search);
  }
  get href() { return this.toString(); }
  toString() {
    return this.protocol + '//' + this.host + this.pathname + this.search + this.hash;
  }
}

globalThis.URLSearchParams = URLSearchParams;
globalThis.URL = URL;

globalThis.crypto = {
  subtle: {
    async digest(alg, data) {
      const name = typeof alg === 'string' ? alg : alg.name;
      if (String(name).toUpperCase() !== 'SHA-256') throw new Error('unsupported digest: ' + name);
      const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
      return globalThis.__anydb_sha256(bytes);
    },
    async importKey(fmt, keyData, alg) {
      if (fmt !== 'raw') throw new Error('unsupported key format: ' + fmt);
      const bytes = keyData instanceof Uint8Array ? keyData : new Uint8Array(keyData);
      return { raw: bytes, alg };
    },
    async sign(alg, key, data) {
      const name = typeof alg === 'string' ? alg : alg.name;
      if (String(name).toUpperCase() !== 'HMAC') throw new Error('unsupported sign alg: ' + name);
      const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
      return globalThis.__anydb_hmac_sha256(key.raw, bytes);
    },
  },
};

globalThis.fetch = async function (input, init) {
  const req = input instanceof Request ? input : new Request(input, init);
  const body = await req.arrayBuffer();
  const res = globalThis.__anydb_fetch_io(req.method, req.url, req.headers.toPairs(), new Uint8Array(body));
  return new Response(res.body, { status: res.status, headers: res.headers });
};

globalThis.__anydb_make_db = function (binding) {
  const wrapStmt = (sql, params) => ({
    sql,
    params: params || [],
    bind(...args) { return wrapStmt(sql, args); },
    async raw() {
      const rows = JSON.parse(globalThis.__anydb_sql_io(binding, 'raw', JSON.stringify([{ sql, params: this.params }])));
      return rows[0].rows;
    },
    async all() {
      const rows = JSON.parse(globalThis.__anydb_sql_io(binding, 'all', JSON.stringify([{ sql, params: this.params }])));
      return { results: rows[0].rows, columns: rows[0].columns, meta: rows[0].meta };
    },
    async first(col) {
      const rows = JSON.parse(globalThis.__anydb_sql_io(binding, 'all', JSON.stringify([{ sql, params: this.params }])));
      const first = rows[0].rows[0];
      if (!first) return null;
      if (col == null) return first;
      const idx = rows[0].columns.indexOf(col);
      return idx >= 0 ? first[idx] : null;
    },
    async run() {
      const rows = JSON.parse(globalThis.__anydb_sql_io(binding, 'run', JSON.stringify([{ sql, params: this.params }])));
      return { meta: rows[0].meta };
    },
  });
  return {
    prepare(sql) { return wrapStmt(sql, []); },
    async batch(stmtLi) {
      const payload = stmtLi.map((s) => ({ sql: s.sql, params: s.params || [] }));
      const rows = JSON.parse(globalThis.__anydb_sql_io(binding, 'batch', JSON.stringify(payload)));
      return rows.map((r) => ({ results: r.rows, columns: r.columns, meta: r.meta }));
    },
    async exec(sql) {
      const rows = JSON.parse(globalThis.__anydb_sql_io(binding, 'exec', JSON.stringify([{ sql, params: [] }])));
      return { meta: rows[0].meta };
    },
    async begin(fn) {
      const tx = {
        prepare(sql) { return wrapStmt(sql, []); },
      };
      return await fn(tx);
    },
  };
};

globalThis.__anydb_make_bucket = function (binding) {
  const wrapObj = (meta, buf) => {
    const obj = {
      key: meta.key,
      size: meta.size,
      etag: String(meta.etag),
      crc32c: meta.crc32c,
      version: meta.version,
      range: meta.range || null,
    };
    if (buf != null) {
      obj.arrayBuffer = async () => buf;
      obj.bytes = async () => new Uint8Array(buf);
      obj.text = async () => new TextDecoder().decode(new Uint8Array(buf));
      obj.json = async () => JSON.parse(new TextDecoder().decode(new Uint8Array(buf)));
    }
    return obj;
  };
  return {
    async head(key) {
      const raw = globalThis.__anydb_obj_io(binding, 'head', JSON.stringify({ key }));
      return raw ? wrapObj(raw.meta, null) : null;
    },
    async get(key, opt) {
      const raw = globalThis.__anydb_obj_io(binding, 'get', JSON.stringify({ key, opt: opt || {} }));
      if (!raw || raw.kind === 'missing') return null;
      if (raw.kind === 'precond') return wrapObj(raw.meta, null);
      return wrapObj(raw.meta, raw.body);
    },
    async put(key, val, opt) {
      const bytes = val instanceof Uint8Array
        ? val
        : val instanceof ArrayBuffer
          ? new Uint8Array(val)
          : new TextEncoder().encode(String(val));
      const raw = globalThis.__anydb_obj_io(binding, 'put', JSON.stringify({ key, opt: opt || {} }), bytes);
      return raw ? wrapObj(raw.meta, null) : null;
    },
    async delete(keys) {
      const keyLi = Array.isArray(keys) ? keys : [keys];
      return globalThis.__anydb_obj_io(binding, 'delete', JSON.stringify({ keyLi }));
    },
    async list(opt) {
      const raw = globalThis.__anydb_obj_io(binding, 'list', JSON.stringify(opt || {}));
      return {
        objects: raw.objects.map((m) => wrapObj(m, null)),
        delimitedPrefixes: raw.delimitedPrefixes,
        truncated: raw.truncated,
        cursor: raw.cursor || null,
      };
    },
  };
};
"#;
