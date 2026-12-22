//! ESM JavaScript worker sources deployed to `obj/api` and run in a SPI worker engine.

/// Worker bundle `/ops/cert/scan`:
/// driven by `cron.schedule('* * * * *', 'worker:///ops/cert/scan')`.
/// Advances `cert.job` (`DNS_READY -> CHALLENGING -> FINALIZING -> ISSUED`),
/// stores issued certificates in `cert.cert` (`env.OPS`) and `env.CERTS` (R2),
/// and revives due `BACKOFF` rows.
pub const WORKER_CERT_SCAN_JS: &str = r#"
const RENEW_BEFORE_SEC = 30 * 86400;
const JOB_TIMEOUT_SEC = 900;
const STATE_DNS_READY = 1;
const STATE_CHALLENGING = 2;
const STATE_FINALIZING = 3;
const STATE_BACKOFF = 9;

async function acmePost(env, path, bodyObj) {
  const res = await fetch(env.ACME_URL + path, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(bodyObj),
  });
  if (!res.ok) {
    throw new Error('acme ' + path + ' status=' + res.status);
  }
  return await res.json();
}

async function upsertJob(env, domId, state, nowSec, expSec, retry, orderUrl, finUrl, certUrl, err) {
  await env.OPS.prepare(
    'INSERT INTO cert.job (domain_id, state, state_ts, expire_ts, retry, order_url, finalize_url, cert_url, err) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)'
  ).bind(domId, state, nowSec, expSec, retry, orderUrl, finUrl, certUrl, err).run();
}

async function recordErr(env, module, bizKey, code, msg, retry, nowSec) {
  await env.OPS.prepare(
    'INSERT INTO ops.err_log (module, biz_key, err_code, err_msg, retry, occurred_ts) VALUES ($1, $2, $3, $4, $5, $6)'
  ).bind(module, bizKey, code, msg, retry, nowSec).run();
}

async function scanTick(env, nowSec) {
  const maxRetry = Number(env.PUSH_MAX_RETRY || '3');
  await env.OPS.prepare(
    'UPDATE cert.job SET state = 1, state_ts = $1, expire_ts = $2 WHERE state = 9 AND expire_ts <= $1'
  ).bind(nowSec, nowSec + JOB_TIMEOUT_SEC).run();
  await env.OPS.prepare(
    'UPDATE cert.push_job SET state = 1, state_ts = $1, expire_ts = $2 WHERE state = 9 AND expire_ts <= $1'
  ).bind(nowSec, nowSec + JOB_TIMEOUT_SEC).run();

  const domRows = await env.OPS.prepare(
    'SELECT id, domain, dns_provider, dns_cred_ref, active FROM cert.domain WHERE active = 1'
  ).raw();
  const certRows = await env.OPS.prepare(
    'SELECT domain_id, crt_pem, key_pem, expire_ts, update_ts FROM cert.cert'
  ).raw();
  const jobRows = await env.OPS.prepare(
    'SELECT domain_id, state, state_ts, expire_ts, retry, order_url, finalize_url, cert_url, err FROM cert.job'
  ).raw();

  const certExp = new Map();
  for (const r of certRows) certExp.set(Number(r[0]), Number(r[3]));
  const jobMap = new Map();
  for (const r of jobRows) jobMap.set(Number(r[0]), r);

  for (const dom of domRows) {
    const domId = Number(dom[0]);
    const domain = String(dom[1]);
    const existing = jobMap.get(domId);
    const exp = certExp.get(domId);
    if (!existing && exp !== undefined && exp > nowSec + RENEW_BEFORE_SEC) continue;

    let state = existing ? Number(existing[1]) : 0;
    let retry = existing ? Number(existing[4]) : 0;
    let orderUrl = existing ? existing[5] : null;
    let finUrl = existing ? existing[6] : null;
    let certUrl = existing ? existing[7] : null;

    if (state === STATE_BACKOFF) continue;

    try {
      if (state === 0) {
        const ord = await acmePost(env, '/acme/order', { domain });
        orderUrl = ord.order_url;
        finUrl = ord.finalize_url;
        state = STATE_DNS_READY;
        await upsertJob(env, domId, state, nowSec, nowSec + JOB_TIMEOUT_SEC, retry, orderUrl, finUrl, null, null);
      }
      if (state === STATE_DNS_READY) {
        await acmePost(env, '/acme/challenge', { order_url: orderUrl, domain });
        state = STATE_CHALLENGING;
        await upsertJob(env, domId, state, nowSec, nowSec + JOB_TIMEOUT_SEC, retry, orderUrl, finUrl, null, null);
      }
      if (state === STATE_CHALLENGING) {
        const fin = await acmePost(env, '/acme/finalize', { finalize_url: finUrl, domain });
        certUrl = fin.cert_url;
        state = STATE_FINALIZING;
        await upsertJob(env, domId, state, nowSec, nowSec + JOB_TIMEOUT_SEC, retry, orderUrl, finUrl, certUrl, null);
      }
      if (state === STATE_FINALIZING) {
        const dl = await acmePost(env, '/acme/cert', { cert_url: certUrl, domain });
        await env.CERTS.put('cert/' + domain + '.pem', dl.crt_pem);
        await env.OPS.prepare(
          'INSERT INTO cert.cert (domain_id, crt_pem, key_pem, expire_ts, update_ts) VALUES ($1, $2, $3, $4, $5)'
        ).bind(domId, dl.crt_pem, dl.key_pem, Number(dl.expire_ts), nowSec).run();
        await env.OPS.prepare('DELETE FROM cert.job WHERE domain_id = $1').bind(domId).run();
      }
    } catch (err) {
      retry += 1;
      const msg = String(err && err.message ? err.message : err);
      await upsertJob(env, domId, STATE_BACKOFF, nowSec, nowSec + 60, retry, orderUrl, finUrl, certUrl, msg);
      if (retry >= maxRetry) {
        await recordErr(env, 'cert.scan', domain, 'ACME_ISSUE_FAILED', msg, retry, nowSec);
      }
    }
  }
}

export default {
  async scheduled(ctrl, env) {
    const nowSec = Math.floor(Number(ctrl.scheduledTime || 0) / 1000);
    await scanTick(env, nowSec);
  },
  async trigger(ev, env) {
    const d = ev.json();
    const nowSec = Number(d.now_sec || Math.floor(Number(ev.tsMs || 0) / 1000));
    await scanTick(env, nowSec);
    return { status: 'ack' };
  },
};
"#;

/// Worker bundle `/ops/cert/dispatch`:
/// invoked by `anydb.invoke('/ops/cert/dispatch')` on `cert.cert` & `cert.target`.
/// Pushes issued PEMs to `server_tcp` targets via `cloudflare:sockets::connect`
/// and to `aliyun_oss_cdn` targets via HMAC-SHA256 signed `fetch` calls.
pub const WORKER_CERT_DISPATCH_JS: &str = r#"
import { connect } from 'cloudflare:sockets';

const PUSH_BIND = 1;
const PUSH_CLEAN = 2;
const PUSH_DONE = 3;
const PUSH_BACKOFF = 9;
const PUSH_TIMEOUT_SEC = 900;

function hex(buf) {
  return Array.from(new Uint8Array(buf)).map((b) => b.toString(16).padStart(2, '0')).join('');
}

async function signHmac(secret, payload) {
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey('raw', enc.encode(secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  const sig = await crypto.subtle.sign('HMAC', key, enc.encode(payload));
  return hex(sig);
}

async function upsertPushJob(env, targetId, domId, certTs, state, nowSec, expSec, retry, err) {
  await env.OPS.prepare(
    'INSERT INTO cert.push_job (target_id, domain_id, cert_ts, state, state_ts, expire_ts, retry, err) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)'
  ).bind(targetId, domId, certTs, state, nowSec, expSec, retry, err).run();
}

async function pushServerTcp(endpoint, domain, crtPem) {
  const parts = String(endpoint).split(':');
  const host = parts[0];
  const port = Number(parts[1] || '443');
  const sock = connect({ hostname: host, port }, { secureTransport: 'on' });
  const payload = JSON.stringify({ domain, pem_len: crtPem.length, crt_pem: crtPem });
  const writer = sock.writable.getWriter();
  await writer.write(new TextEncoder().encode(payload));
  writer.releaseLock();
  const reader = sock.readable.getReader();
  const chunk = await reader.read();
  reader.releaseLock();
  await sock.close();
  const reply = new TextDecoder().decode(chunk.value || new Uint8Array());
  if (!reply.startsWith('ACK:')) {
    throw new Error('tcp bad ack: ' + reply);
  }
}

async function aliyunCall(env, path, bodyObj) {
  const body = JSON.stringify(bodyObj);
  const sig = await signHmac(env.ALIYUN_ACCESS_KEY_SECRET || 'demo-secret', path + ':' + body);
  const res = await fetch(env.ALIYUN_API_URL + path, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-acs-key-id': env.ALIYUN_ACCESS_KEY_ID || 'demo-key',
      'x-acs-signature': sig,
    },
    body,
  });
  if (!res.ok) {
    throw new Error('aliyun ' + path + ' status=' + res.status);
  }
}

export default {
  async trigger(ev, env) {
    const data = ev.json();
    const domId = Number(data.domain_id);
    const nowSec = Math.floor(Number(ev.tsMs || 0) / 1000);
    const maxRetry = Number(env.PUSH_MAX_RETRY || '3');

    const certRows = await env.OPS.prepare(
      'SELECT domain_id, crt_pem, key_pem, expire_ts, update_ts FROM cert.cert WHERE domain_id = $1'
    ).bind(domId).raw();
    if (certRows.length === 0) {
      return { status: 'reject', code: 'NO_CERT', msg: 'cert missing for domain_id=' + domId };
    }
    const crtPem = String(certRows[0][1]);
    const keyPem = String(certRows[0][2]);
    const certTs = Number(certRows[0][4]);

    const domRows = await env.OPS.prepare(
      'SELECT id, domain, dns_provider, dns_cred_ref, active FROM cert.domain WHERE active = 1'
    ).raw();
    const domHit = domRows.find((r) => Number(r[0]) === domId);
    const domain = domHit ? String(domHit[1]) : ('dom-' + domId);

    // Read certificate back from in-process R2 binding to verify object storage path.
    const r2Obj = await env.CERTS.get('cert/' + domain + '.pem');
    const finalPem = r2Obj && typeof r2Obj.text === 'function' ? await r2Obj.text() : crtPem;

    const targetRows = await env.OPS.prepare(
      'SELECT id, domain_id, kind, endpoint, cred_ref, active FROM cert.target WHERE domain_id = $1 AND active = 1'
    ).bind(domId).raw();

    let needRetry = false;
    let terminal = false;
    let lastErr = '';

    for (const tgt of targetRows) {
      const targetId = Number(tgt[0]);
      const kind = String(tgt[2]);
      const endpoint = String(tgt[3]);

      const pRows = await env.OPS.prepare(
        'SELECT target_id, domain_id, cert_ts, state, state_ts, expire_ts, retry, err FROM cert.push_job WHERE target_id = $1'
      ).bind(targetId).raw();

      let state = PUSH_BIND;
      let retry = 0;
      if (pRows.length > 0 && Number(pRows[0][2]) === certTs) {
        state = Number(pRows[0][3]);
        retry = Number(pRows[0][6]);
        if (state === PUSH_DONE) continue;
        if (state === PUSH_BACKOFF) state = PUSH_BIND;
      } else {
        await upsertPushJob(env, targetId, domId, certTs, PUSH_BIND, nowSec, nowSec + PUSH_TIMEOUT_SEC, 0, null);
      }

      try {
        if (kind === 'server_tcp') {
          await pushServerTcp(endpoint, domain, finalPem);
          await upsertPushJob(env, targetId, domId, certTs, PUSH_DONE, nowSec, nowSec + PUSH_TIMEOUT_SEC, retry, null);
        } else if (kind === 'aliyun_oss_cdn') {
          if (state === PUSH_BIND) {
            await aliyunCall(env, '/aliyun/cdn/bind', { endpoint, domain, crt_len: finalPem.length, key_len: keyPem.length });
            state = PUSH_CLEAN;
            await upsertPushJob(env, targetId, domId, certTs, PUSH_CLEAN, nowSec, nowSec + PUSH_TIMEOUT_SEC, retry, null);
          }
          if (state === PUSH_CLEAN) {
            await aliyunCall(env, '/aliyun/cdn/clean', { endpoint, domain, cert_ts: certTs });
            await upsertPushJob(env, targetId, domId, certTs, PUSH_DONE, nowSec, nowSec + PUSH_TIMEOUT_SEC, retry, null);
          }
        }
      } catch (err) {
        retry += 1;
        const msg = String(err && err.message ? err.message : err);
        lastErr = msg;
        await upsertPushJob(env, targetId, domId, certTs, PUSH_BACKOFF, nowSec, nowSec + 60, retry, msg);
        if (retry >= maxRetry) {
          terminal = true;
          const errCode = kind === 'server_tcp' ? 'TCP_PUSH_FAILED' : 'ALIYUN_API_FAILED';
          await env.OPS.prepare(
            'INSERT INTO ops.err_log (module, biz_key, err_code, err_msg, retry, occurred_ts) VALUES ($1, $2, $3, $4, $5, $6)'
          ).bind('cert.dispatch', domain + ':' + endpoint, errCode, msg, retry, nowSec).run();
        } else {
          needRetry = true;
        }
      }
    }

    if (needRetry) return { status: 'retry', code: 'PUSH_FAILED', msg: lastErr };
    if (terminal) return { status: 'reject', code: 'PUSH_EXHAUSTED', msg: lastErr };
    return { status: 'ack' };
  },
};
"#;

/// Worker bundle `/ops/alert/notify`:
/// invoked by `anydb.invoke('/ops/alert/notify')` on `ops.err_log` inserts.
/// Delivers aggregated failure summary to the configured webhook and marks `alert_sent = 1`.
pub const WORKER_ALERT_NOTIFY_JS: &str = r#"
export default {
  async trigger(ev, env) {
    const data = ev.json();
    const errId = Number(data.err_id);
    const rows = await env.OPS.prepare(
      'SELECT id, module, biz_key, err_code, err_msg, retry, occurred_ts, alert_sent FROM ops.err_log WHERE id = $1'
    ).bind(errId).raw();
    if (rows.length === 0) return { status: 'ack' };
    const r = rows[0];
    if (Number(r[7]) === 1) return { status: 'ack' };

    const res = await fetch(env.ALERT_WEBHOOK_URL, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        err_id: Number(r[0]),
        module: String(r[1]),
        biz_key: String(r[2]),
        err_code: String(r[3]),
        err_msg: String(r[4]),
        retry: Number(r[5]),
        occurred_ts: Number(r[6]),
      }),
    });
    if (!res.ok) {
      return { status: 'retry', code: 'WEBHOOK_HTTP_' + res.status, msg: 'webhook failed' };
    }
    await env.OPS.prepare('UPDATE ops.err_log SET alert_sent = 1 WHERE id = $1').bind(errId).run();
    return { status: 'ack' };
  },
};
"#;
