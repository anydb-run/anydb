import {
  acmeCertDownload,
  acmeChallengeTrigger,
  acmeDir,
  acmeOrderCreate,
  acmeOrderFinalize,
  acmeOrderGet
} from '@anydb/cert-acme/client'
import { csrCreate } from '@anydb/cert-acme/csr'
import { accountKeyImport } from '@anydb/cert-acme/jws'
import { certValidity } from '@anydb/cert-core/x509'
import { renewAt } from '@anydb/cert-core/time'
import { dohTxtReady } from './dns.js'
import {
  ACME_RR,
  ISSUE_RESULT_FAIL,
  ISSUE_RESULT_KEY,
  ISSUE_RESULT_OPEN,
  ISSUE_RESULT_POLL,
  ISSUE_RESULT_SAVE,
  ISSUE_STATE_DNS,
  ISSUE_STATE_FINALIZE,
  ISSUE_STATE_NEW,
  ISSUE_STATE_POLL,
  JOB_CSR,
  JOB_DOMAIN,
  JOB_FINALIZE,
  JOB_HAS_KEY,
  JOB_ID,
  JOB_ITEMS,
  JOB_ORDER,
  JOB_STATE
} from './constant.js'

export const dependencies = (account, fetch_impl = fetch) => {
  let acme_ctx_cache
  const load = async () => {
      const [acct_pem, acct_url] = account,
        [[acct_key, acct_thumb], [nonce_url, order_url]] = await Promise.all([
          accountKeyImport(acct_pem),
          acmeDir(undefined, fetch_impl)
        ])
      return [acct_key, acct_thumb, acct_url, nonce_url, order_url]
    },
    acmeCtxGet = () => (acme_ctx_cache ??= load())
  return [
    async (domains) => acmeOrderCreate(await acmeCtxGet(), domains, fetch_impl),
    async (fqdn, values) => dohTxtReady(fqdn, values, fetch_impl),
    async (urls) => acmeChallengeTrigger(await acmeCtxGet(), urls, fetch_impl),
    async (url) => acmeOrderGet(await acmeCtxGet(), url, fetch_impl),
    csrCreate,
    async (url, csr) =>
      acmeOrderFinalize(await acmeCtxGet(), url, csr, fetch_impl),
    async (url) => acmeCertDownload(await acmeCtxGet(), url, fetch_impl)
  ]
}

const issued = async (id, status, cert, download) => {
    if (status !== 'valid' || !cert) return
    const crt = await download(cert),
      [start, expiry] = certValidity(crt).map((value) =>
        Math.floor(value / 60000)
      )
    return [id, ISSUE_RESULT_SAVE, crt, expiry, renewAt(start, expiry)]
  },
  advance = async (
    pending,
    row,
    domain,
    [create, ready, trigger, get, make, finalize, download]
  ) => {
    const id = row[JOB_ID],
      state = row[JOB_STATE],
      order = row[JOB_ORDER],
      url = row[JOB_FINALIZE],
      has_key = row[JOB_HAS_KEY],
      items = row[JOB_ITEMS],
      pending_csr = row[JOB_CSR],
      names = [domain, '*.' + domain]
    if (state === ISSUE_STATE_NEW) {
      const [order_url, finalize_url, challenges] = await create(names)
      return [id, ISSUE_RESULT_OPEN, order_url, finalize_url, challenges]
    }
    if (state === ISSUE_STATE_DNS) {
      if (
        !items?.length ||
        !(await ready(
          ACME_RR + '.' + domain,
          items.map(([, value]) => value)
        ))
      )
        return
      await trigger(items.map(([challenge]) => challenge))
      return [id, ISSUE_RESULT_POLL]
    }
    const [status, , cert] = await get(order)
    if (status === 'ready' && state === ISSUE_STATE_POLL) {
      const [pem, csr] = await make(domain, names)
      pending.set(id, async () => {
        try {
          const [next, certificate] = await finalize(url, csr)
          return await issued(id, next, certificate, download)
        } catch {
          return
        }
      })
      return [id, ISSUE_RESULT_KEY, pem, csr]
    }
    if (status === 'ready' && state === ISSUE_STATE_FINALIZE) {
      if (!pending_csr) throw Error('Missing pending CSR')
      const [next, certificate] = await finalize(url, pending_csr)
      return issued(id, next, certificate, download)
    }
    if (status === 'invalid') throw Error('Invalid order')
    if (has_key) return issued(id, status, cert, download)
  },
  finish = async (finish_fn, min, results) => {
    const ready = []
    if (results.length) {
      const updates = await finish_fn(min, results)
      for (const [id, prepared] of updates) {
        if (prepared) ready.push(id)
        else console.error('ACME failed cert_job=' + id)
      }
    }
    return ready
  }

export const issueTick = async (min, rows, domains, dep_li, finish_fn) => {
  if (!rows?.length) return []
  const map = new Map(domains.map(([id, name]) => [String(id), name])),
    pending = new Map(),
    results = (
      await Promise.all(
        rows.map(async (row) => {
          const id = row[JOB_ID],
            domain_id = row[JOB_DOMAIN],
            state = row[JOB_STATE]
          try {
            const domain = map.get(String(domain_id))
            if (!domain) throw Error('Missing ACME domain')
            return await advance(pending, row, domain, dep_li)
          } catch {
            if (state !== ISSUE_STATE_FINALIZE) return [id, ISSUE_RESULT_FAIL]
          }
        })
      )
    ).filter(Boolean),
    ready = await finish(finish_fn, min, results)
  if (ready.length) {
    const signed = await Promise.all(ready.map((id) => pending.get(id)()))
    await finish(finish_fn, min, signed.filter(Boolean))
  }
  return results
}
