import { MIN_PER_DAY } from '@anydb/cert-core/time'
import { decode, HOST, SSL } from '@anydb/cert-cdn-cloudflare/code'

export const domainView = (domain_li, now_min) =>
    domain_li.map((dom) => {
      const {
          id,
          domain,
          cloud,
          service,
          expire_ts,
          update_ts,
          state,
          next_ts,
          deadline,
          retry,
          err,
          dns_li,
          cdn_li
        } = dom,
        job =
          state === null
            ? null
            : { state, next_ts, expire_ts: deadline, retry, err },
        cdn_view_li = cdn_li.map((cdn) => {
          const {
            id: cdn_id,
            cloud: cdn_cloud,
            service: cdn_service,
            job_id,
            next_ts: cdn_next_ts,
            retry: cdn_retry,
            err: cdn_err
          } = cdn
          return {
            id: cdn_id,
            cloud: cdn_cloud,
            service: cdn_service,
            job:
              job_id === null
                ? null
                : {
                    id: job_id,
                    next_ts: cdn_next_ts,
                    retry: cdn_retry,
                    err: cdn_err
                  }
          }
        })
      return {
        id,
        domain,
        cloud,
        service,
        has_cert: expire_ts !== null,
        expire_ts,
        update_ts,
        days_left:
          expire_ts === null
            ? null
            : Math.round(((expire_ts - now_min) * 10) / MIN_PER_DAY) / 10,
        job,
        dns_li,
        cdn_li: cdn_view_li
      }
    }),
  saasView = (saas) =>
    saas.map((row) => {
      const {
        hostname,
        host_status,
        ssl_status,
        expire_ts,
        check_ts,
        next_ts,
        retry,
        err
      } = row
      return {
        hostname,
        host_status: decode(HOST, host_status),
        ssl_status: decode(SSL, ssl_status),
        expire_ts,
        check_ts,
        next_ts,
        retry,
        err
      }
    })
