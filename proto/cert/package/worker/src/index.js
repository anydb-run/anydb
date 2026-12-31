import { scanRun, pushRun, alertRun } from './scheduled.js'
import { viewState } from '@anydb/cert-store-sql/view'
import { domainView, saasView } from '@anydb/cert-flow/view'

const nowMs = (ev) => {
    const ts = Number(ev?.tsMs)
    return Number.isFinite(ts) && ts > 0 ? ts : Date.now()
  },
  sourcePathOf = (ev) => String(ev?.source_path ?? ''),
  targetRouteOf = (ev) => {
    const path = String(ev?.target_sub_path || ev?.path || '')
    return (
      ['alert', 'push', 'scan'].find((name) =>
        path.includes('/cert/' + name)
      ) ?? ''
    )
  },
  triggerRun = async (ev, env) => {
    const route = targetRouteOf(ev)
    if (route === 'alert') return alertRun(env, nowMs(ev))
    if (route === 'push') return pushRun(env, nowMs(ev))
    if (route === 'scan') return scanRun(env, nowMs(ev))
    const source = sourcePathOf(ev)
    if (source.includes('err_log')) return alertRun(env, nowMs(ev))
    if (source.includes('push_target')) return pushRun(env, nowMs(ev))
    return scanRun(env, nowMs(ev))
  }

export default {
  async scheduled(ctrl, env) {
    const ms = Number(ctrl?.scheduledTime)
    await scanRun(env, Number.isFinite(ms) && ms > 0 ? ms : Date.now())
  },
  async trigger(ev, env) {
    try {
      await triggerRun(ev, env)
      return { status: 'ack' }
    } catch (err) {
      return {
        status: 'retry',
        code: 'WORKER_ERR',
        msg: String(err?.message ?? err)
      }
    }
  },
  async fetch(req, env) {
    const url = new URL(req.url)
    if (req.method === 'GET' && url.pathname === '/status') {
      const [domain_li, saas] = await viewState(env.OPS),
        now_min = Math.floor(Date.now() / 60000)
      return new Response(
        JSON.stringify({
          domain_li: domainView(domain_li, now_min),
          saas: saasView(saas)
        }),
        {
          headers: { 'content-type': 'application/json' }
        }
      )
    }
    return new Response('not found', { status: 404 })
  }
}
