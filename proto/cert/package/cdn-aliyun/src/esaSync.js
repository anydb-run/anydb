import { certFingerprint } from '@anydb/cert-core/x509'
import esaSite from './esaSite.js'
import list, { usable } from './esaList.js'

export default async (call, domain, crt, key) => {
  const { SiteId: site_id, Status: status } = await esaSite(call, domain)
  if (status !== 'active') throw Error('ESA site inactive')
  const name = 'ops-' + domain,
    fp = await certFingerprint(crt)
  let owned_id,
    expired_id,
    expired_count = 0,
    count = 0
  for await (const page of list(call, site_id)) {
    for (const row of page) {
      const [id, fingerprint, upload_name, status] = row
      if (fingerprint === fp && usable(status)) return [0, 0, 1]
      if (upload_name !== name) continue
      if (status === 'Expired') {
        ++expired_count
        expired_id = id
      } else {
        ++count
        owned_id = id
      }
    }
  }
  if (count === 0 && expired_count === 1) owned_id = expired_id
  if (
    count > 1 ||
    (count && !owned_id) ||
    (!count && expired_count && !owned_id)
  )
    throw Error('Ambiguous ESA certificate')
  const param_li = [
    ['SiteId', site_id],
    ['Type', 'upload'],
    ['Name', name]
  ]
  if (owned_id) param_li.push(['Id', owned_id])
  param_li.push(['Certificate', crt], ['PrivateKey', key])
  await call('SetCertificate', param_li, 'FORM')
  return [1, 0, 0]
}
