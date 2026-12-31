import { domainClean } from '@anydb/cert-core/domain'

export default async (call, domain) => {
  const { Sites: site_li = [], TotalCount: count } = await call('ListSites', [
      ['SiteName', domain],
      ['SiteSearchType', 'exact']
    ]),
    [site] = site_li
  if (
    count !== 1 ||
    domainClean(site?.SiteName) !== domain ||
    !site.SiteId ||
    site.AccessType !== 'CNAME'
  )
    throw Error('Expected one CNAME site')
  return site
}
