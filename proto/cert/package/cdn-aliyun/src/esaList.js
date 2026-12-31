import { domainClean } from '@anydb/cert-core/domain'
import pages, { expires } from '@anydb/cert-core/page'

export default async function* list(call, site_id) {
  const read = async (page, size) => {
    const {
      Result = [],
      TotalCount,
      PageNumber,
      PageSize,
      SiteId
    } = await call(
      'ListCertificates',
      [
        ['SiteId', site_id],
        ['PageNumber', page],
        ['PageSize', size],
        ['ValidOnly', false]
      ],
      'POST'
    )
    if (
      (PageNumber != null && PageNumber !== page) ||
      (PageSize != null && PageSize !== size) ||
      (SiteId != null && String(SiteId) !== String(site_id))
    )
      throw Error('Unexpected ESA page')
    return [Result, TotalCount]
  }
  for await (const rows of pages(read, 20)) yield rows.map(normalize)
}

export const normalize = ({
    Id,
    FingerprintSha256,
    Type,
    Name,
    Status,
    CommonName,
    SAN,
    NotBefore,
    NotAfter
  }) => {
    const names = [CommonName, ...(SAN ?? '').split(',')]
      .map(domainClean)
      .filter(Boolean)
    return [
      Id,
      FingerprintSha256?.replaceAll(':', '').toLowerCase() ?? null,
      Type === 'upload' ? Name : null,
      Status,
      names,
      expires(NotBefore, 'Z'),
      expires(NotAfter, 'Z')
    ]
  },
  usable = (status) => ['OK', 'Expiring', 'Issued'].includes(status)
