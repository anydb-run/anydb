const TRAIL_DOT_RE = /\.+$/

export const domainClean = (domain) =>
    String(domain ?? '')
      .trim()
      .replace(TRAIL_DOT_RE, '')
      .toLowerCase(),
  domainMatch = (cert_domain, target_domain) => {
    const base = domainClean(cert_domain),
      target = domainClean(target_domain)
    if (!base || !target) return false
    if (target === base) return true
    if (!target.endsWith('.' + base)) return false
    return !target.slice(0, -base.length - 1).includes('.')
  }
