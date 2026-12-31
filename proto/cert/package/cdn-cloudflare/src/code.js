import { hex } from '@anydb/cert-core/encoding'

export const HOST = [
    'unknown',
    'pending',
    'active',
    'blocked',
    'deleted',
    'active_redeploying',
    'moved',
    'pending_deletion',
    'pending_blocked',
    'pending_migration',
    'pending_provisioned',
    'test_pending',
    'test_active',
    'test_active_apex',
    'test_blocked',
    'test_failed',
    'provisioned'
  ],
  SSL = [
    'unknown',
    'pending_validation',
    'pending_issuance',
    'pending_deployment',
    'active',
    'validation_timed_out',
    'expired',
    'initializing',
    'deleted',
    'pending_deletion',
    'pending_expiration',
    'initializing_timed_out',
    'issuance_timed_out',
    'deployment_timed_out',
    'deletion_timed_out',
    'pending_cleanup',
    'staging_deployment',
    'staging_active',
    'deactivating',
    'inactive',
    'backup_issued',
    'holding_deployment'
  ],
  encode = (codes, status) => Math.max(0, codes.indexOf(status)),
  decode = (codes, id) => codes[id] ?? codes[0],
  uuidKey = (uuid) => {
    const value = String(uuid).replaceAll('-', '').toLowerCase()
    if (!/^[0-9a-f]{32}$/.test(value)) throw Error('Invalid UUID')
    return value
  },
  uuidText = (buf) => {
    const value =
      typeof buf === 'string' && /^[0-9a-f]{32}$/i.test(buf)
        ? buf.toLowerCase()
        : hex(buf)
    return [
      value.slice(0, 8),
      value.slice(8, 12),
      value.slice(12, 16),
      value.slice(16, 20),
      value.slice(20)
    ].join('-')
  }
