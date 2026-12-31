import { join, resolve } from 'node:path'

export const ROOT = resolve(import.meta.dirname, '../..'),
  LOG_DIR = '/tmp/anydb/log',
  repoDir = (base, repo) => (repo === '.' ? base : join(base, repo))
