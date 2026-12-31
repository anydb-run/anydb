import { sqlRun } from './db.js'

export const cdnFinish = (db, min, lease, results) =>
  sqlRun(db, 'SELECT cert.cdn_finish($1,$2,$3::jsonb)', [
    min,
    lease,
    JSON.stringify(results)
  ])
