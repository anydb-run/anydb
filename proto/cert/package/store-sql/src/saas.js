import { sqlRows, sqlRun } from './db.js'

export const cfClaim = (db, min, lease, limit, conf) =>
    sqlRows(db, 'SELECT * FROM cert.cf_claim($1,$2,$3,$4::jsonb)', [
      min,
      lease,
      limit,
      conf ? JSON.stringify(conf) : null
    ]),
  cfFinish = (db, min, lease, results) =>
    sqlRun(db, 'SELECT cert.cf_finish($1,$2,$3::jsonb)', [
      min,
      lease,
      JSON.stringify(results)
    ])
