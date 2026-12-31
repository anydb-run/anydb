import { sqlRows, sqlRun } from './db.js'

export const pushClaim = (db, min, lease, limit) =>
    sqlRows(db, 'SELECT * FROM cert.push_claim($1,$2,$3)', [min, lease, limit]),
  pushFinish = (db, min, lease, results) =>
    sqlRun(db, 'SELECT cert.push_finish($1,$2,$3::jsonb)', [
      min,
      lease,
      JSON.stringify(results)
    ])
