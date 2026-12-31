import { sqlCell, sqlRows, sqlRun } from './db.js'

export const alertClaim = (db, min, lease, limit) =>
    sqlRows(db, 'SELECT * FROM ops.alert_claim($1,$2,$3)', [min, lease, limit]),
  alertFinish = (db, min, lease, results) =>
    sqlRun(db, 'SELECT ops.alert_finish($1,$2,$3::jsonb)', [
      min,
      lease,
      JSON.stringify(results)
    ]),
  cleanupClaim = async (db, day) =>
    Boolean(await sqlCell(db, 'SELECT cert.cleanup_claim($1)', [day])),
  errAdd = (db, module, biz_key, err_code, err_msg, retry, min) =>
    sqlRun(db, 'SELECT ops.err_add($1,$2,$3,$4,$5,$6)', [
      module,
      biz_key,
      err_code,
      err_msg,
      retry,
      min
    ])
