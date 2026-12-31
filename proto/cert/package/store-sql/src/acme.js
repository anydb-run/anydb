import { sqlRows } from './db.js'

export const acmeFinish = async (db, min, results) => {
  const rows = await sqlRows(
    db,
    'SELECT * FROM cert.acme_finish($1,$2::jsonb)',
    [min, JSON.stringify(results)]
  )
  return rows.map(([id, prepared]) => [
    String(id),
    prepared === true || prepared === 't' || prepared === 1
  ])
}
