import { sqlRows } from './db.js'

export const dnsOwn = async (db, min, groups) => {
    const rows = await sqlRows(db, 'SELECT * FROM cert.dns_own($1,$2::jsonb)', [
      min,
      JSON.stringify(groups)
    ])
    return rows.map(([id]) => String(id))
  },
  dnsFinish = async (db, min, results) => {
    const rows = await sqlRows(
      db,
      'SELECT * FROM cert.dns_finish($1,$2::jsonb)',
      [min, JSON.stringify(results)]
    )
    return rows.map(([id, exhausted]) => [
      String(id),
      exhausted === true || exhausted === 't' || exhausted === 1
    ])
  }
