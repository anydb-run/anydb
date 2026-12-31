export const sqlRows = async (db, sql, params = []) => {
    if (typeof db?.prepare === 'function') {
      const stmt = db.prepare(sql)
      return await (params.length ? stmt.bind(...params) : stmt).raw()
    }
    const res = await db.query(sql, params, { rowMode: 'array' })
    return res.rows
  },
  sqlJson = (value, fallback = []) => {
    if (value === null || value === undefined) return fallback
    return typeof value === 'string' ? JSON.parse(value) : value
  },
  sqlOne = async (db, sql, params = []) => {
    const rows = await sqlRows(db, sql, params)
    return rows[0]
  },
  sqlCell = async (db, sql, params = []) => {
    const row = await sqlOne(db, sql, params)
    return row?.[0]
  },
  sqlRun = async (db, sql, params = []) => {
    if (typeof db?.prepare === 'function') {
      const stmt = db.prepare(sql)
      return await (params.length ? stmt.bind(...params) : stmt).run()
    }
    return await db.query(sql, params)
  }
