// Unified D1-style database facade over in-process bindings and real PG connections.

import { CONN_BATCH, CONN_CLOSE, CONN_EXTENDED, CONN_SIMPLE } from './pgConn.js'
import { ERR_CLOSED, ERR_CONFIG, pgErr } from './pgErr.js'
import { cmdTagParse } from './pgWire.js'
import { optGet } from './pgUtil.js'

export const STMT_SPEC = Symbol('anydbStmtSpec'),
  RAW_OPT_COLUMN_NAMES = 1,
  ASYNC_DISPOSE = Symbol.asyncDispose ?? Symbol.for('Symbol.asyncDispose')

export const isD1Binding = (target) =>
  Boolean(target) && typeof target.prepare === 'function'

const metaNormalize = (meta, row_cnt, default_changes = 0) => {
  const src = meta || {}
  return {
    duration: typeof src.duration === 'number' ? src.duration : 0,
    changes: typeof src.changes === 'number' ? src.changes : default_changes,
    last_row_id: src.last_row_id === undefined ? null : src.last_row_id,
    rows_read: typeof src.rows_read === 'number' ? src.rows_read : row_cnt,
    rows_written:
      typeof src.rows_written === 'number' ? src.rows_written : default_changes
  }
}

const pgMetaFrom = (row_cnt, tag, duration) => {
  const [cmd, cnt, oid] = cmdTagParse(tag || ''),
    upper = String(cmd).toUpperCase(),
    written =
      upper === 'INSERT' ||
      upper === 'UPDATE' ||
      upper === 'DELETE' ||
      upper === 'MERGE' ||
      upper === 'COPY'
  return {
    duration,
    changes: written ? cnt : 0,
    last_row_id: oid,
    rows_read: row_cnt,
    rows_written: written ? cnt : 0
  }
}

const colsNameGet = (col_li) => col_li.map((col) => col[0])

const rowsObjectBuild = (col_li, row_li) => {
  const name_li = colsNameGet(col_li)
  return row_li.map((row) =>
    Object.fromEntries(name_li.map((name, idx) => [name, row[idx]]))
  )
}

const pgAllResult = (res, duration) => {
  const [col_li, row_li, tag] = res,
    rows = rowsObjectBuild(col_li, row_li)
  return {
    success: true,
    results: rows,
    meta: pgMetaFrom(rows.length, tag, duration)
  }
}

const rawColumnNamesGet = (opt_li) => {
  if (!opt_li) return false
  if (Array.isArray(opt_li))
    return Boolean(optGet(opt_li, RAW_OPT_COLUMN_NAMES, false))
  return Boolean(opt_li.columnNames)
}

const inprocNativeStmt = (binding, sql, param_li) => {
  const prepared = binding.prepare(sql)
  return param_li.length > 0 ? prepared.bind(...param_li) : prepared
}

const inprocAllNormalize = (raw) => {
  if (Array.isArray(raw))
    return {
      success: true,
      results: raw,
      meta: metaNormalize(null, raw.length)
    }
  const result_li = raw?.results ?? raw?.rows ?? [],
    meta = metaNormalize(raw?.meta, result_li.length)
  return { success: raw?.success !== false, results: result_li, meta }
}

const inprocAll = async (binding, sql, param_li) => {
  const stmt = inprocNativeStmt(binding, sql, param_li)
  if (typeof stmt.all === 'function')
    return inprocAllNormalize(await stmt.all())
  if (typeof stmt.raw === 'function') {
    const row_li = await stmt.raw()
    return {
      success: true,
      results: row_li,
      meta: metaNormalize(null, row_li.length)
    }
  }
  throw pgErr(ERR_CONFIG, 'binding statement has no all() or raw()')
}

const inprocRaw = async (binding, sql, param_li, opt_li) => {
  const stmt = inprocNativeStmt(binding, sql, param_li),
    with_names = rawColumnNamesGet(opt_li)
  if (typeof stmt.raw === 'function') {
    const row_li = await stmt.raw(
      with_names ? { columnNames: true } : undefined
    )
    if (Array.isArray(row_li)) return row_li
  }
  const res = await inprocAll(binding, sql, param_li),
    row_li = res.results.map((row) =>
      Array.isArray(row) ? row : Object.values(row)
    )
  if (with_names) {
    const first = row_li[0]
    if (first) row_li.unshift(Object.keys(res.results[0]))
  }
  return row_li
}

const inprocFirst = async (binding, sql, param_li, col) => {
  const res = await inprocAll(binding, sql, param_li),
    row = res.results[0]
  if (row === undefined) return null
  if (col === undefined) return row
  if (Array.isArray(row)) return row[col] ?? null
  return row[col] ?? null
}

const inprocRun = async (binding, sql, param_li) => {
  const stmt = inprocNativeStmt(binding, sql, param_li)
  if (typeof stmt.run === 'function') {
    const raw = await stmt.run(),
      meta = metaNormalize(raw?.meta, 0, raw?.meta?.changes ?? 0)
    return { success: raw?.success !== false, results: [], meta }
  }
  const res = await inprocAll(binding, sql, param_li)
  return { success: res.success, results: [], meta: res.meta }
}

const inprocExecRaw = async (binding, sql) => {
  if (typeof binding.exec === 'function') {
    const res = await binding.exec(sql)
    return {
      count: typeof res?.count === 'number' ? res.count : 0,
      duration: typeof res?.duration === 'number' ? res.duration : 0
    }
  }
  const stmt = inprocNativeStmt(binding, sql, [])
  if (typeof stmt.run === 'function') await stmt.run()
  else if (typeof stmt.all === 'function') await stmt.all()
  return { count: 1, duration: 0 }
}

const stmtMake = (ops, sql, param_li) => {
  const stmt = {
    bind: (...next_li) => stmtMake(ops, sql, next_li),
    all: () => ops[0](sql, param_li),
    first: (col) => ops[1](sql, param_li, col),
    raw: (opt_li) => ops[2](sql, param_li, opt_li),
    run: () => ops[3](sql, param_li)
  }
  Object.defineProperty(stmt, STMT_SPEC, {
    value: [sql, param_li],
    enumerable: false
  })
  return stmt
}

const stmtSpecGet = (stmt) => {
  const spec = stmt?.[STMT_SPEC]
  if (!Array.isArray(spec))
    throw pgErr(ERR_CONFIG, 'batch item is not a prepared statement')
  return spec
}

const inprocBatch = async (binding, stmt_li) => {
  if (stmt_li.length === 0) return []
  if (typeof binding.batch === 'function') {
    const native_li = stmt_li.map((stmt) => {
      const [sql, param_li] = stmtSpecGet(stmt)
      return inprocNativeStmt(binding, sql, param_li)
    })
    const res_li = await binding.batch(native_li)
    return res_li.map((res) => inprocAllNormalize(res))
  }
  if (typeof binding.begin === 'function') {
    return await binding.begin(async (tx_raw) => {
      const tx = wrapInProcessInternal(tx_raw, false, null),
        out_li = []
      for (let i = 0; i < stmt_li.length; ++i) {
        const [sql, param_li] = stmtSpecGet(stmt_li[i])
        out_li.push(
          await tx
            .prepare(sql)
            .bind(...param_li)
            .all()
        )
      }
      return out_li
    })
  }
  const out_li = []
  for (let i = 0; i < stmt_li.length; ++i) {
    const [sql, param_li] = stmtSpecGet(stmt_li[i])
    out_li.push(await inprocAll(binding, sql, param_li))
  }
  return out_li
}

const wrapInProcessInternal = (binding, allow_tx, close_fn) => {
  let closed = false
  const assertOpen = () => {
    if (closed) throw pgErr(ERR_CLOSED, 'database handle closed')
  }
  const all = async (sql, param_li) => {
    assertOpen()
    return inprocAll(binding, sql, param_li)
  }
  const first = async (sql, param_li, col) => {
    assertOpen()
    return inprocFirst(binding, sql, param_li, col)
  }
  const raw = async (sql, param_li, opt_li) => {
    assertOpen()
    return inprocRaw(binding, sql, param_li, opt_li)
  }
  const run = async (sql, param_li) => {
    assertOpen()
    return inprocRun(binding, sql, param_li)
  }
  const op_li = [all, first, raw, run]
  const db = {
    prepare: (sql) => stmtMake(op_li, sql, []),
    batch: async (stmt_li) => {
      assertOpen()
      return inprocBatch(binding, stmt_li)
    },
    exec: async (sql) => {
      assertOpen()
      return inprocExecRaw(binding, sql)
    },
    begin: async (fn) => {
      assertOpen()
      if (!allow_tx)
        throw pgErr(ERR_CONFIG, 'nested transaction is not supported')
      if (typeof binding.begin === 'function') {
        return await binding.begin(async (tx_raw) => {
          const tx = wrapInProcessInternal(tx_raw, false, null)
          return await fn(tx)
        })
      }
      await inprocExecRaw(binding, 'BEGIN')
      try {
        const res = await fn(wrapInProcessInternal(binding, false, null))
        await inprocExecRaw(binding, 'COMMIT')
        return res
      } catch (err) {
        try {
          await inprocExecRaw(binding, 'ROLLBACK')
        } catch (roll_err) {
          err.cause = roll_err
        }
        throw err
      }
    },
    end: async () => {
      if (closed) return
      closed = true
      if (close_fn) await close_fn()
      else if (typeof binding.end === 'function') await binding.end()
    }
  }
  db[ASYNC_DISPOSE] = () => db.end()
  return db
}

const wrapPgInternal = (conn, allow_tx) => {
  let closed = false
  const assertOpen = () => {
    if (closed) throw pgErr(ERR_CLOSED, 'database handle closed')
  }
  const all = async (sql, param_li) => {
    assertOpen()
    const started = Date.now(),
      res = await conn[CONN_EXTENDED](sql, param_li)
    return pgAllResult(res, Date.now() - started)
  }
  const first = async (sql, param_li, col) => {
    assertOpen()
    const res = await conn[CONN_EXTENDED](sql, param_li),
      [col_li, row_li] = res,
      row = row_li[0]
    if (row === undefined) return null
    if (col === undefined)
      return Object.fromEntries(col_li.map((item, idx) => [item[0], row[idx]]))
    const idx = col_li.findIndex((item) => item[0] === col)
    return idx >= 0 ? (row[idx] ?? null) : null
  }
  const raw = async (sql, param_li, opt_li) => {
    assertOpen()
    const res = await conn[CONN_EXTENDED](sql, param_li),
      [col_li, row_li] = res,
      out_li = row_li.map((row) => row.slice())
    if (rawColumnNamesGet(opt_li)) out_li.unshift(colsNameGet(col_li))
    return out_li
  }
  const run = async (sql, param_li) => {
    assertOpen()
    const started = Date.now(),
      res = await conn[CONN_EXTENDED](sql, param_li)
    return {
      success: true,
      results: [],
      meta: pgMetaFrom(0, res[2], Date.now() - started)
    }
  }
  const op_li = [all, first, raw, run]
  const db = {
    prepare: (sql) => stmtMake(op_li, sql, []),
    batch: async (stmt_li) => {
      assertOpen()
      if (stmt_li.length === 0) return []
      const item_li = stmt_li.map((stmt) => stmtSpecGet(stmt)),
        started = Date.now(),
        res_li = await conn[CONN_BATCH](item_li),
        total = Date.now() - started,
        each = Math.floor(total / Math.max(1, res_li.length))
      return res_li.map((res) => pgAllResult(res, each))
    },
    exec: async (sql) => {
      assertOpen()
      const started = Date.now(),
        res_li = await conn[CONN_SIMPLE](sql),
        count = res_li.filter((item) => item[2] !== 'EMPTY').length
      return { count, duration: Date.now() - started }
    },
    begin: async (fn) => {
      assertOpen()
      if (!allow_tx)
        throw pgErr(ERR_CONFIG, 'nested transaction is not supported')
      await conn[CONN_SIMPLE]('BEGIN')
      try {
        const res = await fn(wrapPgInternal(conn, false))
        await conn[CONN_SIMPLE]('COMMIT')
        return res
      } catch (err) {
        try {
          await conn[CONN_SIMPLE]('ROLLBACK')
        } catch (roll_err) {
          err.cause = roll_err
        }
        throw err
      }
    },
    end: async () => {
      if (closed) return
      closed = true
      await conn[CONN_CLOSE]()
    }
  }
  db[ASYNC_DISPOSE] = () => db.end()
  return db
}

export const d1WrapPg = (conn) => wrapPgInternal(conn, true)

export const d1WrapInProcess = (binding) => {
  if (!isD1Binding(binding))
    throw pgErr(ERR_CONFIG, 'target is not a D1-style binding')
  return wrapInProcessInternal(binding, true, null)
}
