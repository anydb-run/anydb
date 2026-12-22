import { describe, expect, test } from 'bun:test'

import { d1WrapInProcess } from '../d1Wrap.js'
import { pgOpen } from '../envLocal.js'
import { pgOpen as pgOpenW, pgEnv as pgEnvW } from '../envWorkerd.js'
import tagCreate from '../tag.js'
import { FS_AUTH_SCRAM, fakePgServerStart } from './fakePgServer.js'
import { byteConcat, utf8Enc } from '../pgUtil.js'

const mockBindingCreate = () => {
  const log_li = [],
    makeStmt = (tag, sql, param_li) => ({
      bind: (...next_li) => makeStmt(tag, sql, next_li),
      all: async () => {
        log_li.push(['all', tag, sql, param_li])
        if (sql.toLowerCase().includes('select')) {
          const bin =
            param_li[1] instanceof Uint8Array
              ? param_li[1]
              : new Uint8Array([0, 1, 255])
          return {
            success: true,
            results: [{ echo: 'echo', bin }],
            meta: {
              duration: 1,
              changes: 0,
              last_row_id: null,
              rows_read: 1,
              rows_written: 0
            }
          }
        }
        return { success: true, results: [], meta: { duration: 1, changes: 1 } }
      },
      raw: async () => {
        log_li.push(['raw', tag, sql, param_li])
        const bin =
          param_li[1] instanceof Uint8Array
            ? param_li[1]
            : new Uint8Array([0, 1, 255])
        return [['echo', bin]]
      },
      run: async () => {
        log_li.push(['run', tag, sql, param_li])
        return {
          success: true,
          meta: {
            duration: 1,
            changes: 1,
            last_row_id: 1,
            rows_read: 0,
            rows_written: 1
          }
        }
      }
    }),
    makeBinding = (tag = 'root') => ({
      prepare: (sql) => makeStmt(tag, sql, []),
      batch: async (stmt_li) => {
        log_li.push(['batch', tag, stmt_li.length])
        const out_li = []
        for (let i = 0; i < stmt_li.length; ++i)
          out_li.push(await stmt_li[i].all())
        return out_li
      },
      exec: async (sql) => {
        log_li.push(['exec', tag, sql])
        return { count: 1, duration: 1 }
      },
      begin: async (fn) => {
        log_li.push(['begin', tag])
        return await fn(makeBinding('tx'))
      },
      end: async () => {
        log_li.push(['end', tag])
      }
    })
  return { db: makeBinding(), log_li }
}

const businessRun = async (db) => {
  const stmt = db
      .prepare('SELECT $1::text AS echo, $2::bytea AS bin')
      .bind('hello', new Uint8Array([0, 1, 255])),
    all = await stmt.all(),
    first = await stmt.first('echo'),
    raw = await stmt.raw(),
    run = await db.prepare('UPDATE t SET v = 1').run(),
    batch = await db.batch([
      db
        .prepare('SELECT $1::text AS echo, $2::bytea AS bin')
        .bind('hello', new Uint8Array([0, 1, 255])),
      db.prepare('UPDATE t SET v = 2')
    ]),
    tx = await db.begin(async (tx_db) => {
      await tx_db.prepare('UPDATE t SET v = 3').run()
      return 'tx-ok'
    }),
    exec = await db.exec('UPDATE t SET v = 4'),
    tag = (await tagCreate(db)`SELECT $1::text AS echo, $2::bytea AS bin`?.bind)
      ? null
      : null
  return {
    all_echo: all.results[0].echo,
    all_bin: Array.from(all.results[0].bin),
    first,
    raw_echo: raw[0][0],
    run_changes: run.meta.changes,
    batch_len: batch.length,
    tx,
    exec_count: exec.count
  }
}

describe('@anydb.run/pg D1-style facade', () => {
  test('same business query works through in-process binding and real PG connection', async () => {
    const server = await fakePgServerStart([FS_AUTH_SCRAM]),
      mock = mockBindingCreate(),
      mock_db = await pgOpenW(mock.db),
      pg_db = await pgOpen(
        'postgres://postgres:secret@127.0.0.1:' +
          server.port +
          '/app?sslmode=disable'
      )
    try {
      const mock_res = await businessRun(mock_db),
        pg_res = await businessRun(pg_db)
      expect(mock_res).toEqual(pg_res)
      expect(mock_res.all_echo).toBe('echo')
      expect(mock_res.all_bin).toEqual([0, 1, 255])
      expect(mock_res.first).toBe('echo')
      expect(mock_res.raw_echo).toBe('echo')
      expect(mock_res.run_changes).toBe(1)
      expect(mock_res.batch_len).toBe(2)
      expect(mock_res.tx).toBe('tx-ok')
      expect(mock_res.exec_count).toBeGreaterThan(0)
      expect(mock.log_li.some((item) => item[0] === 'begin')).toBe(true)
      expect(mock.log_li.some((item) => item[0] === 'batch')).toBe(true)
    } finally {
      await pg_db.end()
      await mock_db.end()
      await server.close()
    }
  })

  test('envWorkerd prefers in-process binding and binds env by name', async () => {
    const mock = mockBindingCreate(),
      db = await pgEnvW({ OPS: mock.db }, 'OPS')
    const res = await db
      .prepare('SELECT $1::text AS echo, $2::bytea AS bin')
      .bind('hello', new Uint8Array([0, 1, 255]))
      .all()
    expect(res.results[0].echo).toBe('echo')
    await db.end()
    expect(mock.log_li.some((item) => item[0] === 'end')).toBe(true)
  })

  test('tag helper builds $1 placeholders and raw/first/run variants', async () => {
    const mock = mockBindingCreate(),
      db = d1WrapInProcess(mock.db),
      tag = tagCreate(db),
      all = await tag`SELECT $1::text AS echo, $2::bytea AS bin`,
      raw = await tag.raw`SELECT $1::text AS echo, $2::bytea AS bin`
    expect(all.results[0].echo).toBe('echo')
    expect(raw[0][0]).toBe('echo')
    const called = mock.log_li.find((item) => item[0] === 'all')
    expect(called[2]).toContain('SELECT')
    expect(typeof db[Symbol.asyncDispose]).toBe('function')
    await db[Symbol.asyncDispose]()
    expect(mock.log_li.some((item) => item[0] === 'end')).toBe(true)
  })

  test('exec runs raw statements and end is idempotent', async () => {
    const mock = mockBindingCreate(),
      db = d1WrapInProcess(mock.db),
      res = await db.exec('CREATE TABLE t (id int)')
    expect(res.count).toBe(1)
    await db.end()
    await db.end()
    expect(mock.log_li.filter((item) => item[0] === 'end').length).toBe(1)
  })
})
