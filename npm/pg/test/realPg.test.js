import { describe, expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'

import { pgOpen } from '../envLocal.js'
import { PG_OPT_CA } from '../pgConn.js'
import { ERR_PG } from '../pgErr.js'
import { tagCreate } from '../tag.js'

const pg_url = process.env.ANYDB_PG_TEST_URL,
  pg_ca_path = process.env.ANYDB_PG_TEST_CA

if (pg_url) {
  describe('real PostgreSQL integration', () => {
    test('SCRAM auth, parameterized types, batch rollback, transaction, and errors', async () => {
      const db = await pgOpen(pg_url)
      try {
        await db.exec(
          'DROP TABLE IF EXISTS real_pg_test; CREATE TABLE real_pg_test (id int4 PRIMARY KEY, v text, bin bytea)'
        )
        const ins = await db
          .prepare('INSERT INTO real_pg_test (id, v, bin) VALUES ($1, $2, $3)')
          .bind(1, 'hello', new Uint8Array([0, 1, 255]))
          .run()
        expect(ins.meta.changes).toBe(1)

        const row_res = await db
          .prepare('SELECT id, v, bin FROM real_pg_test WHERE id = $1')
          .bind(1)
          .all()
        expect(row_res.results[0].id).toBe(1)
        expect(row_res.results[0].v).toBe('hello')
        expect(row_res.results[0].bin).toEqual(new Uint8Array([0, 1, 255]))
        expect(
          await db
            .prepare('SELECT v FROM real_pg_test WHERE id = $1')
            .bind(1)
            .first('v')
        ).toBe('hello')
        expect(
          await db
            .prepare('SELECT id, v FROM real_pg_test WHERE id = $1')
            .bind(1)
            .raw({ columnNames: true })
        ).toEqual([
          ['id', 'v'],
          [1, 'hello']
        ])

        const type_res = await db
          .prepare(
            'SELECT $1::bool AS b, $2::int2 AS i2, $3::int4 AS i4, $4::int8 AS i8, $5::float8 AS f8, $6::numeric AS num, $7::jsonb AS js, $8::uuid AS uid, $9::bytea AS bin, NULL::text AS nil, $10::text AS txt, $11::date AS dt, $12::timestamptz AS ts'
          )
          .bind(
            true,
            12,
            345,
            9007199254740993n,
            1.5,
            '12.34',
            '{"a":1}',
            '123e4567-e89b-12d3-a456-426614174000',
            new Uint8Array([0, 1, 255]),
            'hello',
            '2026-01-02',
            new Date('2026-01-02T03:04:05.000Z')
          )
          .all()
        expect(type_res.results[0].b).toBe(true)
        expect(type_res.results[0].i2).toBe(12)
        expect(type_res.results[0].i4).toBe(345)
        expect(type_res.results[0].i8).toBe('9007199254740993')
        expect(type_res.results[0].f8).toBe(1.5)
        expect(type_res.results[0].num).toBe('12.34')
        expect(type_res.results[0].js).toEqual({ a: 1 })
        expect(type_res.results[0].uid).toBe(
          '123e4567-e89b-12d3-a456-426614174000'
        )
        expect(type_res.results[0].bin).toEqual(new Uint8Array([0, 1, 255]))
        expect(type_res.results[0].nil).toBe(null)
        expect(type_res.results[0].txt).toBe('hello')
        expect(type_res.results[0].dt).toBe('2026-01-02')
        expect(type_res.results[0].ts).toContain('2026-01-02 03:04:05')

        const batch = await db.batch([
          db
            .prepare('UPDATE real_pg_test SET v = $1 WHERE id = $2')
            .bind('batch', 1),
          db.prepare('SELECT v FROM real_pg_test WHERE id = $1').bind(1)
        ])
        expect(batch[0].meta.changes).toBe(1)
        expect(batch[1].results[0].v).toBe('batch')

        await expect(
          db.batch([
            db
              .prepare('UPDATE real_pg_test SET v = $1 WHERE id = $2')
              .bind('rolled', 1),
            db
              .prepare('INSERT INTO real_pg_test (id, v) VALUES ($1, $2)')
              .bind(1, 'dup')
          ])
        ).rejects.toMatchObject({ code: ERR_PG, sqlState: '23505' })
        expect(
          await db
            .prepare('SELECT v FROM real_pg_test WHERE id = $1')
            .bind(1)
            .first('v')
        ).toBe('batch')

        const tx = await db.begin(async (tx_db) => {
          await tx_db
            .prepare('UPDATE real_pg_test SET v = $1 WHERE id = $2')
            .bind('tx', 1)
            .run()
          return await tx_db
            .prepare('SELECT v FROM real_pg_test WHERE id = $1')
            .bind(1)
            .first('v')
        })
        expect(tx).toBe('tx')
        await expect(
          db.begin(async (tx_db) => {
            await tx_db
              .prepare('UPDATE real_pg_test SET v = $1 WHERE id = $2')
              .bind('rollback', 1)
              .run()
            throw new Error('rollback me')
          })
        ).rejects.toThrow('rollback me')
        expect(
          await db
            .prepare('SELECT v FROM real_pg_test WHERE id = $1')
            .bind(1)
            .first('v')
        ).toBe('tx')

        const tag = tagCreate(db),
          tag_res = await tag`SELECT ${'tagged'}::text AS echo`
        expect(tag_res.results[0].echo).toBe('tagged')
      } finally {
        await db.end()
      }
    })

    test('real PostgreSQL STARTTLS verifies CA and encrypts the session', async () => {
      if (!pg_ca_path) return
      const db = await pgOpen(
        pg_url.replace(/sslmode=[^&]+/, 'sslmode=require'),
        [[PG_OPT_CA, readFileSync(pg_ca_path, 'utf8')]]
      )
      try {
        const res = await db
          .prepare('SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()')
          .all()
        expect(res.results[0].ssl).toBe(true)
      } finally {
        await db.end()
      }
    })

    test('pgEnv resolves binding connection string', async () => {
      const { pgEnv } = await import('../envLocal.js'),
        db = await pgEnv({ PG: pg_url }, 'PG')
      try {
        const res = await db.prepare('SELECT 1 AS one').all()
        expect(res.results[0].one).toBe(1)
      } finally {
        await db.end()
      }
    })
  })
}
