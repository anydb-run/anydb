#!/usr/bin/env bun

// Generates per-type Rust modules under src/int/ and sql/anydb_pgext.sql from
// one type table. Run from any directory; paths resolve via import.meta.dirname.

import { mkdirSync, readdirSync, unlinkSync } from 'node:fs'
import { join } from 'node:path'

const DIR = import.meta.dirname,
  INT_DIR = join(DIR, '..', 'src', 'int'),
  MOD_PATH = join(INT_DIR, 'mod.rs'),
  HASH_DIR = join(DIR, '..', 'src', 'hash'),
  HASH_MOD_PATH = join(HASH_DIR, 'mod.rs'),
  SQL_PATH = join(DIR, '..', 'sql', 'anydb_pgext.sql'),
  VECTOR_SQL_PATH = join(DIR, '..', 'sql', 'anydb_vector.sql'),
  GEN_MARK = "DON'T EDIT , GEN BY tool/gen.js",
  RS_HEADER = `// ${GEN_MARK}`,
  SQL_HEADER = `-- ${GEN_MARK}`,
  EXT_LI = [
    {
      sql: 'i8',
      rust: 'I8',
      core: 'anydb_int::Int8',
      raw: 'i8',
      bits: 8,
      bytes: 1,
      align: 'char',
      pass: 'value',
      signed: true,
      num_as: 'i16',
      min: -128n,
      max: 127n
    },
    {
      sql: 'u8',
      rust: 'U8',
      core: 'anydb_int::Uint8',
      raw: 'u8',
      bits: 8,
      bytes: 1,
      align: 'char',
      pass: 'value',
      signed: false,
      num_as: 'i16',
      min: 0n,
      max: 255n
    },
    {
      sql: 'u16',
      rust: 'U16',
      core: 'anydb_int::Uint16',
      raw: 'u16',
      bits: 16,
      bytes: 2,
      align: 'int2',
      pass: 'value',
      signed: false,
      num_as: 'i32',
      min: 0n,
      max: 65535n
    },
    {
      sql: 'u32',
      rust: 'U32',
      core: 'anydb_int::Uint32',
      raw: 'u32',
      bits: 32,
      bytes: 4,
      align: 'int4',
      pass: 'value',
      signed: false,
      num_as: 'i64',
      min: 0n,
      max: 4294967295n
    },
    {
      sql: 'u64',
      rust: 'U64',
      core: 'anydb_int::Uint64',
      raw: 'u64',
      bits: 64,
      bytes: 8,
      align: 'double',
      pass: 'value',
      signed: false,
      num_as: 'i128',
      min: 0n,
      max: 18446744073709551615n
    },
    {
      sql: 'i128',
      rust: 'I128',
      core: 'anydb_int::Int128',
      raw: 'i128',
      bits: 128,
      bytes: 16,
      align: 'double',
      pass: 'ref',
      signed: true,
      num_as: 'i128',
      min: -170141183460469231731687303715884105728n,
      max: 170141183460469231731687303715884105727n
    },
    {
      sql: 'u128',
      rust: 'U128',
      core: 'anydb_int::Uint128',
      raw: 'u128',
      bits: 128,
      bytes: 16,
      align: 'double',
      pass: 'ref',
      signed: false,
      num_as: 'u128',
      min: 0n,
      max: 340282366920938463463374607431768211455n
    }
  ],
  BUILTIN_LI = [
    {
      sql: 'int2',
      rust: 'i16',
      raw: 'i16',
      bits: 16,
      signed: true,
      min: -32768n,
      max: 32767n
    },
    {
      sql: 'int4',
      rust: 'i32',
      raw: 'i32',
      bits: 32,
      signed: true,
      min: -2147483648n,
      max: 2147483647n
    },
    {
      sql: 'int8',
      rust: 'i64',
      raw: 'i64',
      bits: 64,
      signed: true,
      min: -9223372036854775808n,
      max: 9223372036854775807n
    }
  ],
  INT_LI = [...EXT_LI, ...BUILTIN_LI],
  HASH_LI = [
    {
      sql: 'hash16',
      rust: 'Hash16',
      core: 'anydb_hash::Hash16',
      bytes: 16,
      uuid: true
    },
    {
      sql: 'hash32',
      rust: 'Hash32',
      core: 'anydb_hash::Hash32',
      bytes: 32,
      uuid: false
    }
  ],
  EXT_SET = new Set(EXT_LI.map((item) => item.rust)),
  I128_TYPE = EXT_LI.find((item) => item.sql === 'i128'),
  U128_TYPE = EXT_LI.find((item) => item.sql === 'u128'),
  pairPrefix = (left, right) => `${left.sql}_${right.sql}`,
  cmpFnName = (left, right) => `${pairPrefix(left, right)}_cmp`,
  castFnName = (left, right) => `${left.sql}_to_${right.sql}`,
  typeSqlBuild = (type) => {
    const line_li = [
      `CREATE TYPE ${type.sql};`,
      `CREATE FUNCTION ${type.sql}_in(cstring) RETURNS ${type.sql} IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', '${type.sql}_in_wrapper';`,
      `CREATE FUNCTION ${type.sql}_out(${type.sql}) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', '${type.sql}_out_wrapper';`,
      `CREATE FUNCTION ${type.sql}_recv(internal) RETURNS ${type.sql} IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', '${type.sql}_recv_wrapper';`,
      `CREATE FUNCTION ${type.sql}_send(${type.sql}) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', '${type.sql}_send_wrapper';`,
      `CREATE TYPE ${type.sql} (`,
      `  INPUT = ${type.sql}_in,`,
      `  OUTPUT = ${type.sql}_out,`,
      `  RECEIVE = ${type.sql}_recv,`,
      `  SEND = ${type.sql}_send,`,
      `  INTERNALLENGTH = ${type.bytes},`
    ]
    if (type.pass === 'value') line_li.push('  PASSEDBYVALUE,')
    line_li.push(`  ALIGNMENT = ${type.align},`, "  CATEGORY = 'N'", ');')
    return `\n${line_li.join('\n')}\n`
  },
  pairMacroBuild = (left, right) => {
    const prefix = pairPrefix(left, right),
      name_li = [
        'lt',
        'le',
        'eq',
        'ne',
        'ge',
        'gt',
        'cmp',
        'pl',
        'mi',
        'mul',
        'div',
        'mod',
        'and',
        'or',
        'xor'
      ].map((suffix) => `${prefix}_${suffix}`),
      cmp_part = name_li.slice(0, 7).join(', '),
      arith_part = name_li.slice(7, 12).join(', '),
      bit_part = name_li.slice(12).join(', ')
    if (left === right) {
      return {
        ref_li: [left.rust],
        code: [
          'define_int_pair!(',
          `  same ${left.rust}, ${left.raw},`,
          `  ${cmp_part},`,
          `  ${arith_part},`,
          `  ${bit_part}`,
          ');'
        ].join('\n')
      }
    }
    if (left.signed === right.signed) {
      const out = left.bits >= right.bits ? left : right
      return {
        ref_li: [left.rust, right.rust, out.rust],
        code: [
          'define_int_pair!(',
          `  wide ${left.rust}, ${right.rust} => ${out.rust}, ${out.raw},`,
          `  ${cmp_part},`,
          `  ${arith_part},`,
          `  ${bit_part}`,
          ');'
        ].join('\n')
      }
    }
    if (left.sql === 'u128') {
      return {
        ref_li: [left.rust, right.rust, U128_TYPE.rust],
        code: [
          'define_int_pair!(',
          `  u128_l ${left.rust}, ${right.rust} => ${U128_TYPE.rust},`,
          `  ${cmp_part},`,
          `  ${arith_part},`,
          `  ${bit_part}`,
          ');'
        ].join('\n')
      }
    }
    if (right.sql === 'u128') {
      return {
        ref_li: [left.rust, right.rust, U128_TYPE.rust],
        code: [
          'define_int_pair!(',
          `  u128_r ${left.rust}, ${right.rust} => ${U128_TYPE.rust},`,
          `  ${cmp_part},`,
          `  ${arith_part},`,
          `  ${bit_part}`,
          ');'
        ].join('\n')
      }
    }
    return {
      ref_li: [left.rust, right.rust, I128_TYPE.rust],
      code: [
        'define_int_pair!(',
        `  mixed_i128 ${left.rust}, ${right.rust} => ${I128_TYPE.rust},`,
        `  ${cmp_part},`,
        `  ${arith_part},`,
        `  ${bit_part}`,
        ');'
      ].join('\n')
    }
  },
  castMacroBuild = (source, target) => {
    const mode =
      source.min >= target.min && source.max <= target.max
        ? 'implicit widen'
        : source.signed === target.signed
          ? 'assignment checked'
          : 'explicit checked'
    return {
      ref_li: [source.rust, target.rust],
      code: `define_int_cast!(${mode} ${castFnName(source, target)}, ${source.rust} => ${target.rust});`
    }
  },
  intFileRender = (type) => {
    const sum_type = type.signed ? I128_TYPE : U128_TYPE,
      pair_li = [
        ...INT_LI.map((right) => [type, right]),
        ...BUILTIN_LI.map((left) => [left, type])
      ],
      cast_li = [
        ...INT_LI.filter((target) => target !== type).map((target) => [
          type,
          target
        ]),
        ...BUILTIN_LI.map((source) => [source, type])
      ],
      pair_block_li = pair_li.map(([left, right]) =>
        pairMacroBuild(left, right)
      ),
      cast_block_li = cast_li.map(([source, target]) =>
        castMacroBuild(source, target)
      ),
      import_set = new Set()
    if (sum_type.rust !== type.rust) import_set.add(sum_type.rust)
    for (const block of [...pair_block_li, ...cast_block_li]) {
      for (const name of block.ref_li) {
        if (EXT_SET.has(name) && name !== type.rust) import_set.add(name)
      }
    }
    const import_li = EXT_LI.map((item) => item.rust).filter((name) =>
        import_set.has(name)
      ),
      use_line_li = ['use pgrx::{AnyNumeric, PostgresType};']
    if (import_li.length === 1) {
      use_line_li.push(`use crate::int::${import_li[0]};`)
    } else if (import_li.length > 1) {
      use_line_li.push(`use crate::int::{${import_li.join(', ')}};`)
    }
    const sql_lit = JSON.stringify(typeSqlBuild(type)),
      type_def = [
        'define_int_type!(',
        `  mode = ${type.pass},`,
        `  sign = ${type.signed ? 'signed' : 'unsigned'},`,
        `  ty = ${type.rust},`,
        `  core = ${type.core},`,
        `  raw = ${type.raw},`,
        `  sql = "${type.sql}",`,
        `  sum_ty = ${sum_type.rust},`,
        `  sum_raw = ${sum_type.raw},`,
        `  num_as = ${type.num_as},`,
        `  type_sql = ${sql_lit},`,
        `  recv = ${type.sql}_recv,`,
        `  send = ${type.sql}_send,`,
        `  smaller = ${type.sql}_smaller,`,
        `  larger = ${type.sql}_larger,`,
        `  hash = ${type.sql}_hash,`,
        `  neg = ${type.sql}_neg,`,
        `  not = ${type.sql}_not,`,
        `  shl = ${type.sql}_shl,`,
        `  shr = ${type.sql}_shr,`,
        `  sum = ${type.sql}_sum,`,
        `  avg = ${type.sql}_avg_accum,`,
        `  to_f4 = ${type.sql}_to_float4,`,
        `  to_f8 = ${type.sql}_to_float8,`,
        `  to_num = ${type.sql}_to_numeric,`,
        `  f4_to = float4_to_${type.sql},`,
        `  f8_to = float8_to_${type.sql},`,
        ');'
      ].join('\n')
    return [
      RS_HEADER,
      '',
      ...use_line_li,
      '',
      type_def,
      '',
      pair_block_li.map((item) => item.code).join('\n\n'),
      '',
      cast_block_li.map((item) => item.code).join('\n'),
      ''
    ].join('\n')
  },
  hashTypeSqlBuild = (type) => {
    const line_li = [
      `CREATE TYPE ${type.sql};`,
      `CREATE FUNCTION ${type.sql}_in(cstring) RETURNS ${type.sql} IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', '${type.sql}_in_wrapper';`,
      `CREATE FUNCTION ${type.sql}_out(${type.sql}) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', '${type.sql}_out_wrapper';`,
      `CREATE FUNCTION ${type.sql}_recv(internal) RETURNS ${type.sql} IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', '${type.sql}_recv_wrapper';`,
      `CREATE FUNCTION ${type.sql}_send(${type.sql}) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', '${type.sql}_send_wrapper';`,
      `CREATE TYPE ${type.sql} (`,
      `  INPUT = ${type.sql}_in,`,
      `  OUTPUT = ${type.sql}_out,`,
      `  RECEIVE = ${type.sql}_recv,`,
      `  SEND = ${type.sql}_send,`,
      `  INTERNALLENGTH = ${type.bytes},`,
      '  ALIGNMENT = char,',
      '  STORAGE = plain,',
      "  CATEGORY = 'U'",
      ');'
    ]
    return `\n${line_li.join('\n')}\n`
  },
  hashFileRender = (type) => {
    const sql_lit = JSON.stringify(hashTypeSqlBuild(type)),
      line_li = [
        RS_HEADER,
        '',
        'use pgrx::PostgresType;',
        '',
        'define_hash_type!(',
        `  ty = ${type.rust},`,
        `  core = ${type.core},`,
        `  bytes = ${type.bytes},`,
        `  sql = "${type.sql}",`,
        `  type_sql = ${sql_lit},`,
        `  recv = ${type.sql}_recv,`,
        `  send = ${type.sql}_send,`,
        `  lt = ${type.sql}_lt,`,
        `  le = ${type.sql}_le,`,
        `  eq = ${type.sql}_eq,`,
        `  ne = ${type.sql}_ne,`,
        `  ge = ${type.sql}_ge,`,
        `  gt = ${type.sql}_gt,`,
        `  cmp = ${type.sql}_cmp,`,
        `  smaller = ${type.sql}_smaller,`,
        `  larger = ${type.sql}_larger,`,
        `  hash = ${type.sql}_hash,`,
        `  hash_ext = ${type.sql}_hash_extended,`,
        `  octet_len = ${type.sql}_octet_length,`,
        `  length = ${type.sql}_length,`,
        `  from_bytea = bytea_to_${type.sql},`,
        `  to_bytea = ${type.sql}_to_bytea,`,
        ');'
      ]
    if (type.uuid) {
      line_li.push(
        '',
        `define_hash_uuid_cast!(${type.rust}, uuid_to_${type.sql}, ${type.sql}_to_uuid);`
      )
    }
    line_li.push('')
    return line_li.join('\n')
  },
  sqlRender = (vector_sql) => {
    const line_li = [
      SQL_HEADER,
      '',
      '-- Unary operators: pgrx cannot declare a single-argument operator.',
      ...EXT_LI.map(
        (type) =>
          `CREATE OPERATOR - (PROCEDURE = ${type.sql}_neg, RIGHTARG = ${type.sql});`
      ),
      ...EXT_LI.map(
        (type) =>
          `CREATE OPERATOR ~ (PROCEDURE = ${type.sql}_not, RIGHTARG = ${type.sql});`
      ),
      '',
      '-- Aggregates.'
    ]
    for (const type of EXT_LI) {
      const sum = type.signed ? I128_TYPE : U128_TYPE
      line_li.push(
        `CREATE AGGREGATE sum(${type.sql}) (SFUNC = ${type.sql}_sum, STYPE = ${sum.sql});`,
        `CREATE AGGREGATE avg(${type.sql}) (SFUNC = ${type.sql}_avg_accum, STYPE = avgstate, FINALFUNC = avg_final);`,
        `CREATE AGGREGATE min(${type.sql}) (SFUNC = ${type.sql}_smaller, STYPE = ${type.sql}, SORTOP = <);`,
        `CREATE AGGREGATE max(${type.sql}) (SFUNC = ${type.sql}_larger, STYPE = ${type.sql}, SORTOP = >);`,
        `CREATE AGGREGATE bit_and(${type.sql}) (SFUNC = ${type.sql}_${type.sql}_and, STYPE = ${type.sql});`,
        `CREATE AGGREGATE bit_or(${type.sql}) (SFUNC = ${type.sql}_${type.sql}_or, STYPE = ${type.sql});`,
        `CREATE AGGREGATE bit_xor(${type.sql}) (SFUNC = ${type.sql}_${type.sql}_xor, STYPE = ${type.sql});`
      )
    }
    line_li.push(
      '',
      '-- Btree and hash operator classes in the shared integer families.'
    )
    for (const type of EXT_LI) {
      line_li.push(
        `CREATE OPERATOR CLASS ${type.sql}_ops DEFAULT FOR TYPE ${type.sql} USING btree FAMILY integer_ops AS`,
        '  OPERATOR 1 <,',
        '  OPERATOR 2 <=,',
        '  OPERATOR 3 =,',
        '  OPERATOR 4 >=,',
        '  OPERATOR 5 >,',
        `  FUNCTION 1 ${cmpFnName(type, type)}(${type.sql}, ${type.sql});`,
        `CREATE OPERATOR CLASS ${type.sql}_ops DEFAULT FOR TYPE ${type.sql} USING hash FAMILY integer_ops AS`,
        '  OPERATOR 1 =,',
        `  FUNCTION 1 ${type.sql}_hash(${type.sql});`
      )
    }
    const btree_entry_li = [],
      hash_entry_li = []
    for (const left of INT_LI) {
      for (const right of INT_LI) {
        if (
          left === right ||
          (!EXT_LI.includes(left) && !EXT_LI.includes(right))
        )
          continue
        btree_entry_li.push(
          `  OPERATOR 1 < (${left.sql}, ${right.sql})`,
          `  OPERATOR 2 <= (${left.sql}, ${right.sql})`,
          `  OPERATOR 3 = (${left.sql}, ${right.sql})`,
          `  OPERATOR 4 >= (${left.sql}, ${right.sql})`,
          `  OPERATOR 5 > (${left.sql}, ${right.sql})`,
          `  FUNCTION 1 ${cmpFnName(left, right)}(${left.sql}, ${right.sql})`
        )
        hash_entry_li.push(`  OPERATOR 1 = (${left.sql}, ${right.sql})`)
      }
    }
    line_li.push(
      '',
      '-- Cross-type family entries.',
      'ALTER OPERATOR FAMILY integer_ops USING btree ADD',
      `${btree_entry_li.join(',\n')};`,
      'ALTER OPERATOR FAMILY integer_ops USING hash ADD',
      `${hash_entry_li.join(',\n')};`,
      '',
      '-- Assignment casts from numeric via text I/O; float casts and numeric widening are direct C casts.',
      ...EXT_LI.map(
        (type) =>
          `CREATE CAST (numeric AS ${type.sql}) WITH INOUT AS ASSIGNMENT;`
      ),
      '',
      '-- Fixed-width binary hash operator classes, aggregates and text casts.'
    )
    for (const type of HASH_LI) {
      line_li.push(
        `CREATE AGGREGATE min(${type.sql}) (SFUNC = ${type.sql}_smaller, STYPE = ${type.sql}, SORTOP = <);`,
        `CREATE AGGREGATE max(${type.sql}) (SFUNC = ${type.sql}_larger, STYPE = ${type.sql}, SORTOP = >);`,
        `CREATE OPERATOR CLASS ${type.sql}_ops DEFAULT FOR TYPE ${type.sql} USING btree AS`,
        '  OPERATOR 1 <,',
        '  OPERATOR 2 <=,',
        '  OPERATOR 3 =,',
        '  OPERATOR 4 >=,',
        '  OPERATOR 5 >,',
        `  FUNCTION 1 ${type.sql}_cmp(${type.sql}, ${type.sql});`,
        `CREATE OPERATOR CLASS ${type.sql}_ops DEFAULT FOR TYPE ${type.sql} USING hash AS`,
        '  OPERATOR 1 =,',
        `  FUNCTION 1 ${type.sql}_hash(${type.sql}),`,
        `  FUNCTION 2 ${type.sql}_hash_extended(${type.sql}, bigint);`,
        `CREATE CAST (text AS ${type.sql}) WITH INOUT AS ASSIGNMENT;`,
        `CREATE CAST (${type.sql} AS text) WITH INOUT AS ASSIGNMENT;`
      )
    }
    line_li.push('', vector_sql.trimEnd(), '')
    return line_li.join('\n')
  },
  main = async () => {
    mkdirSync(INT_DIR, { recursive: true })
    const keep_set = new Set([
      'mod.rs',
      ...EXT_LI.map((type) => `${type.sql}.rs`)
    ])
    for (const name of readdirSync(INT_DIR)) {
      if (name.endsWith('.rs') && !keep_set.has(name)) {
        unlinkSync(join(INT_DIR, name))
      }
    }
    await Promise.all(
      EXT_LI.map((type) =>
        Bun.write(join(INT_DIR, `${type.sql}.rs`), intFileRender(type))
      )
    )
    const mod_text = [
      RS_HEADER,
      '',
      ...EXT_LI.map((type) => `mod ${type.sql};`),
      '',
      ...EXT_LI.map((type) => `pub use ${type.sql}::${type.rust};`),
      ''
    ].join('\n')
    await Bun.write(MOD_PATH, mod_text)

    mkdirSync(HASH_DIR, { recursive: true })
    const hash_keep_set = new Set([
      'mod.rs',
      ...HASH_LI.map((type) => `${type.sql}.rs`)
    ])
    for (const name of readdirSync(HASH_DIR)) {
      if (name.endsWith('.rs') && !hash_keep_set.has(name)) {
        unlinkSync(join(HASH_DIR, name))
      }
    }
    await Promise.all(
      HASH_LI.map((type) =>
        Bun.write(join(HASH_DIR, `${type.sql}.rs`), hashFileRender(type))
      )
    )
    const hash_mod_text = [
      RS_HEADER,
      '',
      ...HASH_LI.map((type) => `mod ${type.sql};`),
      '',
      ...HASH_LI.map((type) => `pub use ${type.sql}::${type.rust};`),
      ''
    ].join('\n')
    await Bun.write(HASH_MOD_PATH, hash_mod_text)

    const vector_sql = await Bun.file(VECTOR_SQL_PATH).text()
    await Bun.write(SQL_PATH, sqlRender(vector_sql))
  }

await main()
