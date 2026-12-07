#!/usr/bin/env -S bun

// Generates the operator matrix, casts and aggregate definitions from one
// type table. Run from any directory; paths resolve through import.meta.dirname.

import { existsSync, readdirSync, unlinkSync } from 'node:fs'
import { join } from 'node:path'

const DIR = import.meta.dirname,
  PART_DIR = join(DIR, '..', 'src', 'matrix'),
  RS_PATH = join(PART_DIR, 'generated.rs'),
  MOD_PATH = join(PART_DIR, 'mod.rs'),
  SQL_PATH = join(DIR, '..', 'sql', 'anydb_pgext.sql'),
  PART_MAX_LINE = 760,
  PART_NAME_RE = /^part_\d{3}\.rs$/,
  SCALAR_LI = ['I8', 'I128', 'U8', 'U16', 'U32', 'U64', 'U128'],
  // Type categories.
  KIND_INT = 0,
  KIND_FLOAT = 1,
  KIND_NUMERIC = 2,
  // Cast contexts; 0 and 1 are the contexts pgrx can name.
  CAST_IMPLICIT = 0,
  CAST_ASSIGNMENT = 1,
  CAST_EXPLICIT = 2,
  CAST_SQL_LI = ['implicit', 'assignment', 'explicit'],
  EXT_LI = [
    {
      sql: 'i8',
      rust: 'I8',
      bits: 8,
      signed: true,
      kind: KIND_INT,
      ext: true,
      min: -128n,
      max: 127n
    },
    {
      sql: 'u8',
      rust: 'U8',
      bits: 8,
      signed: false,
      kind: KIND_INT,
      ext: true,
      min: 0n,
      max: 255n
    },
    {
      sql: 'u16',
      rust: 'U16',
      bits: 16,
      signed: false,
      kind: KIND_INT,
      ext: true,
      min: 0n,
      max: 65535n
    },
    {
      sql: 'u32',
      rust: 'U32',
      bits: 32,
      signed: false,
      kind: KIND_INT,
      ext: true,
      min: 0n,
      max: 4294967295n
    },
    {
      sql: 'u64',
      rust: 'U64',
      bits: 64,
      signed: false,
      kind: KIND_INT,
      ext: true,
      min: 0n,
      max: 18446744073709551615n
    },
    {
      sql: 'i128',
      rust: 'I128',
      bits: 128,
      signed: true,
      kind: KIND_INT,
      ext: true,
      min: -170141183460469231731687303715884105728n,
      max: 170141183460469231731687303715884105727n
    },
    {
      sql: 'u128',
      rust: 'U128',
      bits: 128,
      signed: false,
      kind: KIND_INT,
      ext: true,
      min: 0n,
      max: 340282366920938463463374607431768211455n
    }
  ],
  BUILTIN_INT_LI = [
    {
      sql: 'int2',
      rust: 'i16',
      bits: 16,
      signed: true,
      kind: KIND_INT,
      min: -32768n,
      max: 32767n
    },
    {
      sql: 'int4',
      rust: 'i32',
      bits: 32,
      signed: true,
      kind: KIND_INT,
      min: -2147483648n,
      max: 2147483647n
    },
    {
      sql: 'int8',
      rust: 'i64',
      bits: 64,
      signed: true,
      kind: KIND_INT,
      min: -9223372036854775808n,
      max: 9223372036854775807n
    }
  ],
  FLOAT_LI = [
    { sql: 'float4', rust: 'f32', kind: KIND_FLOAT },
    { sql: 'float8', rust: 'f64', kind: KIND_FLOAT }
  ],
  NUMERIC = { sql: 'numeric', rust: 'AnyNumeric', kind: KIND_NUMERIC },
  INT_LI = [...EXT_LI, ...BUILTIN_INT_LI],
  ALL_LI = [...INT_LI, ...FLOAT_LI, NUMERIC],
  I128_TYPE = EXT_LI.find((type) => type.sql === 'i128'),
  U128_TYPE = EXT_LI.find((type) => type.sql === 'u128'),
  CMP_LI = [
    {
      sym: '<',
      suffix: 'lt',
      negator: '>=',
      commut: '>',
      restrict: 'scalarltsel',
      join: 'scalarltjoinsel'
    },
    {
      sym: '<=',
      suffix: 'le',
      negator: '>',
      commut: '>=',
      restrict: 'scalarltsel',
      join: 'scalarltjoinsel'
    },
    {
      sym: '=',
      suffix: 'eq',
      negator: '<>',
      commut: '=',
      restrict: 'eqsel',
      join: 'eqjoinsel',
      flag: true
    },
    {
      sym: '<>',
      suffix: 'ne',
      negator: '=',
      commut: '<>',
      restrict: 'neqsel',
      join: 'neqjoinsel'
    },
    {
      sym: '>=',
      suffix: 'ge',
      negator: '<',
      commut: '<=',
      restrict: 'scalargtsel',
      join: 'scalargtjoinsel'
    },
    {
      sym: '>',
      suffix: 'gt',
      negator: '<=',
      commut: '<',
      restrict: 'scalargtsel',
      join: 'scalargtjoinsel'
    }
  ],
  ARITH_LI = [
    {
      sym: '+',
      suffix: 'pl',
      signed: 'add',
      unsigned: 'add_u128',
      float: 'add',
      commut: true
    },
    {
      sym: '-',
      suffix: 'mi',
      signed: 'sub',
      unsigned: 'sub_u128',
      float: 'sub'
    },
    {
      sym: '*',
      suffix: 'mul',
      signed: 'mul',
      unsigned: 'mul_u128',
      float: 'mul',
      commut: true
    },
    {
      sym: '/',
      suffix: 'div',
      signed: 'div',
      unsigned: 'div_u128',
      float: 'div'
    },
    {
      sym: '%',
      suffix: 'mod',
      signed: 'rem',
      unsigned: 'rem_u128',
      float: 'rem'
    }
  ],
  BIT_LI = [
    { sym: '&', rust: '&', suffix: 'and', method: 'bit_and', commut: true },
    { sym: '|', rust: '|', suffix: 'or', method: 'bit_or', commut: true },
    { sym: '#', rust: '^', suffix: 'xor', method: 'bit_xor', commut: true }
  ],
  FLOAT_TARGET_LI = ['float4', 'float8', 'numeric'],
  isInt = (type) => type.kind === KIND_INT,
  isFloat = (type) => type.kind === KIND_FLOAT,
  isNumeric = (type) => type.kind === KIND_NUMERIC,
  isExt = (type) => type.ext === true,
  pairName = (left, right) => `${left.sql}_${right.sql}`,
  fnName = (left, right, suffix) => `${pairName(left, right)}_${suffix}`,
  cmpName = (left, right) => `${pairName(left, right)}_cmp`,
  castName = (left, right) => `${left.sql}_to_${right.sql}`,
  opAttr = () => '#[pgrx::pg_operator(immutable, parallel_safe, strict)]',
  externAttr = () => '#[pgrx::pg_extern(immutable, strict, parallel_safe)]',
  externLoose = () => '#[pgrx::pg_extern(immutable, parallel_safe)]',
  opnameAttr = (sym) => `#[pgrx::opname(${sym})]`,
  f64Of = (type, name) =>
    isFloat(type)
      ? type.rust === 'f64'
        ? name
        : `f64::from(${name})`
      : `${name}.f64_value()`,
  f32Of = (type, name) => (isFloat(type) ? name : `${name}.f64_value() as f32`),
  numericOf = (type, name) => (isNumeric(type) ? name : `${name}.numeric()`),
  commonInt = (left, right) => {
    if (left.signed === right.signed) {
      return left.bits >= right.bits ? left : right
    }
    const unsigned = left.signed ? right : left
    return unsigned.bits === 128 ? U128_TYPE : I128_TYPE
  },
  emitFn = (attrLi, name, argLi, ret, bodyLi) =>
    `${attrLi.join('\n')}\nfn ${name}(${argLi.join(', ')}) -> ${ret} {\n${bodyLi.map((line) => `  ${line}`).join('\n')}\n}`,
  cmpBody = (op, left, right) => {
    if (isInt(left) && isInt(right)) {
      return [`op::${op.suffix}(left, right)`]
    }
    if (isFloat(left) || isFloat(right)) {
      return [
        `op::f64_${op.suffix}(${f64Of(left, 'left')}, ${f64Of(right, 'right')})`
      ]
    }
    return [
      `${numericOf(left, 'left')} ${op.sym === '=' ? '==' : op.sym === '<>' ? '!=' : op.sym} ${numericOf(right, 'right')}`
    ]
  },
  cmpAttrLi = (op, left, right) => {
    const attrLi = [
      opAttr(),
      opnameAttr(op.sym),
      `#[pgrx::negator(${op.negator})]`,
      `#[pgrx::commutator(${op.commut})]`
    ]
    if (isInt(left) && isInt(right)) {
      attrLi.push(
        `#[pgrx::restrict(${op.restrict})]`,
        `#[pgrx::join(${op.join})]`
      )
      if (op.flag) {
        attrLi.push('#[pgrx::hashes]', '#[pgrx::merges]')
      }
    }
    return attrLi
  },
  arithBody = (op, left, right) => {
    if (isInt(left) && isInt(right)) {
      const target = commonInt(left, right),
        conv = target.signed ? 'i128_value' : 'u128_value',
        wrap = target.signed ? 'from_i128' : 'from_u128',
        func = target.signed ? op.signed : op.unsigned
      return [
        `op::${wrap}::<${target.rust}>(op::${func}(left.${conv}(), right.${conv}()))`
      ]
    }
    if (isFloat(left) || isFloat(right)) {
      const target = isFloat(left) ? left : right,
        conv = target.rust === 'f32' ? f32Of : f64Of
      return [
        `op::${target.rust}_${op.float}(${conv(left, 'left')}, ${conv(right, 'right')})`
      ]
    }
    return [`${numericOf(left, 'left')} ${op.sym} ${numericOf(right, 'right')}`]
  },
  arithAttrLi = (op) => {
    const attrLi = [opAttr(), opnameAttr(op.sym)]
    if (op.commut) attrLi.push(`#[pgrx::commutator(${op.sym})]`)
    return attrLi
  },
  bitBody = (op, target) =>
    target.bits === 128 && !target.signed
      ? [
          `op::from_u128::<${target.rust}>(left.bit_u128() ${op.rust} right.bit_u128())`
        ]
      : [
          `let left = op::cast::<${target.rust}>(left);`,
          `let right = op::cast::<${target.rust}>(right);`,
          `left.${op.method}(right)`
        ],
  hashBody = () => ['op::hash32(value.core())']

const emitPair = (left, right) => {
  const outLi = []
  for (const op of CMP_LI) {
    outLi.push(
      emitFn(
        cmpAttrLi(op, left, right),
        fnName(left, right, op.suffix),
        [`left: ${left.rust}`, `right: ${right.rust}`],
        'bool',
        cmpBody(op, left, right)
      )
    )
  }
  if (isInt(left) && isInt(right)) {
    outLi.push(
      emitFn(
        [externAttr()],
        cmpName(left, right),
        [`left: ${left.rust}`, `right: ${right.rust}`],
        'i32',
        ['op::order(left, right)']
      )
    )
  }
  for (const op of ARITH_LI) {
    const target =
      isInt(left) && isInt(right)
        ? commonInt(left, right)
        : isFloat(left) || isFloat(right)
          ? isFloat(left)
            ? left
            : right
          : NUMERIC
    outLi.push(
      emitFn(
        arithAttrLi(op),
        fnName(left, right, op.suffix),
        [`left: ${left.rust}`, `right: ${right.rust}`],
        target.rust,
        arithBody(op, left, right)
      )
    )
  }
  if (isInt(left) && isInt(right)) {
    const target = commonInt(left, right)
    for (const op of BIT_LI) {
      outLi.push(
        emitFn(
          [opAttr(), opnameAttr(op.sym), `#[pgrx::commutator(${op.sym})]`],
          fnName(left, right, op.suffix),
          [`left: ${left.rust}`, `right: ${right.rust}`],
          target.rust,
          bitBody(op, target)
        )
      )
    }
  }
  return outLi
}

const emitExtSupport = (type) => {
  const sum = type.signed ? I128_TYPE : U128_TYPE,
    wrap = type.signed ? 'from_i128' : 'from_u128',
    conv = type.signed ? 'i128_value' : 'u128_value',
    add = type.signed ? 'add' : 'add_u128'
  return [
    emitFn(
      [externAttr()],
      `${type.sql}_smaller`,
      [`left: ${type.rust}`, `right: ${type.rust}`],
      type.rust,
      ['if op::lt(left, right) { left } else { right }']
    ),
    emitFn(
      [externAttr()],
      `${type.sql}_larger`,
      [`left: ${type.rust}`, `right: ${type.rust}`],
      type.rust,
      ['if op::gt(left, right) { left } else { right }']
    ),
    emitFn(
      [externAttr()],
      `${type.sql}_hash`,
      [`value: ${type.rust}`],
      'i32',
      hashBody()
    ),
    emitFn(
      [externAttr()],
      `${type.sql}_neg`,
      [`value: ${type.rust}`],
      type.rust,
      [`op::from_i128::<${type.rust}>(op::neg(value.i128_value()))`]
    ),
    emitFn(
      [externAttr()],
      `${type.sql}_not`,
      [`value: ${type.rust}`],
      type.rust,
      ['value.bit_not()']
    ),
    emitFn(
      [opAttr(), opnameAttr('<<')],
      `${type.sql}_shl`,
      [`value: ${type.rust}`, 'shift: i32'],
      type.rust,
      [`${type.rust}::from_core(op::shl(value.core(), shift))`]
    ),
    emitFn(
      [opAttr(), opnameAttr('>>')],
      `${type.sql}_shr`,
      [`value: ${type.rust}`, 'shift: i32'],
      type.rust,
      [`${type.rust}::from_core(op::shr(value.core(), shift))`]
    ),
    emitFn(
      [externLoose()],
      `${type.sql}_sum`,
      [`state: Option<${sum.rust}>`, `value: Option<${type.rust}>`],
      `Option<${sum.rust}>`,
      [
        'match (state, value) {',
        '  (None, None) => None,',
        '  (Some(state), None) => Some(state),',
        `  (None, Some(value)) => Some(op::${wrap}::<${sum.rust}>(value.${conv}())),`,
        `  (Some(state), Some(value)) => Some(op::${wrap}::<${sum.rust}>(op::${add}(\n      state.${conv}(),\n      value.${conv}(),\n    ))),`,
        '}'
      ]
    ),
    emitFn(
      [externLoose()],
      `${type.sql}_avg_accum`,
      ['state: Option<AvgState>', `value: Option<${type.rust}>`],
      'AvgState',
      [
        'let mut state = state.unwrap_or_default();',
        'if let Some(value) = value {',
        '  state.push(value.numeric());',
        '}',
        'state'
      ]
    )
  ]
}

const importLiOf = (text) => {
    const importLi = []
    if (/\bAnyNumeric\b/.test(text))
      importLi.push('use pgrx::AnyNumeric;', '')
    const crateLi = []
    if (/\bAvgState\b/.test(text)) crateLi.push('aggregate::AvgState')
    const opLi = []
    if (text.includes('op::')) opLi.push('self')
    if (/\.(bit_u128|bit_and|bit_or|bit_xor|bit_not)\(/.test(text))
      opLi.push('BitValue as _')
    if (/\.(i128_value|u128_value|f64_value|numeric)\(/.test(text))
      opLi.push('IntValue as _')
    if (opLi.length === 1 && opLi[0] === 'self') crateLi.push('op')
    else if (opLi.length === 1) crateLi.push(`op::${opLi[0]}`)
    else if (opLi.length > 1) crateLi.push(`op::{${opLi.join(', ')}}`)
    const scalarLi = SCALAR_LI.filter(
      (name) => new RegExp(`\\b${name}\\b`).test(text)
    )
    if (scalarLi.length === 1) crateLi.push(`scalar::${scalarLi[0]}`)
    else if (scalarLi.length > 1)
      crateLi.push(`scalar::{${scalarLi.join(', ')}}`)
    const crateLine = `use crate::{${crateLi.join(', ')}};`,
      nested = crateLi.some((item) => item.includes('{'))
    if (crateLi.length === 1) importLi.push(`use crate::${crateLi[0]};`)
    else if (crateLi.length > 1 && !nested && crateLine.length <= 100)
      importLi.push(crateLine)
    else if (crateLi.length > 1)
      importLi.push(
        'use crate::{',
        ...crateLi.map((item) => `  ${item},`),
        '};'
      )
    return importLi
  },
  partRender = (unitTextLi) => {
    const body = unitTextLi.join('\n\n'),
      importLi = importLiOf(body),
      headLi = ['// Generated by tool/genMatrix.js. Do not edit by hand.']
    if (importLi.length > 0) headLi.push('', ...importLi)
    return `${headLi.join('\n')}\n\n${body}\n`
  },
  lineCnt = (text) => text.split('\n').length - 1

const unitLi = []
for (const left of ALL_LI) {
  for (const right of ALL_LI) {
    if (!isExt(left) && !isExt(right)) continue
    unitLi.push(...emitPair(left, right))
  }
}

for (const type of EXT_LI) {
  unitLi.push(...emitExtSupport(type))
}

const castContext = (source, target) => {
    if (source.min >= target.min && source.max <= target.max)
      return CAST_IMPLICIT
    return source.signed === target.signed ? CAST_ASSIGNMENT : CAST_EXPLICIT
  },
  castAttr = (source, target) => {
    const context = castContext(source, target)
    // pgrx only names the two wider contexts; the default is explicit.
    return context === CAST_EXPLICIT
      ? '#[pgrx::pg_cast(immutable, strict)]'
      : `#[pgrx::pg_cast(${CAST_SQL_LI[context]}, immutable, strict)]`
  }

for (const left of INT_LI) {
  for (const right of INT_LI) {
    if (left === right || (!isExt(left) && !isExt(right))) continue
    unitLi.push(
      emitFn(
        [castAttr(left, right)],
        castName(left, right),
        [`value: ${left.rust}`],
        right.rust,
        [`op::cast::<${right.rust}>(value)`]
      )
    )
  }
}

// Pack the units into fixed line-budget shards. Every shard recomputes the
// imports its own subset needs, so no `unused_imports` warning can appear.
const partLi = []
let curLi = []
for (const unit of unitLi) {
  const nextLi = [...curLi, unit]
  if (lineCnt(partRender(nextLi)) <= PART_MAX_LINE) {
    curLi = nextLi
    continue
  }
  if (curLi.length === 0) throw new Error(`one generated unit exceeds ${PART_MAX_LINE} lines`)
  partLi.push(curLi)
  curLi = [unit]
}
if (curLi.length > 0) partLi.push(curLi)

for (const name of readdirSync(PART_DIR)) {
  if (PART_NAME_RE.test(name)) unlinkSync(join(PART_DIR, name))
}
if (existsSync(RS_PATH)) unlinkSync(RS_PATH)

const partNameLi = []
for (const [index, part] of partLi.entries()) {
  const name = `part_${String(index + 1).padStart(3, '0')}`
  partNameLi.push(name)
  await Bun.write(join(PART_DIR, `${name}.rs`), partRender(part))
}

await Bun.write(
  MOD_PATH,
  `//! Static integer operator, cast and aggregate matrix.
//!
//! \`tool/genMatrix.js\` owns every \`part_*\` shard below. Each holds direct
//! static operator, cast and aggregate symbols, so dispatch stays O(1) and no
//! runtime lookup table or extra binary initialization is added.

${partNameLi.map((name) => `mod ${name};`).join('\n')}
`
)

const sqlLi = [
  '-- Generated by tool/genMatrix.js. Do not edit by hand.',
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
  sqlLi.push(
    `CREATE AGGREGATE sum(${type.sql}) (SFUNC = ${type.sql}_sum, STYPE = ${sum.sql});`,
    `CREATE AGGREGATE avg(${type.sql}) (SFUNC = ${type.sql}_avg_accum, STYPE = avgstate, FINALFUNC = avg_final);`,
    `CREATE AGGREGATE min(${type.sql}) (SFUNC = ${type.sql}_smaller, STYPE = ${type.sql}, SORTOP = <);`,
    `CREATE AGGREGATE max(${type.sql}) (SFUNC = ${type.sql}_larger, STYPE = ${type.sql}, SORTOP = >);`,
    `CREATE AGGREGATE bit_and(${type.sql}) (SFUNC = ${type.sql}_${type.sql}_and, STYPE = ${type.sql});`,
    `CREATE AGGREGATE bit_or(${type.sql}) (SFUNC = ${type.sql}_${type.sql}_or, STYPE = ${type.sql});`,
    `CREATE AGGREGATE bit_xor(${type.sql}) (SFUNC = ${type.sql}_${type.sql}_xor, STYPE = ${type.sql});`
  )
}

sqlLi.push(
  '',
  '-- Btree and hash operator classes in the shared integer families.'
)
for (const type of EXT_LI) {
  sqlLi.push(
    `CREATE OPERATOR CLASS ${type.sql}_ops DEFAULT FOR TYPE ${type.sql} USING btree FAMILY integer_ops AS`,
    '  OPERATOR 1 <,',
    '  OPERATOR 2 <=,',
    '  OPERATOR 3 =,',
    '  OPERATOR 4 >=,',
    '  OPERATOR 5 >,',
    `  FUNCTION 1 ${cmpName(type, type)}(${type.sql}, ${type.sql});`,
    `CREATE OPERATOR CLASS ${type.sql}_ops DEFAULT FOR TYPE ${type.sql} USING hash FAMILY integer_ops AS`,
    '  OPERATOR 1 =,',
    `  FUNCTION 1 ${type.sql}_hash(${type.sql});`
  )
}

const btreeEntryLi = [],
  hashEntryLi = []
for (const left of INT_LI) {
  for (const right of INT_LI) {
    if (left === right || (!isExt(left) && !isExt(right))) continue
    btreeEntryLi.push(
      `  OPERATOR 1 < (${left.sql}, ${right.sql})`,
      `  OPERATOR 2 <= (${left.sql}, ${right.sql})`,
      `  OPERATOR 3 = (${left.sql}, ${right.sql})`,
      `  OPERATOR 4 >= (${left.sql}, ${right.sql})`,
      `  OPERATOR 5 > (${left.sql}, ${right.sql})`,
      `  FUNCTION 1 ${cmpName(left, right)}(${left.sql}, ${right.sql})`
    )
    hashEntryLi.push(`  OPERATOR 1 = (${left.sql}, ${right.sql})`)
  }
}

sqlLi.push(
  '',
  '-- Cross-type family entries.',
  'ALTER OPERATOR FAMILY integer_ops USING btree ADD',
  `${btreeEntryLi.join(',\n')};`,
  'ALTER OPERATOR FAMILY integer_ops USING hash ADD',
  `${hashEntryLi.join(',\n')};`,
  '',
  '-- Lossy text casts to and from the arbitrary-precision and float types.'
)
for (const type of EXT_LI) {
  for (const target of FLOAT_TARGET_LI) {
    const context = target === NUMERIC.sql ? 'IMPLICIT' : 'ASSIGNMENT'
    sqlLi.push(
      `CREATE CAST (${type.sql} AS ${target}) WITH INOUT AS ${context};`
    )
    sqlLi.push(
      `CREATE CAST (${target} AS ${type.sql}) WITH INOUT AS ASSIGNMENT;`
    )
  }
}

// The `vector` type, its operators and its casts come from pgrx attributes in
// `src/vector.rs`; only its operator classes and text cast need hand-written
// SQL. Appending the fragment keeps every finalize statement in one script.
const VECTOR_SQL_PATH = join(DIR, '..', 'sql', 'anydb_vector.sql'),
  vectorSql = await Bun.file(VECTOR_SQL_PATH).text()

await Bun.write(SQL_PATH, `${sqlLi.join('\n')}\n\n${vectorSql}`)
