import { expect, test } from 'bun:test'

import { unitEst } from './stat.js'

test('normalises every calibration batch and retried sample set', () => {
  const row = {
    work: 'msg',
    iter: 1000,
    cal_iter: 1 + 400 + 1000,
    retry_cnt: 1,
    lat_iter: 8,
    unit_li: [['batch', 4]]
  }
  const { op_cnt, unit } = unitEst(row)
  const total = 1 + 1401 + 2 * 15 * 1000 + 128 * 8
  expect(op_cnt).toBe(total)
  expect(unit).toBe(4 * total)
})

test('single-batch and older reports keep the same unit count', () => {
  const row = { work: 'op', iter: 1, lat_iter: 0 }
  expect(unitEst(row).unit).toBe(17)
  expect(unitEst({ ...row, cal_iter: 1 })).toEqual(unitEst(row))
})
