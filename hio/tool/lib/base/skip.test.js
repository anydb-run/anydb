import { expect, test } from 'bun:test'

import { pairSkip } from './skip.js'

const ok = (instr) => ({ instr, skipped: false }),
  skip = (reason) => ({ unit: '', skipped: true, skip_reason: reason })

test('a pair without skipped runs has no skip result', () => {
  expect(pairSkip([ok(1), ok(2)], [ok(3), ok(4)])).toBeUndefined()
})

test('a skipped run in any later round selects the whole pair', () => {
  const base_skip = skip('span too wide')
  expect(pairSkip([ok(1), base_skip], [ok(3), ok(4)])).toEqual([
    base_skip,
    ok(3)
  ])
  const cur_skip = skip('span too wide')
  expect(pairSkip([ok(1), ok(2)], [ok(3), cur_skip])).toEqual([ok(1), cur_skip])
})

test('both sides keep their own skipped run', () => {
  const base_skip = skip('base skip'),
    cur_skip = skip('cur skip')
  expect(pairSkip([ok(1), base_skip], [ok(2), cur_skip])).toEqual([
    base_skip,
    cur_skip
  ])
})
