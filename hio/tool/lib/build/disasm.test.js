import { expect, test } from 'bun:test'

import { atomicScan, blockParse } from './disasm.js'

test('follows direct tail-call branches on both architectures', () => {
  for (const [arch, branch, atomic] of [
    ['aarch64', 'b 0x20 <tail>', 'ldadd w0, w1, [x2]'],
    ['x86_64', 'jmp 0x20 <tail>', 'lock incl (%%rax)']
  ]) {
    const block_map = new Map([
      ['root', ['nop', branch]],
      ['tail', [atomic]]
    ])
    const { hit_li, visited_li } = atomicScan(block_map, ['root'], arch, 2)
    expect(hit_li).toHaveLength(1)
    expect(visited_li).toContain('tail')
  }
})

test('re-expands a block first reached at the depth limit', () => {
  const block_map = new Map([
    ['rootA', ['call 0x10 <mid>']],
    ['mid', ['call 0x20 <leaf>']],
    ['leaf', ['lock incl (%%rax)']]
  ])
  for (const symbol_li of [
    ['rootA', 'mid'],
    ['mid', 'rootA']
  ]) {
    expect(atomicScan(block_map, symbol_li, 'x86_64', 1).hit_li).toHaveLength(1)
  }
})

test('reports an unknown requested symbol', () => {
  const { missing_li, hit_li } = atomicScan(new Map(), ['absent'], 'x86_64', 2)
  expect(missing_li).toEqual(['absent'])
  expect(hit_li).toHaveLength(0)
})

test('exempts an outlined atomic only on an approved call edge', () => {
  const block_map = blockParse(`
0000 <hot_example>:
  0: bl 0x20 <__aarch64_ldadd8_relax>
  4: bl 0x30 <__aarch64_ldset8_rel>
0010 <drop_glue_6rustls>:
 10: bl 0x20 <__aarch64_ldadd8_relax>
0020 <__aarch64_ldadd8_relax>:
 20: ldadd x0, x1, [x2]
 24: ldxr x1, [x2]
 28: stxr w3, x1, [x2]
0030 <__aarch64_ldset8_rel>:
 30: ldsetl x0, x1, [x2]
`),
    foreign = 'drop_glue_6rustls',
    hot = 'hot_example',
    scan = (root_li) => atomicScan(block_map, root_li, 'aarch64', 2)
  expect(scan([foreign]).visited_li).toEqual([foreign])
  for (const root_li of [[hot], [hot, foreign], [foreign, hot]]) {
    expect(
      scan(root_li)
        .hit_li.map((hit) => hit.insn)
        .sort()
    ).toEqual([
      'ldadd x0, x1, [x2]',
      'ldsetl x0, x1, [x2]',
      'ldxr x1, [x2]',
      'stxr w3, x1, [x2]'
    ])
  }
})

test('matches LSE store aliases without ordinary stores', () => {
  const block_map = blockParse(`
0000000000000000 <_hot_example>:
  0: stadd x8, [x0]
  4: stsetl w8, [x0]
  8: stclrb w8, [x0]
  c: steorlh w8, [x0]
 10: stsmaxlb w8, [x0]
 14: stsminh w8, [x0]
 18: stumax x8, [x0]
 1c: stuminl x8, [x0]
 20: str x8, [x0]
 24: stp x8, x9, [x0]
 28: sturb w8, [x0]
`),
    { hit_li } = atomicScan(block_map, ['hot_example'], 'aarch64', 2)
  expect(hit_li.map((hit) => hit.insn.split(' ')[0])).toEqual([
    'stadd',
    'stsetl',
    'stclrb',
    'steorlh',
    'stsmaxlb',
    'stsminh',
    'stumax',
    'stuminl'
  ])
})

test('cold TLS and rustls exemptions require the exact caller and callee', () => {
  // Actual v0 labels from Linux musl and Darwin release builds.
  for (const [arch, call, caller, callee, atomic] of [
    [
      'x86_64',
      'callq',
      '_RNvNtNtNtNtCsftn4aW6Ylsi_3std3sys12thread_local11destructors10linux_like8register',
      '_RNvMNtNtNtNtCsftn4aW6Ylsi_3std3sys12thread_local3key4racyNtB2_7LazyKey9lazy_init',
      'lock'
    ],
    [
      'aarch64',
      'b',
      '__RINvNtCs4l6bmSOeGie_4core3ptr9drop_glueNtNtCsahqanp28iEW_6rustls5error5ErrorECsdpruuSnGNfX_12audit_atomic',
      '__RNvMsn_NtNtCskcw3O8LTha6_5alloc3rcs3arcINtB5_3ArcDNtNtCs4l6bmSOeGie_4core5error5ErrorNtNtBQ_6marker4SyncNtB1n_4SendEL_E9drop_slowCsahqanp28iEW_6rustls',
      'ldaddl x9, x8, [x8]'
    ]
  ]) {
    const block_map = blockParse(`
0000 <hot_setup>:
  0: ${call} 0x10 <${caller}>
0010 <${caller}>:
 10: ${call} 0x20 <${callee}>
0020 <${callee}>:
 20: ${atomic}
0030 <hot_direct>:
 30: ${call} 0x20 <${callee}>
0040 <other>:
 40: ${atomic}
0050 <drop_glue_6rustls_other>:
 50: ${call} 0x20 <${callee}>
`),
      scan = (root_li) => atomicScan(block_map, root_li, arch, 2).hit_li
    expect(scan(['hot_setup'])).toEqual([])
    for (const root_li of [
      ['hot_direct'],
      ['drop_glue_6rustls_other'],
      ['hot_setup', 'hot_direct'],
      ['hot_direct', 'hot_setup']
    ]) {
      expect(scan(root_li)).toEqual([{ symbol: callee, insn: atomic }])
    }
    // The same registrar or destructor still has its other calls audited.
    block_map.get(caller).push(call + ' 0x40 <other>')
    expect(scan(['hot_setup'])).toEqual([{ symbol: 'other', insn: atomic }])
  }
})
