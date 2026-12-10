#!/usr/bin/env -S bun
// Generates the compile-time Valkey command catalogue from the upstream
// `commands/*.json` files. The output is deterministic, so running the script
// twice produces byte-identical modules.

import { existsSync } from 'node:fs'
import { readdir, unlink } from 'node:fs/promises'
import { join } from 'node:path'
import read from '@1-/read'
import write from '@3-/write'

const ACL_CATEGORY_LI = [
    'ADMIN', 'BITMAP', 'BLOCKING', 'CONNECTION', 'DANGEROUS', 'FAST', 'GEO',
    'HASH', 'HYPERLOGLOG', 'KEYSPACE', 'LIST', 'PATHHASH', 'PUBSUB', 'READ',
    'SCRIPTING', 'SET', 'SLOW', 'SORTEDSET', 'STREAM', 'STRING', 'TRANSACTION',
    'WRITE',
  ],
  CMD_FLAG_LI = [
    'ALLOW_BUSY', 'ALL_DBS', 'ADMIN', 'ASKING', 'BLOCKING', 'DENYOOM', 'FAST',
    'LOADING', 'MAY_REPLICATE', 'NO_ASYNC_LOADING', 'NO_AUTH',
    'NO_MANDATORY_KEYS', 'NO_MULTI', 'NOSCRIPT', 'ONLY_SENTINEL', 'PROTECTED',
    'PUBSUB', 'READONLY', 'SENTINEL', 'SKIP_MONITOR', 'STALE',
    'TOUCHES_ARBITRARY_KEYS', 'WRITE',
  ],
  KEY_SPEC_FLAG_LI = [
    'ACCESS', 'DELETE', 'INCOMPLETE', 'INSERT', 'NOT_KEY', 'OW', 'RM', 'RO',
    'RW', 'UPDATE', 'VARIABLE_FLAGS',
  ],
  CHANNEL_FLAG_LI = ['PATTERN', 'PUBLISH', 'SUBSCRIBE', 'UNSUBSCRIBE'],
  // Channel and database rules are not part of the upstream JSON catalogue.
  CHANNEL_SPEC_MAP = new Map([
    ['SUBSCRIBE', ['SUBSCRIBE', 1, -1]],
    ['SSUBSCRIBE', ['SUBSCRIBE', 1, -1]],
    ['UNSUBSCRIBE', ['UNSUBSCRIBE', 1, -1]],
    ['SUNSUBSCRIBE', ['UNSUBSCRIBE', 1, -1]],
    ['PSUBSCRIBE', ['PATTERN|SUBSCRIBE', 1, -1]],
    ['PUNSUBSCRIBE', ['PATTERN|UNSUBSCRIBE', 1, -1]],
    ['PUBLISH', ['PUBLISH', 1, 1]],
    ['SPUBLISH', ['PUBLISH', 1, 1]],
  ]),
  DB_ID_MAP = new Map([
    ['SELECT', ['POSITION', [1]]],
    ['SWAPDB', ['POSITION', [1, 2]]],
    ['MOVE', ['POSITION', [2]]],
    ['COPY', ['KEYWORD', 'DB', 3]],
  ]),
  PROTO_DIR = join(import.meta.dirname, '..'),
  COMMAND_DIR = join(
    PROTO_DIR,
    '../../../../ref/protocol/valkey/src/commands'
  ),
  OUT_DIR = join(PROTO_DIR, 'src/command_table/data')

const fail = (msg) => {
    throw new Error(msg)
  },
  byteStr = (text) => {
    if (!/^[\x20-\x7e]*$/.test(text)) fail('non-ASCII command text: ' + text)
    return 'b"' + text.replaceAll('\\', '\\\\').replaceAll('"', '\\"') + '"'
  },
  uniqueSorted = (item_li) => [...new Set(item_li)].sort(),
  // `BitOr` is not usable in a const initializer, so the generator emits the
  // const `union` chain instead.
  flagExpr = (type, flag_li) =>
    flag_li.length === 0
      ? type + '::EMPTY'
      : flag_li
          .map((flag) => type + '::' + flag)
          .reduce((left, right) => left + '.union(' + right + ')'),
  checkFlagLi = (kind, flag_li, known_li) => {
    for (const flag of flag_li) {
      if (!known_li.includes(flag)) fail(kind + ': unknown flag ' + flag)
    }
  },
  beginSearchExpr = (begin) => {
    if (begin.index) return 'KeyBeginSearch::Index { pos: ' + begin.index.pos + ' }'
    if (begin.keyword) {
      return (
        'KeyBeginSearch::Keyword { keyword: ' +
        byteStr(begin.keyword.keyword) +
        ', start_from: ' +
        begin.keyword.startfrom +
        ' }'
      )
    }
    if ('unknown' in begin) return 'KeyBeginSearch::Unknown'
    fail('unknown begin_search: ' + JSON.stringify(begin))
  },
  keyFindExpr = (find) => {
    if (find.range) {
      return (
        'KeyFind::Range { last_key: ' +
        find.range.lastkey +
        ', step: ' +
        find.range.step +
        ', limit: ' +
        find.range.limit +
        ' }'
      )
    }
    if (find.keynum) {
      return (
        'KeyFind::KeyNum { key_num_idx: ' +
        find.keynum.keynumidx +
        ', first_key: ' +
        find.keynum.firstkey +
        ', step: ' +
        find.keynum.step +
        ' }'
      )
    }
    if ('unknown' in find) return 'KeyFind::Unknown'
    fail('unknown key_find: ' + JSON.stringify(find))
  },
  keySpecExpr = (key_spec_li = []) =>
    '&[' +
    key_spec_li
      .map((key_spec) => {
        const flag_li = uniqueSorted(key_spec.flags ?? [])
        checkFlagLi('key_specs.flags', flag_li, KEY_SPEC_FLAG_LI)
        return (
          'KeySpec { flags: ' +
          flagExpr('KeySpecFlags', flag_li) +
          ', begin_search: ' +
          beginSearchExpr(key_spec.begin_search) +
          ', key_find: ' +
          keyFindExpr(key_spec.find_keys) +
          ' }'
        )
      })
      .join(', ') +
    ']',
  channelSpecExpr = (name) => {
    const spec = CHANNEL_SPEC_MAP.get(name)
    if (!spec) return '&[]'
    const [flag_li, start, count] = spec,
      channel_flag_li = uniqueSorted(flag_li.split('|'))
    checkFlagLi('channel_specs.flags', channel_flag_li, CHANNEL_FLAG_LI)
    return (
      '&[ChannelSpec { flags: ' +
      flagExpr('ChannelFlags', channel_flag_li) +
      ', start: ' +
      start +
      ', count: ' +
      count +
      ' }]'
    )
  },
  dbIdExpr = (name) => {
    const meta = DB_ID_MAP.get(name)
    if (!meta) return 'DbIdArgs::None'
    const [kind, value, from] = meta
    if (kind === 'POSITION') return 'DbIdArgs::Position(&[' + value.join(', ') + '])'
    return 'DbIdArgs::Keyword { keyword: ' + byteStr(value) + ', from: ' + from + ' }'
  },
  commandSpecText = (name, desc) => {
    const acl_flag_li = uniqueSorted(desc.acl_categories ?? []),
      cmd_flag_li = uniqueSorted(desc.command_flags ?? [])
    checkFlagLi('acl_categories', acl_flag_li, ACL_CATEGORY_LI)
    checkFlagLi('command_flags', cmd_flag_li, CMD_FLAG_LI)
    return [
      '  CommandSpec {',
      '    name: ' + byteStr(name) + ',',
      '    arity: ' + desc.arity + ',',
      '    command_flags: ' +
        flagExpr(
          'CmdFlags',
          cmd_flag_li.map((flag) => 'CMD_' + flag)
        ) +
        ',',
      '    acl_cat: ' + flagExpr('AclCatFlags', acl_flag_li) + ',',
      '    key_spec_li: ' + keySpecExpr(desc.key_specs) + ',',
      '    channel_spec_li: ' + channelSpecExpr(name) + ',',
      '    db_id_args: ' + dbIdExpr(name) + ',',
      '  },',
    ].join('\n')
  },
  chunkText = (letter, spec_li) =>
    [
      '//! Generated command metadata for normalized names starting with `' +
        letter.toUpperCase() +
        '`.',
      '//!',
      '//! Generated by `tool/command_table_gen.js`; do not edit by hand.',
      '',
      'use crate::command_table::*;',
      '',
      '#[rustfmt::skip]',
      'pub(super) const SPEC: &[CommandSpec] = &[',
      spec_li
        .map(([name, desc]) => commandSpecText(name, desc))
        .join('\n'),
      '];',
      '',
    ].join('\n'),
  modText = (letter_li, chunk_map) => {
    const mod_li = letter_li.map((letter) => 'mod ' + letter + ';'),
      item_li = []
    for (const letter of letter_li) {
      const len = chunk_map.get(letter).length
      for (let idx = 0; idx < len; ++idx) {
        item_li.push('  ' + letter + '::SPEC[' + idx + '],')
      }
    }
    return [
      '//! Generated index of the static Valkey command table.',
      '//!',
      '//! Generated by `tool/command_table_gen.js`; do not edit by hand.',
      '',
      'use crate::command_table::CommandSpec;',
      '',
      ...mod_li,
      '',
      '#[rustfmt::skip]',
      'pub static COMMAND_SPEC_TABLE: &[CommandSpec] = &[',
      item_li.join('\n'),
      '];',
      '',
    ].join('\n')
  },
  commandLoad = async () => {
    const file_li = (await readdir(COMMAND_DIR))
        .filter((file) => file.endsWith('.json'))
        .sort(),
      spec_li = []
    for (const file of file_li) {
      const desc_li = JSON.parse(await read(join(COMMAND_DIR, file)))
      for (const [name, desc] of Object.entries(desc_li)) {
        const full_name = desc.container
          ? desc.container.toUpperCase() + '|' + name.toUpperCase()
          : name.toUpperCase()
        spec_li.push([full_name, desc])
      }
    }
    spec_li.sort((left, right) =>
      left[0] < right[0] ? -1 : left[0] > right[0] ? 1 : 0
    )
    return spec_li
  },
  specCheck = (spec_li) => {
    if (spec_li.length === 0) fail('no commands found in ' + COMMAND_DIR)
    for (let idx = 0; idx < spec_li.length; ++idx) {
      const [name, desc] = spec_li[idx]
      if (!/^[A-Z][A-Z0-9_|-]*$/.test(name)) fail('bad command name: ' + name)
      if (!Number.isInteger(desc.arity)) fail('bad arity for ' + name)
      if (idx > 0 && spec_li[idx - 1][0] === name) fail('duplicate command: ' + name)
    }
    for (const name of [...CHANNEL_SPEC_MAP.keys(), ...DB_ID_MAP.keys()]) {
      if (!spec_li.some(([known]) => known === name)) {
        fail('metadata names a missing command: ' + name)
      }
    }
  },
  chunkGroup = (spec_li) => {
    const group = new Map()
    for (const spec of spec_li) {
      const letter = spec[0][0].toLowerCase(),
        item_li = group.get(letter) ?? []
      item_li.push(spec)
      group.set(letter, item_li)
    }
    return group
  },
  staleRemove = async (keep_li) => {
    if (!existsSync(OUT_DIR)) return
    for (const file of await readdir(OUT_DIR)) {
      if (file.endsWith('.rs') && !keep_li.includes(file)) {
        await unlink(join(OUT_DIR, file))
      }
    }
  },
  main = async () => {
    const spec_li = await commandLoad()
    specCheck(spec_li)
    const chunk_map = chunkGroup(spec_li),
      letter_li = [...chunk_map.keys()].sort(),
      keep_li = ['mod.rs', ...letter_li.map((letter) => letter + '.rs')]
    await staleRemove(keep_li)
    for (const letter of letter_li) {
      write(join(OUT_DIR, letter + '.rs'), chunkText(letter, chunk_map.get(letter)))
    }
    write(join(OUT_DIR, 'mod.rs'), modText(letter_li, chunk_map))
    console.log('generated ' + spec_li.length + ' commands in ' + letter_li.length + ' chunks')
  }

await main()
