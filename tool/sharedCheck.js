#!/usr/bin/env bun
import { resolve } from 'node:path'
import module_li from '../conf/modules.js'
import * as shared from '../conf/shared.js'
import sharedCheck from './lib/sharedCheck.js'

const { LINK_LI = [], PATCH_LI, SOURCE_LI } = shared
const arg_li = process.argv.slice(2)
let worktree = false,
  source_root = ''
while (arg_li.length) {
  const arg = arg_li.shift()
  if (arg === '--worktree') worktree = true
  else if (arg === '--source-root' && arg_li[0] && !arg_li[0].startsWith('--'))
    source_root = arg_li.shift()
  else {
    console.error(
      '用法  ./tool/sharedCheck.js [--worktree] [--source-root <独立发布仓所在目录>]'
    )
    process.exit(2)
  }
}
const count = sharedCheck(
  resolve(import.meta.dirname, '..'),
  module_li,
  SOURCE_LI,
  PATCH_LI,
  worktree,
  source_root,
  undefined,
  LINK_LI
)
console.log(
  worktree
    ? '工作区核对通过，尚未检查主仓历史'
    : '共享库提交、历史与工作区核对通过',
  SOURCE_LI.length,
  '个库',
  count,
  '个文件',
  PATCH_LI.length,
  '处已登记差异',
  ...(LINK_LI.length ? [LINK_LI.length, '处已登记链接迁移'] : [])
)
