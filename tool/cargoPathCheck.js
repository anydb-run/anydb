#!/usr/bin/env bun
import cargoPathCheck from './lib/cargoPathCheck.js'

const arg_li = process.argv.slice(2)
if (arg_li.some((arg) => arg !== '--local' && arg !== '--list')) {
  console.error('用法  ./tool/cargoPathCheck.js [--local] [--list]')
  process.exit(2)
}
const workspace_li = await cargoPathCheck(undefined, arg_li.includes('--local'))
if (arg_li.includes('--list')) console.log(workspace_li.join('\n'))
