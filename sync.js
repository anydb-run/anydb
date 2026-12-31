#!/usr/bin/env bun
import { syncRuntime } from './tool/lib/sync.js'

const args = process.argv.slice(2)
if (args.length > 1 || (args.length && args[0] !== '--dry-run')) {
  console.error('用法  ./sync.js [--dry-run]')
  process.exitCode = 2
} else {
  try {
    console.log(await syncRuntime(undefined, args.length === 1))
  } catch (error) {
    console.error(error.message)
    process.exitCode = 1
  }
}
