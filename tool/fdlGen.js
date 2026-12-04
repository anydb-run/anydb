#!/usr/bin/env -S bun
// Batch convert Apache Fory IDL files into Rust models.
//
// The `anydb_fdl` CLI performs parsing, validation and rendering. This wrapper
// scans the input tree, rejects duplicate output names and forwards `--check`
// so CI can detect generated files that drifted from their `.fdl` source.

import { basename, dirname, join, resolve } from 'node:path'
import { existsSync, readdirSync, statSync } from 'node:fs'

const ROOT = join(import.meta.dirname, '..'),
  DEFAULT_INPUT = join(import.meta.dirname, 'proto_fdl'),
  FDL_EXT = '.fdl',
  RS_EXT = '.rs',
  HEADER = "// DON'T EDIT , GEN BY anydb_fdl",
  USAGE = 'usage: fdlGen.js [input.fdl|dir] [out_dir] [--check]',
  HELP_ARG_LI = ['--help', '-h'],
  CHECK_ARG = '--check',
  OUT_ARG_LI = ['--out', '-o'],
  BIN_ARG_LI = ['--quiet', '-p', 'anydb_fdl', '--bin', 'fdl_gen']

const listFdl = (input) => {
  if (!statSync(input).isDirectory()) return [input]
  const file_li = [],
    pending_dir_li = [input]
  while (pending_dir_li.length) {
    const dir = pending_dir_li.pop()
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const path = join(dir, entry.name)
      if (entry.isDirectory()) pending_dir_li.push(path)
      else if (entry.name.endsWith(FDL_EXT)) file_li.push(path)
    }
  }
  return file_li.sort()
}

const parseArg = (arg_li) => {
  let input = null,
    out_dir = null,
    check = false,
    index = 0
  while (index < arg_li.length) {
    const arg = arg_li[index]
    if (HELP_ARG_LI.includes(arg)) return null
    if (arg === CHECK_ARG) check = true
    else if (OUT_ARG_LI.includes(arg)) {
      ++index
      out_dir = arg_li[index]
      if (!out_dir) throw new Error(arg + ' requires a directory')
    } else if (arg.startsWith('-')) throw new Error('unknown option ' + arg)
    else if (input === null) input = arg
    else if (out_dir === null) out_dir = arg
    else throw new Error('unexpected argument ' + arg)
    ++index
  }
  input = resolve(input ?? DEFAULT_INPUT)
  if (!existsSync(input)) throw new Error('input not found: ' + input)
  out_dir = resolve(
    out_dir ?? (statSync(input).isDirectory() ? input : dirname(input))
  )
  return { input, out_dir, check }
}

const outputPath = (out_dir, path) =>
  join(out_dir, basename(path, FDL_EXT) + RS_EXT)

const checkDuplicate = (out_dir, file_li) => {
  const seen = new Set()
  for (const path of file_li) {
    const out_path = outputPath(out_dir, path)
    if (seen.has(out_path))
      throw new Error('duplicate output path: ' + out_path)
    seen.add(out_path)
  }
}

const generateModel = async (input, out_dir, check = false) => {
  const file_li = listFdl(input)
  if (!file_li.length) throw new Error('no .fdl files found in ' + input)
  checkDuplicate(out_dir, file_li)
  const arg_li = ['cargo', 'run', ...BIN_ARG_LI, '--', input, out_dir]
  if (check) arg_li.push(CHECK_ARG)
  const proc = Bun.spawn(arg_li, {
    cwd: ROOT,
    stdout: 'inherit',
    stderr: 'inherit'
  })
  const status = await proc.exited
  if (status !== 0) throw new Error('fdl_gen failed with status ' + status)
  return file_li
}

if (import.meta.main) {
  const parsed = parseArg(process.argv.slice(2))
  if (parsed === null) console.log(USAGE)
  else {
    const { input, out_dir, check } = parsed,
      file_li = await generateModel(input, out_dir, check)
    console.log(
      (check ? 'verified ' : 'generated ') +
        file_li.length +
        ' model files in ' +
        out_dir
    )
  }
}

export const fdlDirList = listFdl,
  fdlGenArgParse = parseArg,
  fdlGenModel = generateModel,
  FDL_GEN_HEADER = HEADER
