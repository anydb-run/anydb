import { afterEach, describe, expect, test } from 'bun:test'
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import read from '@1-/read'
import {
  FDL_GEN_HEADER,
  fdlDirList,
  fdlGenArgParse,
  fdlGenModel
} from './fdlGen.js'

const TMP_PREFIX = join(tmpdir(), 'anydb-fdl-'),
  SCHEMA = `package demo;

message User [id = 100] {
  int64 id = 1;
  string name = 2;
}
`,
  dir_li = []

const tempDir = () => {
  const dir = mkdtempSync(TMP_PREFIX)
  dir_li.push(dir)
  return dir
}

const writeFdl = async (dir, name, text) => {
  const path = join(dir, name)
  await Bun.write(path, text)
  return path
}

afterEach(() => {
  for (const dir of dir_li) rmSync(dir, { recursive: true, force: true })
  dir_li.length = 0
})

describe('fdlDirList', () => {
  test('walks directories and keeps only fdl files', async () => {
    const dir = tempDir()
    mkdirSync(join(dir, 'nested'))
    await writeFdl(dir, 'a.fdl', SCHEMA)
    await writeFdl(dir, 'nested/b.fdl', SCHEMA)
    await writeFdl(dir, 'notes.txt', 'ignored')
    expect(fdlDirList(dir).length).toBe(2)
    expect(fdlDirList(join(dir, 'a.fdl'))).toEqual([join(dir, 'a.fdl')])
  })
})

describe('fdlGenArgParse', () => {
  test('accepts check mode and an output directory', async () => {
    const dir = tempDir(),
      input = await writeFdl(dir, 'a.fdl', SCHEMA),
      out_dir = join(dir, 'out'),
      parsed = fdlGenArgParse([input, out_dir, '--check'])
    expect(parsed.input).toBe(input)
    expect(parsed.out_dir).toBe(out_dir)
    expect(parsed.check).toBe(true)
  })

  test('rejects unknown options', () => {
    expect(() => fdlGenArgParse(['--nope'])).toThrow()
  })
})

describe('fdlGenModel', () => {
  test('generates a model and detects drift with --check', async () => {
    const dir = tempDir(),
      out_dir = join(dir, 'out'),
      input = await writeFdl(dir, 'model.fdl', SCHEMA),
      file_li = await fdlGenModel(input, out_dir, false)
    expect(file_li).toEqual([input])

    const out_path = join(out_dir, 'model.rs'),
      rust = await read(out_path)
    expect(rust.startsWith(FDL_GEN_HEADER)).toBe(true)
    expect(rust.includes('pub struct User')).toBe(true)

    const verified = await fdlGenModel(input, out_dir, true)
    expect(verified).toEqual([input])

    await Bun.write(
      input,
      SCHEMA + '\nmessage Extra [id = 101] {\n  int32 x = 1;\n}\n'
    )
    await expect(fdlGenModel(input, out_dir, true)).rejects.toThrow()
  })
})
