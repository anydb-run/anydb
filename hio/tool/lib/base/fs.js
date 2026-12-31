// Filesystem helpers shared by the tool scripts.

import { access, copyFile, link, mkdtemp, rm, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const SIZE_UNIT = ['B', 'KB', 'MB', 'GB', 'TB']

export const tmpDirNew = (prefix) => mkdtemp(join(tmpdir(), prefix)),
  dirRm = (dir) => rm(dir, { recursive: true, force: true }),
  // A hard link avoids copying tens of megabytes per test binary; a scratch
  // directory on another filesystem is the one case that needs a real copy.
  linkOrCopy = async (src, dst) => {
    try {
      await link(src, dst)
    } catch (err) {
      if (err.code !== 'EXDEV') throw err
      await copyFile(src, dst)
    }
  },
  pathName = (path) => path.split(/[\\/]/).pop(),
  pathExist = async (path) => {
    try {
      await access(path)
      return true
    } catch {
      return false
    }
  },
  fileSize = async (path) => (await stat(path)).size,
  // Human-readable binary size with one decimal for every unit above bytes.
  byteText = (size) => {
    let value = size,
      unit = 0
    while (value >= 1024 && unit < SIZE_UNIT.length - 1) {
      value /= 1024
      ++unit
    }
    return (
      (unit === 0 ? String(value) : value.toFixed(1)) + ' ' + SIZE_UNIT[unit]
    )
  }
