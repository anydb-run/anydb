#!/usr/bin/env -S bun

import { mkdir, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import svg from '../../s3up/src/svg.js'
import { HOST_LI, PARITY_LI, SIZE_LI } from './data.js'
import { detailMd, existingUrlLi, overviewMd } from './mdGen.js'
import svgSize from './svgSize.js'
import svgSpeed from './svgSpeed.js'

const ROOT = join(import.meta.dirname, '../..'),
  ZH_DIR = join(ROOT, 'icode/i18n/zh'),
  BENCH_MD = join(ZH_DIR, 'bench.md'),
  DETAIL_MD = join(ZH_DIR, 'bench/detail.md'),
  arg_li = process.argv.slice(2),
  offline = arg_li.includes('--offline'),
  preview_idx = arg_li.indexOf('--preview'),
  preview_dir = preview_idx >= 0 ? arg_li[preview_idx + 1] : null,
  speed_svg = svgSpeed(HOST_LI),
  size_svg = svgSize(SIZE_LI),
  resolveUrl = async () => {
    if (preview_dir) {
      await mkdir(preview_dir, { recursive: true })
      await Promise.all([
        Bun.write(join(preview_dir, 'speed.svg'), speed_svg),
        Bun.write(join(preview_dir, 'size.svg'), size_svg)
      ])
      return ['', '']
    }
    if (offline) {
      const old_li = existingUrlLi(await readFile(BENCH_MD, 'utf8'))
      if (old_li.length >= 2) return [old_li[0], old_li[1]]
    }
    return Promise.all([svg(speed_svg), svg(size_svg)])
  },
  [speed_url, size_url] = await resolveUrl()

await mkdir(join(ZH_DIR, 'bench'), { recursive: true })
await Promise.all([
  Bun.write(BENCH_MD, overviewMd(HOST_LI, SIZE_LI, speed_url, size_url)),
  Bun.write(DETAIL_MD, detailMd(HOST_LI, SIZE_LI, PARITY_LI))
])

if (preview_dir) {
  console.log('preview_dir=' + preview_dir)
} else {
  console.log('speed_svg=' + speed_url)
  console.log('size_svg=' + size_url)
}
