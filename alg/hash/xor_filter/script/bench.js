#!/usr/bin/env bun
// Regenerates the performance tables and SVG chart in i18n/zh/README.md.
//
// Usage:
//   ./bench.sh                 # run benchmarks, refresh docs
//   bun script/bench.js --skip-bench   # reuse target/criterion data

import { readFileSync, writeFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'

import { $ } from 'bun'

const ROOT = resolve(import.meta.dir, '..')
const README = join(ROOT, 'i18n', 'zh', 'README.md')
const LOCAL_SVG = join(ROOT, 'i18n', 'zh', 'bench.svg')
const N = 1_000_000
const PROBES = 100_000

const COLORS = {
  ikv: '#2563EB',
  xorf: '#F59E0B',
  xorfilter: '#10B981'
}

let uploadSvg = null
try {
  uploadSvg = (await import('@i18n.site/s3up/svg.js')).default
} catch (error) {
  try {
    const { default: minifySvg } = await import('@i18n.site/ext_minify/svg.js')
    const { default: put } = await import('@1-/s3/upload.js')
    const confPath = join(homedir(), '.config', 's3up.js')
    const [rawUrl, bucket, rawHost, id, sk, region = 'auto'] = (
      await import(pathToFileURL(confPath).href)
    ).default
    const base = (
      rawUrl.startsWith('http') ? rawUrl : `https://${rawUrl}`
    ).replace(/\/+$/, '')
    const host = new URL(
      rawHost.startsWith('http') ? rawHost : `https://${rawHost}`
    ).host
    const upload = put(id, sk, host, bucket, region)
    uploadSvg = async (text) => {
      const key = await upload(Buffer.from(await minifySvg(text)), 'bench.svg')
      return `${base}/${key}`
    }
  } catch (fallbackError) {
    console.warn(`upload unavailable, keeping SVG local: ${error.message}`)
  }
}

const ROWS = [
  {
    key: 'ikv_pre',
    name: 'xor_filter（预哈希）',
    en: 'xor_filter prehashed',
    short: 'xor_filter',
    bench: 'ikv_bf8_prehashed',
    stats: 'ikv Bf8',
    color: COLORS.ikv
  },
  {
    key: 'ikv_key',
    name: 'xor_filter（ihash key）',
    en: 'xor_filter ihash key',
    short: 'xor_filter key',
    bench: 'ikv_bf8_keys',
    stats: 'ikv Bf8',
    color: '#60A5FA',
    // Memory and false positives are filter properties, not API properties.
    memory: false
  },
  {
    key: 'ikv_ref',
    name: 'xor_filter（缓存视图）',
    en: 'xor_filter verified view',
    short: 'ikv ref',
    bench: 'ikv_bf8_ref',
    stats: 'ikv Bf8',
    color: '#1D4ED8',
    // Same bytes and error rate as the owned filter; only the borrow differs.
    memory: false,
    chart: false,
    // A view is not built; the speed table shows a dash.
    build: false
  },
  {
    key: 'xorf',
    name: 'xorf BinaryFuse8',
    en: 'xorf BinaryFuse8',
    short: 'xorf',
    bench: 'xorf_bf8',
    stats: 'xorf BinaryFuse8',
    color: COLORS.xorf
  },
  {
    key: 'xorfilter',
    name: 'xorfilter-rs Fuse8',
    en: 'xorfilter-rs Fuse8',
    short: 'xorfilter-rs',
    bench: 'xorfilter_fuse8',
    stats: 'xorfilter-rs Fuse8',
    color: COLORS.xorfilter
  }
]

const readJson = (path) => JSON.parse(readFileSync(path, 'utf8'))

const targetDir = async () => {
  const text = await $`cargo metadata --format-version 1`.quiet().text()
  return JSON.parse(text).target_directory
}

const estimate = (criterionDir, group, bench, size) => {
  const parts = [criterionDir, group, bench]
  if (size) parts.push(String(size))
  parts.push('new', 'estimates.json')
  const path = join(...parts)
  return readJson(path).median.point_estimate
}

const runBench = async () => {
  await $`cargo bench -p xor_filter --bench filter -- --sample-size 10 --measurement-time 2 --warm-up-time 1`.quiet()
}

const readStats = async () => {
  const text =
    await $`cargo run -q -p xor_filter --example stats --release -- --tsv`.text()
  const stats = new Map()
  for (const line of text.split('\n')) {
    const cells = line.trim().split('\t')
    if (cells.length !== 5) continue
    const [size, name, bits, bytes, fp] = cells
    if (Number(size) !== N) continue
    stats.set(name, {
      bits_per_key: Number(bits),
      bytes: Number(bytes),
      fp_rate: Number(fp)
    })
  }
  return stats
}

const collect = async (criterionDir, stats) => {
  const throughput = (ns) => (ns > 0 ? 1e3 / ns : 0)
  return ROWS.map((row) => {
    const memory = stats.get(row.stats)
    if (!memory) throw new Error(`missing stats row: ${row.stats}`)
    const build_ns =
      row.build === false
        ? null
        : estimate(criterionDir, 'build', row.bench, N) / N
    const hit_ns = estimate(criterionDir, 'query_hit', row.bench) / PROBES
    const miss_ns = estimate(criterionDir, 'query_miss', row.bench) / PROBES
    return {
      ...row,
      build_ns,
      hit_ns,
      miss_ns,
      build_m: build_ns == null ? null : throughput(build_ns),
      hit_m: throughput(hit_ns),
      miss_m: throughput(miss_ns),
      ...memory
    }
  })
}

const escapeXml = (text) =>
  text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')

const barPanel = ({
  x,
  y,
  width,
  height,
  title,
  unit,
  rows,
  value,
  axis: axisFormat
}) => {
  const left = x + 42
  const right = x + width - 16
  const top = y + 38
  const bottom = y + height - 32
  const max = Math.max(...rows.map((row) => row[value])) * 1.18 || 1
  const slot = (right - left) / rows.length
  const barWidth = Math.min(48, slot * 0.52)
  const axis = axisFormat ?? ((v) => v.toFixed(2))

  let svg = `<g>`
  svg += `<rect x="${x}" y="${y}" width="${width}" height="${height}" rx="10" fill="#F8FAFC" stroke="#E2E8F0"/>`
  svg += `<text x="${x + 14}" y="${y + 23}" font-size="14" font-weight="700" fill="#0F172A">${escapeXml(title)}</text>`
  svg += `<text x="${x + width - 14}" y="${y + 23}" text-anchor="end" font-size="10" fill="#64748B">${escapeXml(unit)}</text>`

  for (let i = 0; i <= 4; i++) {
    const gy = bottom - ((bottom - top) * i) / 4
    svg += `<line x1="${left}" y1="${gy}" x2="${right}" y2="${gy}" stroke="#E2E8F0" stroke-dasharray="3 5"/>`
    svg += `<text x="${left - 6}" y="${gy + 3}" text-anchor="end" font-size="9" fill="#94A3B8">${axis((max * i) / 4)}</text>`
  }
  svg += `<line x1="${left}" y1="${bottom}" x2="${right}" y2="${bottom}" stroke="#CBD5E1"/>`

  rows.forEach((row, index) => {
    const cx = left + slot * index + slot / 2
    const bh = Math.max(1, ((bottom - top) * row[value]) / max)
    const label = axis(row[value])
    svg += `<rect x="${cx - barWidth / 2}" y="${bottom - bh}" width="${barWidth}" height="${bh}" rx="3" fill="${row.color}"/>`
    svg += `<text x="${cx}" y="${bottom - bh - 5}" text-anchor="middle" font-size="10" font-weight="600" fill="#0F172A">${label}</text>`
    svg += `<text x="${cx}" y="${bottom + 15}" text-anchor="middle" font-size="10" fill="#334155">${escapeXml(row.short ?? row.en ?? row.name)}</text>`
  })

  svg += `</g>`
  return svg
}

const chart = (results) => {
  const width = 940
  const height = 620
  const margin = 26
  const gap = 14
  const header = 64
  const footer = 20
  const cols = 3
  const rows = 2
  const panelWidth = (width - margin * 2 - gap * (cols - 1)) / cols
  const panelHeight =
    (height - margin * 2 - header - footer - gap * (rows - 1)) / rows
  const chartRows = results.filter(
    (row) => row.chart !== false && row.memory !== false
  )

  let svg = `<svg width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" xmlns="http://www.w3.org/2000/svg">`
  svg += `<rect width="${width}" height="${height}" fill="#FFFFFF"/>`
  svg += `<text x="${width / 2}" y="28" text-anchor="middle" font-size="20" font-weight="700" fill="#0F172A">Binary Fuse 8 throughput: xor_filter vs xorf vs xorfilter-rs</text>`
  svg += `<text x="${width / 2}" y="48" text-anchor="middle" font-size="11" fill="#64748B">1M keys, 100k queries, Apple M2 Max, release build. Higher is better for throughput.</text>`

  const panels = [
    {
      title: 'Build',
      unit: 'M keys/s · higher better',
      value: 'build_m',
      x: margin,
      y: header
    },
    {
      title: 'Hit throughput',
      unit: 'M query/s · higher better',
      value: 'hit_m',
      x: margin + panelWidth + gap,
      y: header
    },
    {
      title: 'Miss throughput',
      unit: 'M query/s · higher better',
      value: 'miss_m',
      x: margin + (panelWidth + gap) * 2,
      y: header
    },
    {
      title: 'Memory',
      unit: 'bits/key · lower better',
      value: 'bits_per_key',
      x: margin,
      y: header + panelHeight + gap
    },
    {
      title: 'False positive rate',
      unit: '% · lower better',
      value: 'fp_rate',
      x: margin + panelWidth + gap,
      y: header + panelHeight + gap,
      axis: (v) => (v * 100).toFixed(3)
    },
    {
      title: 'Throughput',
      x: margin + (panelWidth + gap) * 2,
      y: header + panelHeight + gap,
      legend: true
    }
  ]

  for (const panel of panels) {
    if (panel.legend) {
      let x = panel.x
      let y = panel.y
      svg += `<g>`
      svg += `<rect x="${x}" y="${y}" width="${panelWidth}" height="${panelHeight}" rx="10" fill="#F8FAFC" stroke="#E2E8F0"/>`
      svg += `<text x="${x + 14}" y="${y + 23}" font-size="14" font-weight="700" fill="#0F172A">Implementations</text>`
      chartRows.forEach((row, index) => {
        const ly = y + 48 + index * 22
        svg += `<rect x="${x + 16}" y="${ly - 9}" width="10" height="10" rx="2" fill="${row.color}"/>`
        svg += `<text x="${x + 32}" y="${ly}" font-size="11" fill="#334155">${escapeXml(row.name)}</text>`
      })
      svg += `<text x="${x + 14}" y="${y + panelHeight - 16}" font-size="10" fill="#94A3B8">Prehashed path. Bar height: higher is better.</text>`
      svg += `</g>`
    } else {
      svg += barPanel({
        ...panel,
        width: panelWidth,
        height: panelHeight,
        rows: chartRows
      })
    }
  }

  svg += `<text x="${margin}" y="${height - 9}" font-size="10" fill="#94A3B8">Throughput higher is better; memory and false positives lower is better. Source: bench.sh, generated from target/criterion.</text>`
  svg += `</svg>`
  return svg
}

const speedTable = (results) => {
  const lines = [
    '| 实现 | 构建 M keys/s | 命中 M query/s | 未命中 M query/s |',
    '| --- | ---: | ---: | ---: |'
  ]
  for (const row of results) {
    const build = row.build_m == null ? '—' : row.build_m.toFixed(2)
    lines.push(
      `| ${row.name} | ${build} | ${row.hit_m.toFixed(2)} | ${row.miss_m.toFixed(2)} |`
    )
  }
  return lines.join('\n')
}

const memoryTable = (results) => {
  const lines = [
    '| 实现 | bits/key | 误报率 | 内存 |',
    '| --- | ---: | ---: | ---: |'
  ]
  for (const row of results.filter((row) => row.memory !== false)) {
    const kb = (row.bytes / 1024).toFixed(1)
    lines.push(
      `| ${row.name} | ${row.bits_per_key.toFixed(2)} | ${(row.fp_rate * 100).toFixed(3)}% | ${kb} KB |`
    )
  }
  return lines.join('\n')
}

const main = async () => {
  if (!process.argv.includes('--skip-bench')) {
    console.log('running benchmarks ...')
    await runBench()
  }

  const dir = join(await targetDir(), 'criterion')
  const results = await collect(dir, await readStats())
  const svg = chart(results)

  writeFileSync(LOCAL_SVG, svg)

  let image = './bench.svg'
  try {
    if (!uploadSvg) throw new Error('s3up is not installed')
    const url = await uploadSvg(svg)
    if (typeof url === 'string' && url.startsWith('http')) image = url
  } catch (error) {
    console.warn(`upload failed, using local SVG: ${error.message}`)
  }

  const block = [
    '<!-- BENCH:BEGIN -->',
    '',
    `![性能对比](${image})`,
    '',
    speedTable(results),
    '',
    memoryTable(results),
    '',
    '<!-- BENCH:END -->'
  ].join('\n')

  const readme = readFileSync(README, 'utf8')
  const begin = readme.indexOf('<!-- BENCH:BEGIN -->')
  const end = readme.indexOf('<!-- BENCH:END -->')
  if (begin < 0 || end < 0) {
    throw new Error('README is missing BENCH markers')
  }
  const next =
    readme.slice(0, begin) +
    block +
    readme.slice(end + '<!-- BENCH:END -->'.length)
  writeFileSync(README, next)
  console.log(`updated ${README}`)
}

await main()
