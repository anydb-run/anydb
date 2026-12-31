#!/usr/bin/env -S bun

import { join } from 'node:path'
import {
  svgUrlExtract,
  textReadQuiet
} from '@i18n.site/rs.action/util/benchMd.js'
import {
  BENCH_MD_DIR,
  CRATE_DIR,
  DATA_DIR,
  DETAIL_ALT,
  HOST_ID,
  HOST_LI,
  MCUT_ZH_DIR,
  OVERVIEW_ALT,
  REPO_DIR
} from './hostConf.js'
import hostCollect from './hostCollect.js'
import mdGen from './mdGen.js'
import svgDetail from './svgDetail.js'
import svgOverview from './svgOverview.js'

const ERR_ARG = 1,
  ERR_EMPTY = 2,
  MODE_ALL = 1,
  MODE_HOST = 2,
  MODE_RENDER = 3,
  MODE_HELP = 4,
  USAGE_TEXT = [
    'Usage: bench/bench.js [options]',
    '',
    'Options:',
    '  --all                 Collect benchmarks across all configured hosts (default)',
    '  --local               Collect benchmarks on the local host only',
    '  --host <id,...>       Collect benchmarks on selected host(s)',
    '  --render              Render SVG and write bench markdown from cached JSON',
    '  --offline             Keep existing SVG URLs instead of uploading',
    '  -h, --help            Show this help message'
  ].join('\n'),
  hostFind = (name) => HOST_LI.find((host) => host[HOST_ID] === name),
  cliParse = (arg_li) => {
    const host_name_li = []
    let mode = 0,
      offline = false
    for (let i = 0; i < arg_li.length; ++i) {
      const arg = arg_li[i]
      if (arg === '-h' || arg === '--help') return [MODE_HELP, [], false]
      if (arg === '--offline') {
        offline = true
      } else if (arg === '--all') {
        if (mode && mode !== MODE_ALL) throw [ERR_ARG, arg]
        mode = MODE_ALL
      } else if (arg === '--local') {
        if (mode) throw [ERR_ARG, arg]
        mode = MODE_HOST
        host_name_li.push(HOST_LI[0][HOST_ID])
      } else if (arg === '--render') {
        if (mode && mode !== MODE_RENDER) throw [ERR_ARG, arg]
        mode = MODE_RENDER
      } else if (arg === '--host' || arg.startsWith('--host=')) {
        const val = arg === '--host' ? arg_li[++i] : arg.slice('--host='.length)
        if (!val || val.startsWith('-')) throw [ERR_ARG, arg]
        if (mode && mode !== MODE_HOST) throw [ERR_ARG, arg]
        mode = MODE_HOST
        for (const name of val.split(',').filter(Boolean))
          host_name_li.push(name)
      } else {
        throw [ERR_ARG, arg]
      }
    }
    if (!mode) mode = MODE_ALL
    if (mode === MODE_ALL) return [MODE_ALL, HOST_LI, offline]
    if (mode === MODE_RENDER) return [MODE_RENDER, [], offline]

    const target_li = [],
      seen = new Set()
    for (const name of host_name_li) {
      const host = hostFind(name)
      if (!host) throw [ERR_ARG, name]
      if (!seen.has(host[HOST_ID])) {
        seen.add(host[HOST_ID])
        target_li.push(host)
      }
    }
    if (!target_li.length) throw [ERR_ARG, '--host']
    return [MODE_HOST, target_li, offline]
  },
  cachedLoad = async (data_dir) => {
    const pair_li = (
      await Promise.all(
        HOST_LI.map(async (host) => {
          const file = Bun.file(join(data_dir, host[HOST_ID] + '.json'))
          return (await file.exists()) ? [host, await file.json()] : null
        })
      )
    ).filter(Boolean)
    if (!pair_li.length) throw [ERR_EMPTY, data_dir]
    return pair_li
  },
  offlineUrlLoad = async () => {
    const [overview_txt, detail_txt] = await Promise.all([
      textReadQuiet(join(MCUT_ZH_DIR, 'bench.md')),
      textReadQuiet(join(MCUT_ZH_DIR, 'bench', 'detail.md'))
    ])
    return [
      svgUrlExtract(overview_txt, OVERVIEW_ALT),
      svgUrlExtract(detail_txt, DETAIL_ALT)
    ]
  },
  svgUploadAll = async (pair_li) => {
    const { default: svg } = await import('@i18n.site/s3up/svg.js')
    return await Promise.all([
      svg(svgOverview(pair_li)),
      svg(svgDetail(pair_li))
    ])
  },
  main = async () => {
    const [mode, target_li, offline] = cliParse(process.argv.slice(2))
    if (mode === MODE_HELP) {
      console.log(USAGE_TEXT)
      return
    }
    if (mode !== MODE_RENDER) {
      await hostCollect(REPO_DIR, CRATE_DIR, DATA_DIR, target_li)
    }

    const pair_li = await cachedLoad(DATA_DIR)
    let overview_url = '',
      detail_url = ''
    if (offline) {
      ;[overview_url, detail_url] = await offlineUrlLoad()
    } else {
      ;[overview_url, detail_url] = await svgUploadAll(pair_li)
    }

    await mdGen(BENCH_MD_DIR, pair_li, overview_url, detail_url)
    console.log(
      'generated ' +
        BENCH_MD_DIR +
        ' & ' +
        MCUT_ZH_DIR +
        ' from ' +
        pair_li.length +
        ' host(s)' +
        (offline ? ' (offline svg kept)' : ' (2 svg uploaded)')
    )
  }

try {
  await main()
} catch (err) {
  if (Array.isArray(err)) {
    console.error(err[1])
    process.exit(err[0])
  }
  throw err
}
