#!/usr/bin/env -S bun
// Renders i18n/zh/bench/{overview,detail}.md from collected host reports.
//
// The overview chapter keeps the geometric mean summary of every scene where
// a hio implementation races a competitor, one small geometric-mean table per
// platform and one category chart. The detail chapter groups hosts by platform
// and lists, per scene, only the fastest hio row and the best rival. Chart text
// stays English while the prose stays Chinese, and offline mode reuses the
// cached SVG links.

import { mkdir } from 'node:fs/promises'
import { join } from 'node:path'
import {
  geomean,
  svgImgLi,
  svgUrlExtract,
  tableMd,
  textReadQuiet
} from '@i18n.site/rs.action/util/benchMd.js'

const MARGIN = 24,
  LABEL_W = 190,
  SVG_W = 760,
  ROW_H = 26,
  VALUE_W = 64,
  INK = '#111827',
  MUTED = '#4b5563',
  HIO = '#2563eb',
  FONT = "font-family='ui-sans-serif,system-ui,sans-serif' font-size='12'",
  SECTION_FONT =
    "font-family='ui-sans-serif,system-ui,sans-serif' font-size='12' font-weight='600'",
  TITLE_FONT =
    "font-family='ui-sans-serif,system-ui,sans-serif' font-size='15' font-weight='600'",
  NS_FMT = new Intl.NumberFormat('en', { maximumFractionDigits: 1 }),
  // Rows cached before the meta split carry no conditions; they stay in one
  // legacy group instead of being mixed with a measured group.
  GROUP_LEGACY = 'legacy',
  PROFILE_LEGACY = 'legacy',
  GROUP_SEP = '\u0000',
  ALT_OVERVIEW = 'hio 相对最优竞品的几何平均加速比',
  ALT_DETAIL = '各平台各主机的几何平均加速比',
  // The document order of the platform buckets; an unknown platform follows.
  OS_TEXT = { linux: 'Linux', macos: 'macOS', windows: 'Windows' },
  PLATFORM_ORDER = [
    'Linux x86_64',
    'Linux aarch64',
    'macOS aarch64',
    'Windows x86_64',
    'Windows aarch64'
  ],
  // Host-independent part of a fairness profile. Page size, ring depth and
  // blocking-pool bound differ per machine, so they are normalized away when
  // ratios from several hosts are averaged; the preset and polling policy stay
  // because they change what the runtime actually did.
  intentProfile = (profile) => {
    if (!profile) return PROFILE_LEGACY
    const {
      preset = 'balanced',
      poll_mode = 'interrupt',
      poll_us = 0,
      net_busy_poll_us = 0,
      napi = false,
      cap_sqpoll = false,
      cap_iopoll = false,
      cap_napi = false
    } = profile
    return [
      preset,
      poll_mode + (poll_us ? '@' + poll_us + 'us' : ''),
      napi ? 'napi' : '',
      net_busy_poll_us ? 'busy' + net_busy_poll_us + 'us' : '',
      cap_sqpoll ? 'cap-sqpoll' : '',
      cap_iopoll ? 'cap-iopoll' : '',
      cap_napi ? 'cap-napi' : ''
    ]
      .filter(Boolean)
      .join(' ')
  },
  intentProfileOfKey = (key) => {
    if (key === PROFILE_LEGACY) return PROFILE_LEGACY
    const mark = '/p:',
      at = key.indexOf(mark),
      profile = at === -1 ? key : key.slice(at + mark.length)
    return profile
      .split(' ')
      .filter(
        (part) =>
          !/^page\d+$/.test(part) &&
          !/^sq\d+$/.test(part) &&
          !/^blk\d+$/.test(part)
      )
      .join(' ')
  },
  groupText = (group) =>
    group === GROUP_LEGACY ? 'legacy' : group.replaceAll('/', ' / '),
  platformName = (report) =>
    (OS_TEXT[report.meta?.os] ?? report.meta?.os ?? 'unknown') +
    ' ' +
    (report.meta?.arch ?? 'unknown'),
  // One entry per host-independent intent, holding that intent's rows from
  // every host.
  groupByHost = (pair_li) => {
    const group_map = new Map()
    for (const [host, report] of pair_li) {
      const default_map = new Map()
      for (const row of report.row_li) {
        let default_key = default_map.get(row.scene)
        if (default_key === undefined) {
          default_key = defaultProfileKey(report, row.scene)
          default_map.set(row.scene, default_key)
        }
        const key = intentKey(row, default_key)
        if (key === '') continue
        const id = row.scene + GROUP_SEP + key,
          row_pair_li = group_map.get(id) ?? []
        row_pair_li.push([host, row])
        group_map.set(id, row_pair_li)
      }
    }
    return group_map
  },
  labelClamp = (text, max_len) =>
    text.length <= max_len ? text : text.slice(0, max_len - 1) + '…',
  platformTable = (platform, group) => {
    const detail_li = gainDetailLi(group),
      category_li = categoryLi(detail_li)
    return `#### ${platform}（${group.length} 台主机）

${tableMd(
  ['类别', '场景数', '几何平均加速比'],
  [
    ['全部', detail_li.length, fmtNum(overallGain(detail_li))],
    ...category_li.map(([category, scene_cnt, gain]) => [
      category,
      scene_cnt,
      fmtNum(gain)
    ])
  ],
  [1, 2]
)}`
  },
  cachedUrl = async (md_path, alt) =>
    svgUrlExtract(await textReadQuiet(md_path), alt)

// Horizontal bars grouped in sections, shared with the per-crate fragments.
// The background is white, there is no grid, and every label is clamped so it
// cannot run past its column.
export const barChart = (title, unit, section_li) => {
  const value_li = section_li
      .flatMap(([, entry_li]) => entry_li.map(([, value]) => value))
      .filter(Number.isFinite),
    max = value_li.reduce((acc, value) => Math.max(acc, value), 0),
    plot_w = SVG_W - LABEL_W - VALUE_W - MARGIN,
    body_li = []
  let y = MARGIN + 30
  for (const [section, entry_li] of section_li) {
    if (section !== '') {
      body_li.push(
        `<text x='${MARGIN}' y='${y + 12}' fill='${MUTED}' ${SECTION_FONT}>${escXml(section)}</text>`
      )
      y += 22
    }
    for (const [label, value] of entry_li) {
      // An all-zero or empty chart still draws a visible stub bar instead of
      // dividing by zero and emitting `NaN` coordinates.
      const w =
          max > 0 && Number.isFinite(value)
            ? Math.max(2, (Math.max(0, value) / max) * plot_w)
            : 2,
        text = Number.isFinite(value) ? fmtNum(value) + unit : '-'
      body_li.push(
        `<text x='${MARGIN}' y='${y + 12}' fill='${INK}' ${FONT}>${escXml(labelClamp(label, 22))}</text>
<rect x='${LABEL_W}' y='${y}' width='${w}' height='16' rx='4' fill='${HIO}'/>
<text x='${LABEL_W + w + 6}' y='${y + 12}' fill='${INK}' ${FONT}>${escXml(text)}</text>`
      )
      y += ROW_H
    }
    y += 8
  }
  const h = y + 4
  return `<svg xmlns='http://www.w3.org/2000/svg' width='${SVG_W}' height='${h}' viewBox='0 0 ${SVG_W} ${h}'>
<rect width='100%' height='100%' fill='#ffffff'/>
<text x='${MARGIN}' y='${MARGIN + 4}' fill='${INK}' ${TITLE_FONT}>${escXml(title)}</text>
${body_li.join('\n')}
</svg>`
}

export const categoryLi = (detail_li) => {
    const group_map = new Map()
    for (const { scene, gain } of detail_li) {
      const category = scene.split('/')[0],
        gain_li = group_map.get(category) ?? []
      gain_li.push(gain)
      group_map.set(category, gain_li)
    }
    return [...group_map.entries()]
      .map(([category, gain_li]) => [
        category,
        gain_li.length,
        geomean(gain_li)
      ])
      .sort((a, b) => b[2] - a[2])
  },
  fmtNum = (value) => (Number.isFinite(value) ? NS_FMT.format(value) : '-'),
  // One bucket per os and architecture, in the document order above.
  platformGroup = (pair_li) => {
    const group_map = new Map()
    for (const pair of pair_li) {
      const name = platformName(pair[1]),
        pair_bucket_li = group_map.get(name) ?? []
      pair_bucket_li.push(pair)
      group_map.set(name, pair_bucket_li)
    }
    const rank = (name) => {
      const at = PLATFORM_ORDER.indexOf(name)
      return at === -1 ? PLATFORM_ORDER.length : at
    }
    return [...group_map.entries()].sort(
      ([a], [b]) => rank(a) - rank(b) || a.localeCompare(b)
    )
  },
  // The per-host table of one report. `prefix_li` narrows it to the scenes of
  // one crate; without it every scene of the report is listed.
  sceneRowLi = (report, prefix_li = null) => {
    const row_li = prefix_li
        ? report.row_li.filter((row) =>
            prefix_li.some((prefix) => row.scene.startsWith(prefix))
          )
        : report.row_li,
      scene_map = new Map()
    for (const row of row_li) {
      const scene_row_li = scene_map.get(row.scene) ?? []
      scene_row_li.push(row)
      scene_map.set(row.scene, scene_row_li)
    }
    const bestOf = (row_li) =>
      row_li.length
        ? row_li.reduce((a, b) => (b.ns_med < a.ns_med ? b : a))
        : undefined
    return [...scene_map.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([scene, scene_row_li]) => {
        const live_li = scene_row_li.filter(({ ns_med }) => ns_med > 0),
          hio = bestOf(live_li.filter(({ imp }) => imp.startsWith('hio'))),
          rival = bestOf(live_li.filter(({ imp }) => !imp.startsWith('hio')))
        if (!hio && !rival) return null
        return [
          scene,
          hio?.imp ?? '-',
          hio ? fmtNum(hio.ns_med) : '-',
          rival?.imp ?? '-',
          rival ? fmtNum(rival.ns_med) : '-',
          hio && rival ? fmtNum(rival.ns_med / hio.ns_med) : '-'
        ]
      })
      .filter(Boolean)
  },
  hostDetail = (host, report, prefix_li = null, seq = -1) => {
    const os_text = OS_TEXT[report.meta.os] ?? report.meta.os,
      title =
        `${os_text} ${report.meta.arch} · ${report.meta.cpu} 核` +
        (seq >= 0 ? ` · 机型 ${seq + 1}` : ''),
      head = `#### ${title}`,
      reactor_li = [
        ...new Set(
          report.row_li
            .filter((row) => row.imp.startsWith('hio') && row.meta?.reactor)
            .map((row) => row.meta.reactor)
            .filter((reactor) =>
              ['io_uring', 'epoll', 'kqueue', 'iocp', 'ioring'].includes(
                reactor
              )
            )
        )
      ],
      reactor_line = reactor_li.length
        ? `事件反应器：${reactor_li.join('、')}。`
        : '',
      table = tableMd(
        [
          '场景',
          'hio 最快实现',
          'hio 中位耗时',
          '最优竞品',
          '竞品中位耗时',
          '加速比'
        ],
        sceneRowLi(report, prefix_li),
        [2, 4, 5]
      )
    return `${head}

${reactor_line}耗时单位：纳秒（ns）；加速比 = 竞品中位耗时 / hio 中位耗时。

${table}`
  },
  defaultProfileKey = (report, scene) => {
    const candidate_li = report.row_li.filter(
        (candidate) =>
          candidate.scene === scene &&
          candidate.imp.startsWith('hio') &&
          candidate.meta &&
          !candidate.meta.skip_reason &&
          (!candidate.meta.profile ||
            ((candidate.meta.profile.preset ?? 'balanced') === 'balanced' &&
              !candidate.meta.profile.napi))
      ),
      row = candidate_li.find(({ imp }) => imp === 'hio') ?? candidate_li[0]
    return row ? profileKey(row.meta.profile) : PROFILE_LEGACY
  },
  detailMd = (pair_li, url) => {
    const platform_part = platformGroup(pair_li)
        .map(([platform, group]) => {
          // Number only the configurations that repeat inside one platform:
          // a host with a unique core count keeps the plain title, duplicates
          // get a machine index so readers can tell them apart.
          const cfg_count = new Map()
          for (const [, report] of group) {
            const key = `${report.meta.os}/${report.meta.arch}/${report.meta.cpu}`
            cfg_count.set(key, (cfg_count.get(key) ?? 0) + 1)
          }
          const cfg_seen = new Map()
          return `### ${platform}\n\n${group
            .map(([host, report]) => {
              const key = `${report.meta.os}/${report.meta.arch}/${report.meta.cpu}`,
                dup = (cfg_count.get(key) ?? 0) > 1
              let seq = -1
              if (dup) {
                seq = cfg_seen.get(key) ?? 0
                cfg_seen.set(key, seq + 1)
              }
              return hostDetail(host, report, null, seq)
            })
            .join('\n\n')}`
        })
        .join('\n\n'),
      img_li = svgImgLi(ALT_DETAIL, url)
    return `## 性能评测明细

${img_li.length ? img_li.join('\n') + '\n\n' : ''}每个场景只列最快的 hio 实现与最优竞品，完整数据见 \`bench/suite/bench/data/*.json\`。

${platform_part}`
  },
  escXml = (s) =>
    String(s)
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll("'", '&apos;')
      .replaceAll('"', '&quot;'),
  // One entry per fairness group, holding the winner names and the geometric
  // mean times so the overview table can state what was compared instead of
  // only the ratio. A scene whose winner differs between hosts keeps every
  // name, joined by `/`, rather than pretending one library won everywhere.
  gainDetailLi = (pair_li) =>
    [...groupByHost(pair_li).entries()]
      .map(([id, host_row_li]) => {
        const host_map = new Map()
        for (const [host, row] of host_row_li) {
          const row_li = host_map.get(host) ?? []
          row_li.push(row)
          host_map.set(host, row_li)
        }
        const pick_li = [...host_map.values()]
          .map((row_li) => {
            // A scene may seat several hio implementations (for example
            // `hio-chan` and `hio-chan-inline`). The summary is "hio against
            // the best rival", so it takes the fastest hio row instead of
            // whichever one happens to be registered first. Zero-cost and
            // skipped rows measured nothing and cannot take part in a ratio.
            const hio_li = row_li.filter(
                ({ imp, ns_med }) => imp.startsWith('hio') && ns_med > 0
              ),
              rival_li = row_li.filter(
                ({ imp, ns_med }) => !imp.startsWith('hio') && ns_med > 0
              )
            if (!hio_li.length || !rival_li.length) return null
            const hio = hio_li.reduce((a, b) => (b.ns_med < a.ns_med ? b : a)),
              best = rival_li.reduce((a, b) => (b.ns_med < a.ns_med ? b : a))
            return [hio, best, best.ns_med / hio.ns_med]
          })
          .filter(Boolean)
        if (!pick_li.length) return null
        const [scene, group] = id.split(GROUP_SEP)
        return {
          scene,
          group,
          gain: geomean(pick_li.map((pick) => pick[2])),
          hio_imp: [...new Set(pick_li.map((pick) => pick[0].imp))].join('/'),
          rival_imp: [...new Set(pick_li.map((pick) => pick[1].imp))].join('/'),
          hio_ns: geomean(pick_li.map((pick) => pick[0].ns_med)),
          rival_ns: geomean(pick_li.map((pick) => pick[1].ns_med)),
          host_cnt: pick_li.length
        }
      })
      .filter(Boolean)
      .sort((a, b) => b.gain - a.gain),
  intentKey = (row, default_key = PROFILE_LEGACY) => {
    const { meta } = row
    if (meta?.skip_reason) return ''
    const profile = meta?.profile
    if (profile) {
      return (
        (meta.direct ? 'direct' : 'buffered') +
        '/t' +
        (meta.thread ?? 0) +
        '/p:' +
        intentProfile(profile)
      )
    }
    if (!meta) return GROUP_LEGACY
    // A rival without a profile inherits the scene default group; only the
    // host-independent dimensions of that group survive.
    return (
      (meta.direct ? 'direct' : 'buffered') +
      '/t' +
      (meta.thread ?? 0) +
      '/p:' +
      intentProfileOfKey(default_key)
    )
  },
  mdGen = async (md_dir, pair_li, url_li) => {
    await mkdir(md_dir, { recursive: true })
    let [url_overview, url_detail] = url_li ?? []
    if (!url_overview) {
      url_overview = await cachedUrl(join(md_dir, 'overview.md'), ALT_OVERVIEW)
    }
    if (!url_detail) {
      url_detail = await cachedUrl(join(md_dir, 'detail.md'), ALT_DETAIL)
    }
    await Promise.all([
      Bun.write(join(md_dir, 'overview.md'), overviewMd(pair_li, url_overview)),
      Bun.write(join(md_dir, 'detail.md'), detailMd(pair_li, url_detail))
    ])
  },
  metaKey = (row, default_key = PROFILE_LEGACY) => {
    const { meta } = row
    if (meta?.skip_reason) return ''
    if (!meta) return GROUP_LEGACY
    return (
      (meta.direct ? 'direct' : 'buffered') +
      '/t' +
      (meta.thread ?? 0) +
      '/p:' +
      (meta.profile ? profileKey(meta.profile) : default_key)
    )
  },
  overallGain = (detail_li) =>
    detail_li.length ? geomean(detail_li.map(({ gain }) => gain)) : NaN,
  overviewMd = (pair_li, url) => {
    const detail_li = gainDetailLi(pair_li),
      category_li = categoryLi(detail_li),
      overall = overallGain(detail_li),
      [, head_report] = pair_li[0],
      scope =
        pair_li.length === 1
          ? `${OS_TEXT[head_report.meta.os] ?? head_report.meta.os} ${head_report.meta.arch} · ${head_report.meta.cpu} 核真机原生编译评测`
          : `${pair_li.length} 台主机真机原生编译评测`,
      category_table = tableMd(
        ['类别', '场景数', '几何平均加速比'],
        [
          ['全部', detail_li.length, fmtNum(overall)],
          ...category_li.map(([category, scene_cnt, gain]) => [
            category,
            scene_cnt,
            fmtNum(gain)
          ])
        ],
        [1, 2]
      ),
      platform_part = platformGroup(pair_li)
        .map(([platform, group]) => platformTable(platform, group))
        .join('\n\n'),
      scene_table = tableMd(
        [
          '场景',
          '分组',
          'hio 实现',
          '最优竞品',
          'hio 中位耗时',
          '竞品中位耗时',
          '加速比'
        ],
        detail_li.map(
          ({ scene, group, gain, hio_imp, rival_imp, hio_ns, rival_ns }) => [
            scene,
            groupText(group),
            hio_imp,
            rival_imp,
            fmtNum(hio_ns),
            fmtNum(rival_ns),
            fmtNum(gain)
          ]
        ),
        [4, 5, 6]
      )
    return `## 性能评测

${scope}，参与对比的库与运行时见明细章节。全部 ${detail_li.length} 个可对比场景的几何平均加速比为 ×${fmtNum(
      overall
    )}，按类别汇总如下；每个场景只计一次，避免场景多的类别压过其他类别。

### 几何平均概述

${category_table}

### 平台分档

${platform_part}

### 场景汇总

下表列出每个场景中最快的 hio 实现与最优竞品。加速比按公平性分组计算：只有页缓存模式（buffered / direct）、运行时线程数与硬件档位（preset、页大小、轮询策略、NAPI、环深度、阻塞池）全部相同的行才进入同一组，禁止跨组求平均。跨主机合并时，耗时取各主机中位数的几何平均，实现名保留各主机上实际胜出的库；耗时与加速比单位同上表。

${scene_table}

${svgImgLi(ALT_OVERVIEW, url).join('\n')}

数据由 \`./bench/suite/bench/bench.js\` 在各主机原生编译采集，样本取中位数；样本绝对偏差超过中位数 10%，或 P95 超过中位数 1.5 倍时重测，取离散度较小的一组并记录重测次数。跳过与其余行的完整原始数据保留在 \`bench/suite/bench/data/*.json\`，不参与任何平均。`
  },
  profileKey = (profile) => {
    if (!profile) return PROFILE_LEGACY
    const {
      preset = 'balanced',
      page_byte = 0,
      poll_mode = 'interrupt',
      poll_us = 0,
      net_busy_poll_us = 0,
      napi = false,
      cap_sqpoll = false,
      cap_iopoll = false,
      cap_napi = false,
      sq_cap = 0,
      max_blocking = 0
    } = profile
    return [
      preset,
      'page' + page_byte,
      poll_mode + (poll_us ? '@' + poll_us + 'us' : ''),
      napi ? 'napi' : '',
      net_busy_poll_us ? 'busy' + net_busy_poll_us + 'us' : '',
      cap_sqpoll ? 'cap-sqpoll' : '',
      cap_iopoll ? 'cap-iopoll' : '',
      cap_napi ? 'cap-napi' : '',
      'sq' + sq_cap,
      'blk' + max_blocking
    ]
      .filter(Boolean)
      .join(' ')
  },
  // Speedup of the fastest hio row over the best rival. The ratio is formed per
  // host first, inside one fairness group; the per-host ratios are then merged
  // by the host-independent intent key, so a page-size or ring-depth difference
  // never splits one scene into averages that cannot be combined.
  speedupLi = (pair_li) =>
    gainDetailLi(pair_li).map(({ scene, group, gain }) => [scene, group, gain]),
  // Secondary metric of a row, chosen by its work unit. A message row reports
  // messages per second, never a byte rate.
  thrText = ({ work, thr_s }) => {
    if (!(thr_s > 0)) return '-'
    if (work === 'byte') {
      return thr_s > 1e9
        ? `${NS_FMT.format(thr_s / 1e9)} GB/s`
        : `${NS_FMT.format(thr_s / 1e6)} MB/s`
    }
    if (work === 'msg') {
      return thr_s > 1e6
        ? `${NS_FMT.format(thr_s / 1e6)} M msg/s`
        : `${NS_FMT.format(thr_s / 1e3)} K msg/s`
    }
    return '-'
  },
  // One host's overall geometric mean gain, used by the per-host chart.
  hostGain = (host, report) => overallGain(gainDetailLi([[host, report]])),
  xmlDetail = (pair_li) =>
    barChart(
      'geometric mean speedup by host',
      'x',
      platformGroup(pair_li).map(([platform, group]) => [
        platform,
        group
          .map(([host, report]) => [host, hostGain(host, report)])
          .filter(([, gain]) => Number.isFinite(gain))
      ])
    ),
  xmlOverview = (pair_li) => {
    const category_li = categoryLi(gainDetailLi(pair_li))
    return barChart(
      'geometric mean speedup by category (hio vs best rival)',
      'x',
      [['', category_li.map(([category, , gain]) => [category, gain])]]
    )
  }
