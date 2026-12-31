#!/usr/bin/env -S bun
// Renders one benchmark fragment per crate under <crate>/i18n/zh/bench.md.
//
// Each fragment lives beside the owning crate's own translation source, so
// the i18n-site translation pipeline picks it up the same way it picks up the
// crate's README: translating `crate/i18n/zh/bench.md` into every other
// language directory. The crate README includes it as `${ ./bench.md }`,
// a relative path free of any language tag, which keeps every translation
// pointing at its own language's fragment.
//
// A crate README includes its fragment through mdt, so every fragment is a
// plain markdown snippet whose headings start at `###`: the README supplies the
// `## 性能评测` chapter above it. Each fragment opens with the crate's covered
// scene count and geometric mean speedup, then the chart and one row per rival
// family, and finally the per-host detail tables.

import { mkdir, readdir } from 'node:fs/promises'
import { join } from 'node:path'

import {
  geomean,
  svgUrlExtract,
  tableMd,
  textReadQuiet
} from '@i18n.site/rs.action/util/benchMd.js'

import {
  barChart,
  fmtNum,
  gainDetailLi,
  hostDetail,
  platformGroup
} from './mdGen.js'

const DATA_DIR = join(import.meta.dirname, 'data'),
  ROOT = join(import.meta.dirname, '..', '..', '..'),
  OS_TEXT = { linux: 'Linux', macos: 'macOS', windows: 'Windows' },
  // A runtime ships several flavors of one family. The crate summary compares
  // against the family, so the flavors merge into one label.
  RIVAL_FAMILY = new Map([
    ['tokio', 'tokio'],
    ['tokio-ct', 'tokio'],
    ['tokio-mt', 'tokio'],
    ['tokio-rustls', 'tokio'],
    ['tokio-udp', 'tokio'],
    ['tokio-table', 'tokio'],
    ['crossbeam', 'crossbeam'],
    ['crossbeam-seg', 'crossbeam'],
    ['crossfire', 'crossfire'],
    ['crossfire-inline', 'crossfire'],
    ['hyper-ct', 'hyper'],
    ['hyper-mt', 'hyper']
  ])

// The benchmark scenes owned by each crate. TCP, UDP and UDS are separate
// crates, but their scenes live under `net/`, so their docs link to the hio_net
// fragment instead of duplicating it.
export const CRATE_LI = [
    { file: 'kernel/buf', name: 'hio_buf', prefix_li: ['buf/'] },
    { file: 'kernel/slab', name: 'hio_slab', prefix_li: ['slab/'] },
    { file: 'kernel/queue', name: 'hio_queue', prefix_li: ['queue/'] },
    { file: 'kernel/chan', name: 'hio_chan', prefix_li: ['chan/'] },
    { file: 'kernel/sync', name: 'hio_sync', prefix_li: ['sync/'] },
    { file: 'network/net', name: 'hio_net', prefix_li: ['net/'] },
    { file: 'fs', name: 'hio_fs', prefix_li: ['fs/'] },
    { file: 'network/dns', name: 'hio_dns', prefix_li: ['dns/'] },
    { file: 'crypto/tls', name: 'hio_tls', prefix_li: ['tls/'] },
    { file: 'http/req', name: 'hio_req', prefix_li: ['req/'] },
    { file: 'signal', name: 'hio_signal', prefix_li: ['signal/'] },
    { file: 'kernel/exec', name: 'hio_exec', prefix_li: ['spawn/', 'timer/'] },
    // The mock scenes only run hio's own deterministic backend, so they are a
    // regression baseline with no rival to compare against.
    {
      file: 'kernel/mock',
      name: 'hio_mock',
      prefix_li: ['mock/'],
      baseline: true
    }
  ],
  rivalFamily = (imp) => RIVAL_FAMILY.get(imp) ?? imp,
  sceneKeep = (crate, row) =>
    crate.prefix_li.some((prefix) => row.scene.startsWith(prefix)),
  // Each report narrowed to the crate's rows; a host that measured none of
  // them is dropped instead of printing an empty table.
  cratePairLi = (pair_li, crate) =>
    pair_li
      .map(([host, report]) => [
        host,
        {
          ...report,
          row_li: report.row_li.filter((row) => sceneKeep(crate, row))
        }
      ])
      .filter(([, report]) => report.row_li.some(({ ns_med }) => ns_med > 0)),
  // One gain per scene. A scene can split into several fairness groups; their
  // ratios merge before the summary counts the scene once.
  sceneGainLi = (detail_li) => {
    const scene_map = new Map()
    for (const { scene, gain } of detail_li) {
      const gain_li = scene_map.get(scene) ?? []
      gain_li.push(gain)
      scene_map.set(scene, gain_li)
    }
    return [...scene_map.entries()].map(([scene, gain_li]) => [
      scene,
      geomean(gain_li)
    ])
  },
  // One row per rival family: the scenes where it was the best rival in at
  // least one fairness group, and the geometric mean of those scenes. A scene
  // counts once, and only the groups that family actually won feed its ratio.
  //
  // A scene whose best rival differs between hosts carries names joined by
  // `/` (`tokio/smol`). Every name joins its family's bucket, so the summary
  // never hides a rival that won on some host.
  rivalGainLi = (detail_li) => {
    const family_map = new Map()
    for (const { scene, gain, rival_imp } of detail_li) {
      for (const imp of rival_imp.split('/')) {
        const family = rivalFamily(imp),
          scene_map = family_map.get(family) ?? new Map(),
          gain_li = scene_map.get(scene) ?? []
        gain_li.push(gain)
        scene_map.set(scene, gain_li)
        family_map.set(family, scene_map)
      }
    }
    return [...family_map.entries()]
      .map(([family, scene_map]) => [
        family,
        scene_map.size,
        geomean([...scene_map.values()].map((gain_li) => geomean(gain_li)))
      ])
      .sort((a, b) => b[2] - a[2] || a[0].localeCompare(b[0]))
  },
  crateAlt = (crate) => `${crate.name} 相对各竞品的几何平均加速比`,
  // One chart per crate, only when there are at least two rival families to
  // compare: a single bar says nothing the table does not already say.
  crateXml = (crate, detail_li) => {
    const rival_li = rivalGainLi(detail_li)
    return rival_li.length < 2
      ? null
      : barChart(`${crate.name} geometric mean speedup vs rival`, 'x', [
          ['', rival_li.map(([family, , gain]) => [family, gain])]
        ])
  },
  baselineRowLi = (report, prefix_li) => {
    const scene_map = new Map()
    for (const row of report.row_li) {
      if (
        !(row.ns_med > 0) ||
        !prefix_li.some((prefix) => row.scene.startsWith(prefix))
      ) {
        continue
      }
      const best = scene_map.get(row.scene)
      if (!best || row.ns_med < best.ns_med) scene_map.set(row.scene, row)
    }
    return [...scene_map.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([scene, { imp, ns_med }]) => [scene, imp, fmtNum(ns_med)])
  },
  baselineDetail = (host, report, prefix_li) => {
    const os_text = OS_TEXT[report.meta.os] ?? report.meta.os,
      head = `#### ${os_text} ${report.meta.arch} · ${report.meta.cpu} 核`
    return `${head}

耗时单位为纳秒（ns），仅作回归基线，不与竞品比较。

${tableMd(['场景', '实现', '中位耗时'], baselineRowLi(report, prefix_li), [2])}`
  },
  baselineLead = (crate, pair_li) => {
    const scene_cnt = new Set(
      pair_li.flatMap(([, report]) => report.row_li.map(({ scene }) => scene))
    ).size
    return `${crate.name} 的 ${scene_cnt} 个场景由 hio 自身的确定性模拟实现参与，没有外部竞品，可作回归基线；下表列出 ${pair_li.length} 台主机上最快实现的中位耗时。`
  },
  // One crate fragment pair: the overview carries the lead, chart and rival
  // table and sits next to the README introduction; the per-platform detail
  // tables live in their own file so the crate README can include them at the
  // end of the document instead of letting them bury the introduction.
  rivalMd = (crate, crate_pair_li, url) => {
    const detail_li = gainDetailLi(crate_pair_li),
      rival_li = rivalGainLi(detail_li),
      scene_li = sceneGainLi(detail_li),
      lead = detail_li.length
        ? `${crate.name} 覆盖 ${scene_li.length} 个可对比场景，几何平均加速比 ×${fmtNum(
            geomean(scene_li.map(([, gain]) => gain))
          )}。`
        : `${crate.name} 本轮评测没有采集到与竞品可对比的场景。`,
      img_li =
        url && rival_li.length >= 2 ? [`![${crateAlt(crate)}](${url})`] : [],
      summary_li = rival_li.length
        ? [
            tableMd(
              ['竞品', '场景数', '几何平均加速比'],
              rival_li.map(([family, family_scene_cnt, gain]) => [
                family,
                family_scene_cnt,
                fmtNum(gain)
              ]),
              [1, 2]
            ),
            '> 大于 1 表示 hio 更快。'
          ]
        : [],
      overview = [lead, ...img_li, ...summary_li].join('\n\n') + '\n',
      detail =
        platformGroup(crate_pair_li)
          .map(
            ([platform, group]) =>
              `### ${platform}\n\n${group
                .map(([host, report]) =>
                  hostDetail(host, report, crate.prefix_li)
                )
                .join('\n\n')}`
          )
          .join('\n\n') + '\n'
    return [overview, detail]
  },
  baselineMd = (crate, crate_pair_li) => {
    const overview = baselineLead(crate, crate_pair_li) + '\n',
      detail =
        platformGroup(crate_pair_li)
          .map(
            ([platform, group]) =>
              `### ${platform}\n\n${group
                .map(([host, report]) =>
                  baselineDetail(host, report, crate.prefix_li)
                )
                .join('\n\n')}`
          )
          .join('\n\n') + '\n\n原始数据见 `bench/suite/bench/data/*.json`。\n'
    return [overview, detail]
  },
  crateMd = (crate, pair_li, url = '') => {
    const crate_pair_li = cratePairLi(pair_li, crate)
    if (!crate_pair_li.length) {
      return [`${crate.name} 本轮评测没有采集到相关场景。\n`, '']
    }
    return crate.baseline
      ? baselineMd(crate, crate_pair_li)
      : rivalMd(crate, crate_pair_li, url)
  },
  // The XML of every crate chart, ready for one batched upload. Crates with a
  // single rival or none at all contribute no chart.
  crateXmlLi = (pair_li) =>
    CRATE_LI.filter((crate) => !crate.baseline)
      .map((crate) => {
        const xml = crateXml(crate, gainDetailLi(cratePairLi(pair_li, crate)))
        return xml ? { crate, xml } : null
      })
      .filter(Boolean),
  // Writes every fragment pair. Without `svgUrlFn` an offline render keeps
  // the image link already in the previous overview; an empty upload result
  // falls back to that link as well, matching the overview chapters.
  crateGen = async (root_dir, pair_li, svgUrlFn = null) => {
    await Promise.all(
      CRATE_LI.map(async (crate) => {
        const crate_dir = join(root_dir, crate.file, 'i18n', 'zh'),
          overview_path = join(crate_dir, 'bench.md'),
          detail_path = join(crate_dir, 'bench', 'detail.md')
        await mkdir(join(crate_dir, 'bench'), { recursive: true })
        const url = crate.baseline
            ? ''
            : (svgUrlFn && (await svgUrlFn(crate))) ||
              svgUrlExtract(
                await textReadQuiet(overview_path),
                crateAlt(crate)
              ),
          [overview, detail] = crateMd(crate, pair_li, url)
        await Bun.write(overview_path, overview)
        await Bun.write(detail_path, detail)
      })
    )
  }

if (import.meta.main) {
  const name_li = (await readdir(DATA_DIR)).filter((name) =>
      name.endsWith('.json')
    ),
    pair_li = await Promise.all(
      name_li.map(async (name) => [
        name.slice(0, -5),
        await Bun.file(join(DATA_DIR, name)).json()
      ])
    )
  await crateGen(ROOT, pair_li)
  console.log(`rendered <crate>/i18n/zh/bench.md`)
}
