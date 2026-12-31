import { arch, cpus, platform } from 'node:os'
import { join } from 'node:path'

export const BENCH_DIR = import.meta.dirname,
  CRATE_DIR = join(BENCH_DIR, '..'),
  REPO_DIR = join(CRATE_DIR, '..'),
  DATA_DIR = join(BENCH_DIR, 'data'),
  MCUT_ZH_DIR = join(REPO_DIR, 'mcut', 'i18n', 'zh'),
  BENCH_MD_DIR = join(CRATE_DIR, 'i18n', 'zh', 'bench'),
  OVERVIEW_ALT = 'mcut 与主流 Rust 分词库内存占用与多语种吞吐对比',
  DETAIL_ALT = 'mcut 与主流 Rust 分词库冷启动、堆分配与全场景吞吐明细',
  HOST_ID = 0,
  HOST_TITLE = 1,
  HOST_SUB = 2,
  HOST_OS = 3,
  HOST_ARCH = 4,
  CPU_MODEL = cpus()[0]?.model?.trim() || 'Apple Silicon',
  HOST_LI = [
    [
      'local',
      CPU_MODEL,
      '本机实测 · bench profile (LTO=fat)',
      platform(),
      arch()
    ]
  ],
  HOST_SUB_EN = 'local · bench profile (opt-level=3, LTO=fat)',
  LANG_ZH = 'zh',
  LANG_EN = 'en',
  SANS_FONT = 'ui-sans-serif, system-ui, -apple-system, sans-serif',
  MONO_FONT = 'ui-monospace, SFMono-Regular, Menlo, monospace',
  SVG_W = 960,
  SVG_BG = '#ffffff',
  SVG_INK = '#0f172a',
  SVG_MUTED = '#475569',
  SVG_SUBTLE = '#64748b',
  SVG_GRID = '#e2e8f0',
  SVG_TRACK = '#f1f5f9',
  SVG_CARD = '#f8fafc',
  SVG_OK_BG = '#ecfdf5',
  SVG_OK_BORDER = '#a7f3d0',
  SVG_OK_INK = '#047857',
  SVG_WIN_BG = '#dbeafe',
  SVG_WIN_BORDER = '#93c5fd',
  SVG_WIN_INK = '#1d4ed8',
  CHARABIA_STROKE = '#94a3b8',
  CASE_ORDER_LI = [
    'zh_short',
    'zh_doc',
    'zht_doc',
    'zh_search',
    'ja_doc',
    'th_doc',
    'mixed_doc'
  ],
  MAIN_CASE_LI = [
    'zh_doc',
    'zht_doc',
    'zh_search',
    'ja_doc',
    'th_doc',
    'mixed_doc'
  ],
  fmt1 = (val) => val.toFixed(1),
  fmt2 = (val) => val.toFixed(2),
  xmlEsc = (text) =>
    text
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll('"', '&quot;'),
  barStrokeAttr = (id) =>
    id === 'charabia'
      ? ' stroke="' + CHARABIA_STROKE + '" stroke-width="0.75"'
      : '',
  svgHead = (height, aria_label, title, subtitle) => [
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ' +
      SVG_W +
      ' ' +
      height +
      '" width="' +
      SVG_W +
      '" height="' +
      height +
      '" role="img" aria-label="' +
      aria_label +
      '">',
    '<rect width="' +
      SVG_W +
      '" height="' +
      height +
      '" fill="' +
      SVG_BG +
      '" rx="12"/>',
    '<rect x="0.5" y="0.5" width="' +
      (SVG_W - 1) +
      '" height="' +
      (height - 1) +
      '" fill="none" stroke="' +
      SVG_GRID +
      '" rx="12"/>',
    '<text x="24" y="34" font-family="' +
      SANS_FONT +
      '" font-size="19" font-weight="700" fill="' +
      SVG_INK +
      '">' +
      title +
      '</text>',
    '<text x="24" y="54" font-family="' +
      MONO_FONT +
      '" font-size="11.5" fill="' +
      SVG_SUBTLE +
      '">' +
      subtitle +
      '</text>'
  ],
  hostTitle = (host) => host[HOST_TITLE],
  hostSpec = (host, lang = LANG_ZH) =>
    host[HOST_OS] +
    ' · ' +
    host[HOST_ARCH] +
    ' · ' +
    (lang === LANG_ZH ? host[HOST_SUB] : HOST_SUB_EN),
  engineFind = (data, name) => data.engine_li.find((eng) => eng.name === name),
  caseAlloc = (eng, case_id) =>
    eng?.case_li?.find((row) => row.case === case_id) ?? null,
  caseRate = (eng, case_id) => caseAlloc(eng, case_id)?.mb_per_sec ?? null
