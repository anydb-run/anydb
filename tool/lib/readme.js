import { execFileSync } from 'node:child_process'
import { realpathSync } from 'node:fs'

export const REPO_SLUG = 0,
  REPO_ROOT = 1,
  REPO_BRANCH = 2,
  REPO_HOST = 3

const ATOMGIT_HOST = 'atomgit.com',
  GITHUB_HOST = 'github.com',
  DEFAULT_HOST = ATOMGIT_HOST,
  DEFAULT_BRANCH = 'main',
  GIT_OPTS = { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] },
  WEB_HOST_ALIAS = {
    'ssh.github.com': GITHUB_HOST,
    'ssh.atomgit.com': ATOMGIT_HOST
  },
  SCHEME_RE = /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//,
  USER_RE = /^[^@/]+@/,
  PORT_RE = /^\d+$/,
  LINE_RE = /^(\S+)\s+(\S+)(?:\s+\((\w+)\))?$/,
  ORIGIN = 'origin',
  UPSTREAM = 'upstream',
  FETCH = 'fetch',
  SVG_VER = '2.2.2',
  SVG_PREFIX = `https://fastly.jsdelivr.net/npm/@i18n.site/svg@${SVG_VER}/`,
  SVG_MARKER = '@i18n.site/svg',
  MDT_PREFIX = '<+',
  SVG_LINK_RE =
    /\[!\[[^\]]*\]\([^)\n]*@i18n\.site\/svg[^)\n]*\)\]\([^)\s]+\)/g,
  I18N_README_RE = /(?:^|[/(])i18n\/[^/)\s]+\/README\.md/,
  I18N_LINK_RE =
    /\[(?:!\[[^\]]*\]\([^)\n]*\)|[^\]]+)\]\((?:[^)\s]*\/)?i18n\/[^/)\s]+\/README\.md\)/g,
  SEP_RE = /[\s|·/•-]+/g,
  BADGE_ITEM =
    '(?:!\\[[^\\]]*\\]\\([^)\\s]+\\)|\\[!\\[[^\\]]*\\]\\([^)\\s]+\\)\\]\\([^)\\s]+\\))',
  BADGE_RE = new RegExp(`^${BADGE_ITEM}(?:\\s+${BADGE_ITEM})*$`),
  NL = '\n',
  CRLF = '\r\n'

// Language codes and native display names matching @i18n.site/lang.
const LANG_CODE = [
    'en',
    'zh',
    'fr',
    'de',
    'es',
    'ja',
    'ar',
    'pt',
    'ru',
    'it',
    'nl',
    'ko',
    'tr',
    'id',
    'zh-TW',
    'hi',
    'pl',
    'ta',
    'ga',
    'sv',
    'bn',
    'he',
    'th',
    'no',
    'vi',
    'mr',
    'ms',
    'da',
    'ro',
    'ur',
    'cs',
    'fa',
    'te',
    'pa',
    'kn',
    'gu',
    'el',
    'fi',
    'ca',
    'gd',
    'kk',
    'tl',
    'sw',
    'ug',
    'hu',
    'uk',
    'uz',
    'ml',
    'sk',
    'af',
    'hr',
    'sr',
    'bg',
    'am',
    'cy',
    'or',
    'si',
    'eu',
    'lt',
    'be',
    'gl',
    'my',
    'sl',
    'az',
    'as',
    'km',
    'ne',
    'ku',
    'lv',
    'et',
    'tt',
    'is',
    'ka',
    'sq',
    'hy',
    'mn',
    'ky',
    'mk',
    'lo',
    'tg',
    'eo',
    'nn',
    'ckb'
  ],
  LANG_NAME = [
    'English',
    '简体中文',
    'Français',
    'Deutsch',
    'Español',
    '日本語',
    'العربية',
    'Português',
    'Русский',
    'Italiano',
    'Nederlands',
    '한국어',
    'Türkçe',
    'Indonesia',
    '正體中文',
    'हिन्दी',
    'Polski',
    'தமிழ்',
    'Gaeilge',
    'Svenska',
    'বাংলা',
    'עברית',
    'ไทย',
    'Norsk',
    'Tiếng Việt',
    'मराठी',
    'Bahasa Melayu',
    'Dansk',
    'Română',
    'اردو',
    'Čeština',
    'فارسی',
    'తెలుగు',
    'ਪੰਜਾਬੀ',
    'ಕನ್ನಡ',
    'ગુજરાતી',
    'Ελληνικά',
    'Suomi',
    'Català',
    'Gàidhlig',
    'Қазақша',
    'Filipino',
    'Kiswahili',
    'ئۇيغۇرچە',
    'Magyar',
    'Українська',
    'Oʻzbekcha',
    'മലയാളം',
    'Slovenčina',
    'Afrikaans',
    'Hrvatski',
    'Српски',
    'Български',
    'አማርኛ',
    'Cymraeg',
    'ଓଡ଼ିଆ',
    'සිංහල',
    'Euskara',
    'Lietuvių',
    'Беларуская',
    'Galego',
    'မြန်မာ',
    'Slovenščina',
    'Azərbaycanca',
    'অসমীয়া',
    'ខ្មែរ',
    'नेपाली',
    'Kurdî',
    'Latviešu',
    'Eesti',
    'Татарча',
    'Íslenska',
    'ქართული',
    'Shqip',
    'Հայերեն',
    'Монгол',
    'Кыргызча',
    'Македонски',
    'ລາວ',
    'Тоҷикӣ',
    'Esperanto',
    'Nynorsk',
    'سۆرانی'
  ]

const gitExec = (cwd, ...argLi) => {
  try {
    return execFileSync('git', ['-C', cwd, ...argLi], GIT_OPTS).trim()
  } catch {
    return ''
  }
}

const remoteParse = (remote) => {
  if (!remote) return ['', '']
  const raw = remote.trim()
  if (
    raw.startsWith('/') ||
    raw.startsWith('.') ||
    (!raw.includes('://') && !raw.includes(':'))
  ) {
    return ['', '']
  }
  const repo = raw
      .replace(/\/+$/, '')
      .replace(/\.git$/, '')
      .replace(SCHEME_RE, '')
      .replace(USER_RE, ''),
    [head, ...restLi] = repo.split('/'),
    [hostName, ...colonLi] = head.split(':'),
    segLi = colonLi.filter((seg) => !PORT_RE.test(seg)),
    partLi = [...segLi, ...restLi].filter(Boolean),
    rawHost = hostName.toLowerCase(),
    host = WEB_HOST_ALIAS[rawHost] || rawHost
  return !host || partLi.length < 2
    ? ['', '']
    : [host, partLi.slice(-2).join('/')]
}

const hostRank = (host) =>
    host === ATOMGIT_HOST ? 0 : host === GITHUB_HOST ? 1 : 2,
  nameRank = (name) => (name === ORIGIN ? 0 : name === UPSTREAM ? 1 : 2),
  kindRank = (kind) => (kind === FETCH ? 0 : 1)

const remotePick = (remoteText) => {
  if (!remoteText) return ['', '', '']
  let best = ['', '', ''],
    bestScore = Infinity
  for (const line of remoteText.split('\n')) {
    const match = line.trim().match(LINE_RE)
    if (!match) continue
    const [, name, url, kind = FETCH] = match,
      [host, slug] = remoteParse(url)
    if (!slug) continue
    const score = hostRank(host) * 100 + nameRank(name) * 10 + kindRank(kind)
    if (score < bestScore) {
      bestScore = score
      best = [name, host, slug]
    }
  }
  return best
}

const remoteHead = (cwd, name) => {
  if (!name) return ''
  const out = gitExec(
      cwd,
      'symbolic-ref',
      '--short',
      `refs/remotes/${name}/HEAD`
    ),
    prefix = `${name}/`
  return out.startsWith(prefix) ? out.slice(prefix.length) : out
}

const repoBranch = (cwd, remoteName) =>
  remoteHead(cwd, remoteName) ||
  (remoteName !== ORIGIN ? remoteHead(cwd, ORIGIN) : '') ||
  gitExec(cwd, 'symbolic-ref', '--short', 'HEAD') ||
  DEFAULT_BRANCH

// Inspect git repo metadata for cwd: [slug, root, branch, host].
export const repoInfo = (cwd) => {
  const rawRoot = gitExec(cwd, 'rev-parse', '--show-toplevel')
  if (!rawRoot) return ['', '', DEFAULT_BRANCH, '']
  const root = realpathSync(rawRoot),
    [name, host, slug] = remotePick(gitExec(cwd, 'remote', '-v'))
  return [slug, root, repoBranch(cwd, name), host]
}

const pathEncode = (path) =>
  path.split('/').filter(Boolean).map(encodeURIComponent).join('/')

const blobUrl = (slug, branch, repoPath, host = DEFAULT_HOST) =>
  `https://${host || DEFAULT_HOST}/${slug}/blob/${pathEncode(branch || DEFAULT_BRANCH)}/${pathEncode(repoPath)}`

const langUrl = (code, relDir, slug, branch, host) => {
  const subPath = `i18n/${code}/README.md`
  if (!slug) return `./${subPath}`
  const cleanDir = relDir
      ? relDir.replace(/^\.\/+/, '').replace(/^\/+|\/+$/g, '')
      : '',
    repoPath =
      cleanDir && cleanDir !== '.' ? `${cleanDir}/${subPath}` : subPath
  return blobUrl(slug, branch, repoPath, host)
}

export const langLineIs = (line) => {
  const trimmed = line.trim()
  if (!trimmed || trimmed.startsWith(MDT_PREFIX)) return false
  if (trimmed.includes(SVG_MARKER)) {
    return trimmed.replace(SVG_LINK_RE, '').replace(SEP_RE, '') === ''
  }
  if (!I18N_README_RE.test(trimmed)) return false
  return trimmed.replace(I18N_LINK_RE, '').replace(SEP_RE, '') === ''
}

export const badgeLineIs = (line) => {
  const trimmed = line.trim()
  return !!trimmed && !langLineIs(trimmed) && BADGE_RE.test(trimmed)
}

export const langBar = (relDir, slug, branch, host) =>
  LANG_CODE.map(
    (code, idx) =>
      `[![${LANG_NAME[idx]}](${SVG_PREFIX}${code}.svg)](${langUrl(code, relDir, slug, branch, host)})`
  ).join(' ')

const topBlankTrim = (lineLi) => {
  const idx = lineLi.findIndex((line) => line.trim() !== '')
  return idx === -1 ? [] : lineLi.slice(idx)
}

export const mdtUpdate = (text, navLine) => {
  const keptLi = text
      .replaceAll(CRLF, NL)
      .split(NL)
      .filter((line) => !langLineIs(line)),
    cleanLi = topBlankTrim(keptLi)

  if (cleanLi.length > 0 && badgeLineIs(cleanLi[0])) {
    const badgeLine = cleanLi[0],
      bodyLi = topBlankTrim(cleanLi.slice(1))
    if (bodyLi.length === 0) return `${badgeLine}${NL}${NL}${navLine}${NL}`
    return [badgeLine, '', navLine, '', ...bodyLi].join(NL)
  }

  if (cleanLi.length === 0) return `${navLine}${NL}`
  return [navLine, '', ...cleanLi].join(NL)
}
