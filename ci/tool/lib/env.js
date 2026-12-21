import { createHash } from 'node:crypto'
import { existsSync } from 'node:fs'
import { join, resolve } from 'node:path'

export const CI_TOOL_LIB_DIR = import.meta.dir
export const CI_DIR = resolve(CI_TOOL_LIB_DIR, '..', '..')
export const ANYDB_DIR = resolve(CI_DIR, '..')
export const ENV_DIR = join(CI_DIR, 'env')
export const BASE_ENV_PATH = join(ENV_DIR, 'base.env')
export const LOCAL_OVERRIDE_ENV_PATH = join(ENV_DIR, 'local.override.env')
export const COMPOSE_PATH = join(CI_DIR, 'compose.yaml')
export const DIST_DIR = join(ANYDB_DIR, 'dist')
export const WORKFLOW_DIR = join(ANYDB_DIR, '.github', 'workflows')

export const envProfilePath = (profile) => {
  if (profile !== 'local' && profile !== 'ci') {
    throw new Error(
      `Invalid env profile "${profile}". Expected "local" or "ci".`
    )
  }
  return join(ENV_DIR, `${profile}.env`)
}

const TARGET_INFO_MAP = {
  'x86_64-unknown-linux-gnu': { os: 'linux', arch: 'x86_64', ext: '' },
  'aarch64-unknown-linux-gnu': { os: 'linux', arch: 'aarch64', ext: '' },
  'aarch64-apple-darwin': { os: 'macos', arch: 'aarch64', ext: '' },
  'x86_64-apple-darwin': { os: 'macos', arch: 'x86_64', ext: '' },
  'x86_64-pc-windows-msvc': { os: 'windows', arch: 'x86_64', ext: '.exe' },
  'aarch64-pc-windows-msvc': { os: 'windows', arch: 'aarch64', ext: '.exe' }
}

const PROCESS_OVERRIDE_KEYS = [
  'DOCKER_REGISTRY',
  'APT_MIRROR',
  'ZIG_MIRROR',
  'GH_PROXY',
  'CARGO_REGISTRY_MIRROR',
  'HTTP_PROXY',
  'HTTPS_PROXY',
  'NO_PROXY',
  'BASE_IMAGE_OVERRIDE'
]

const stripQuotes = (raw) => {
  const val = raw.trim()
  if (
    (val.startsWith('"') && val.endsWith('"')) ||
    (val.startsWith("'") && val.endsWith("'"))
  ) {
    return val.slice(1, -1)
  }
  return val
}

const formatValue = (val, origRaw = '') => {
  const text = String(val)
  const hadDouble =
    origRaw.trim().startsWith('"') && origRaw.trim().endsWith('"')
  const hadSingle =
    origRaw.trim().startsWith("'") && origRaw.trim().endsWith("'")
  if (text.includes(' ') || hadDouble) return `"${text}"`
  if (hadSingle) return `'${text}'`
  return text
}

// Parses KEY=VALUE lines while keeping raw lines for comment-preserving writes.
export const envRead = async (path = BASE_ENV_PATH) => {
  const text = await Bun.file(path).text()
  const lines = text.split('\n')
  const map = {}
  for (const line of lines) {
    const trimmed = line.trim()
    if (!trimmed || trimmed.startsWith('#')) continue
    const eq = line.indexOf('=')
    if (eq < 0) continue
    const key = line.slice(0, eq).trim()
    const rawVal = line.slice(eq + 1)
    map[key] = stripQuotes(rawVal)
  }
  return { map, lines, text }
}

// Loads base.env + <profile>.env (+ local.override.env if present in local mode).
export const envLoad = async (
  profile = process.env.ANYDB_CI_ENV || 'local'
) => {
  const profilePath = envProfilePath(profile)
  const envFiles = [BASE_ENV_PATH, profilePath]
  const reads = [envRead(BASE_ENV_PATH), envRead(profilePath)]
  if (profile === 'local' && existsSync(LOCAL_OVERRIDE_ENV_PATH)) {
    envFiles.push(LOCAL_OVERRIDE_ENV_PATH)
    reads.push(envRead(LOCAL_OVERRIDE_ENV_PATH))
  }
  const results = await Promise.all(reads)
  const map = {}
  for (const res of results) {
    Object.assign(map, res.map)
  }
  for (const key of PROCESS_OVERRIDE_KEYS) {
    if (process.env[key]) {
      map[key] = process.env[key]
    }
  }
  const registry = (map.DOCKER_REGISTRY || 'docker.io').replace(/\/+$/, '')
  map.BASE_IMAGE =
    map.BASE_IMAGE_OVERRIDE ||
    `${registry}/${map.BASE_IMAGE_REPO}:${map.BASE_IMAGE_TAG}@${map.BASE_IMAGE_DIGEST}`
  map.BUILDER_IMAGE = `${map.BUILDER_IMAGE_REPO}:${map.BUILDER_IMAGE_TAG}`
  map.BUILDER_CACHE_IMAGE = `${map.BUILDER_IMAGE_REPO}:${map.BUILDER_CACHE_TAG || 'buildcache'}`
  return {
    profile,
    map,
    baseLines: results[0].lines,
    envFiles,
    targets: targetListParse(map)
  }
}

// Computes a content-addressed tag for the CI builder image definition.
export const builderContentTag = async () => {
  const hash = createHash('sha256')
  const files = [
    join(CI_DIR, 'Dockerfile'),
    join(CI_DIR, 'entrypoint.sh'),
    BASE_ENV_PATH,
    envProfilePath('ci')
  ]
  const contents = await Promise.all(
    files.map((file) => Bun.file(file).arrayBuffer())
  )
  for (const buf of contents) {
    hash.update(new Uint8Array(buf))
    hash.update('\0')
  }
  return `sha-${hash.digest('hex').slice(0, 12)}`
}

// Builds explicit child env for docker compose so profile values beat stale shell vars.
export const composeEnvFor = (loaded) => ({
  ANYDB_CI_ENV: loaded.profile,
  DOCKER_REGISTRY: loaded.map.DOCKER_REGISTRY || 'docker.io',
  APT_MIRROR: loaded.map.APT_MIRROR || '',
  RUSTUP_DIST_SERVER: loaded.map.RUSTUP_DIST_SERVER || '',
  RUSTUP_UPDATE_ROOT: loaded.map.RUSTUP_UPDATE_ROOT || '',
  ZIG_MIRROR: loaded.map.ZIG_MIRROR || '',
  GH_PROXY: loaded.map.GH_PROXY || '',
  CARGO_REGISTRY_MIRROR: loaded.map.CARGO_REGISTRY_MIRROR || ''
})

// Updates only changed keys in place while preserving comments and blank lines.
export const envApplyPatch = (lines, patchMap) => {
  const changeList = []
  const nextLines = lines.map((line) => {
    const trimmed = line.trim()
    if (!trimmed || trimmed.startsWith('#')) return line
    const eq = line.indexOf('=')
    if (eq < 0) return line
    const key = line.slice(0, eq).trim()
    if (!(key in patchMap)) return line
    const rawVal = line.slice(eq + 1)
    const oldVal = stripQuotes(rawVal)
    const newVal = String(patchMap[key])
    if (oldVal === newVal) return line
    changeList.push({ key, oldVal, newVal })
    return `${key}=${formatValue(newVal, rawVal)}`
  })
  return { text: nextLines.join('\n'), changeList }
}

export const targetInfo = (target, productPrefix = 'anydb.pg') => {
  const meta = TARGET_INFO_MAP[target]
  if (!meta) {
    throw new Error(`Unsupported target triple: ${target}`)
  }
  const stem = `${productPrefix}-${meta.os}-${meta.arch}`
  return {
    target,
    os: meta.os,
    arch: meta.arch,
    ext: meta.ext,
    stem,
    archive: `${stem}.tar.zst`,
    isLinux: meta.os === 'linux',
    isMacos: meta.os === 'macos',
    isWindows: meta.os === 'windows'
  }
}

export const targetListParse = (envMap) => {
  const prefix = envMap.PRODUCT_PREFIX || 'anydb.pg'
  const raw = envMap.TARGETS || ''
  return raw
    .split(/\s+/)
    .map((s) => s.trim())
    .filter(Boolean)
    .map((target) => targetInfo(target, prefix))
}
