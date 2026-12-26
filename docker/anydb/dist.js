#!/usr/bin/env bun
/**
 * Build and publish multi-architecture (`linux/amd64`, `linux/arm64`) minimal
 * AnyDB Docker images (`anydbd` + `anydb` CLI on `gcr.io/distroless/cc-debian13:nonroot`).
 *
 * Usage:
 *   ./dist.js [options]
 *
 * Options:
 *   --image <repo>        Target repository (default: <docker-user>/anydb or anydb/anydb)
 *   --tag <tag>           Add extra tag (repeatable; defaults to :<ver>, :<ver>-<sha>, :latest)
 *   --platforms <list>    Comma-separated targets (default: linux/amd64,linux/arm64)
 *   --glibc <ver>         Target glibc ABI for cargo-zigbuild (default: 2.36)
 *   --context <name>      Explicit Docker context (auto-detects active daemon if omitted)
 *   --builder <name>      Explicit buildx builder name (auto-reuses existing docker-container builder)
 *   --skip-build          Reuse existing binaries in target/<rust-target>/release
 *   --no-push             Build locally (single platform --load or cache only without --push)
 *   --readme <path>       README file to sync to Docker Hub Overview (default: README.md / i18n/en/README.md)
 *   --readme-only         Only sync Docker Hub repository Overview without building/pushing images
 *   --no-readme           Skip syncing Docker Hub repository Overview after pushing
 *   --dry-run             Print resolved configuration and commands without building/pushing
 *   -h, --help            Print help
 */

import {
  chmodSync,
  existsSync,
  mkdirSync,
  readFileSync,
  statSync
} from 'node:fs'
import { copyFile, mkdir, rm } from 'node:fs/promises'
import { homedir } from 'node:os'
import { dirname, join, resolve } from 'node:path'

const DOCKER_DIR = dirname(import.meta.path)
const ANYDB_DIR = resolve(DOCKER_DIR, '..', '..')
const DIST_DIR = join(DOCKER_DIR, '.dist')
const DEFAULT_GLIBC = '2.36'
const FALLBACK_BUILDER = 'anydb-multiarch'
const CONTEXT_CANDIDATES = ['orbstack', 'default', 'kiri', 'vm64']
const DOCKER_HUB_README_MAX_BYTES = 25000
const DOCKER_HUB_SHORT_DESC =
  'Multi-protocol distributed database (PostgreSQL, Valkey) with symmetric storage'

const PLATFORM_MAP = {
  'linux/amd64': 'x86_64-unknown-linux-gnu',
  'linux/arm64': 'aarch64-unknown-linux-gnu'
}

function usage() {
  console.log(`Usage: ./dist.js [options]

Options:
  --image <repo>        Target repository (default: DOCKER_IMAGE or anydb/anydb)
  --tag <tag>           Extra tag (can repeat; default tags: :<version>, :<version>-<sha>, :latest)
  --platforms <list>    Comma-separated platforms (default: linux/amd64,linux/arm64)
  --glibc <ver>         cargo-zigbuild glibc version suffix (default: ${DEFAULT_GLIBC})
  --context <name>      Docker context to use (auto-probed when omitted)
  --builder <name>      Buildx docker-container builder name (auto-reuses active container builder)
  --skip-build          Skip cargo zigbuild and reuse existing release binaries
  --no-push             Build without pushing to registry (loads if single platform)
  --readme <path>       Markdown file for Docker Hub Overview (default: README.md, fallback i18n/en/README.md)
  --readme-only         Only update Docker Hub Overview and exit without building images
  --no-readme           Skip updating Docker Hub Overview after pushing images
  --dry-run             Show planned actions without running builds or pushes
  -h, --help            Show this message`)
}

function nativePlatform() {
  if (process.arch === 'x64') return 'linux/amd64'
  if (process.arch === 'arm64') return 'linux/arm64'
  throw new Error(
    `Unsupported host arch "${process.arch}" for native Docker build`
  )
}

function parseArgs(argv) {
  let explicitPlatforms = false
  const opts = {
    image: process.env.DOCKER_IMAGE || '',
    tags: [],
    platforms: ['linux/amd64', 'linux/arm64'],
    glibc: process.env.ANYDB_GLIBC || DEFAULT_GLIBC,
    context: process.env.DOCKER_CONTEXT || '',
    builder: process.env.ANYDB_BUILDX_BUILDER || '',
    skipBuild: false,
    noPush: false,
    readme: '',
    readmeOnly: false,
    noReadme: false,
    dryRun: false
  }

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    const next = () => {
      if (i + 1 >= argv.length) {
        throw new Error(`Missing value for option ${arg}`)
      }
      return argv[++i]
    }

    if (arg === '-h' || arg === '--help') {
      usage()
      process.exit(0)
    } else if (arg === '--image') {
      opts.image = next()
    } else if (arg.startsWith('--image=')) {
      opts.image = arg.slice(8)
    } else if (arg === '--tag') {
      opts.tags.push(next())
    } else if (arg.startsWith('--tag=')) {
      opts.tags.push(arg.slice(6))
    } else if (arg === '--platforms') {
      explicitPlatforms = true
      opts.platforms = next()
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
    } else if (arg.startsWith('--platforms=')) {
      explicitPlatforms = true
      opts.platforms = arg
        .slice(12)
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
    } else if (arg === '--glibc') {
      opts.glibc = next()
    } else if (arg.startsWith('--glibc=')) {
      opts.glibc = arg.slice(8)
    } else if (arg === '--context') {
      opts.context = next()
    } else if (arg.startsWith('--context=')) {
      opts.context = arg.slice(10)
    } else if (arg === '--builder') {
      opts.builder = next()
    } else if (arg.startsWith('--builder=')) {
      opts.builder = arg.slice(10)
    } else if (arg === '--skip-build') {
      opts.skipBuild = true
    } else if (arg === '--no-push') {
      opts.noPush = true
    } else if (arg === '--readme') {
      opts.readme = next()
    } else if (arg.startsWith('--readme=')) {
      opts.readme = arg.slice(9)
    } else if (arg === '--readme-only') {
      opts.readmeOnly = true
    } else if (arg === '--no-readme') {
      opts.noReadme = true
    } else if (arg === '--dry-run') {
      opts.dryRun = true
    } else {
      throw new Error(`Unknown argument: ${arg}`)
    }
  }

  if (opts.noPush && !explicitPlatforms) {
    opts.platforms = [nativePlatform()]
  }

  for (const p of opts.platforms) {
    if (!PLATFORM_MAP[p]) {
      throw new Error(
        `Unsupported platform "${p}". Supported: ${Object.keys(PLATFORM_MAP).join(', ')}`
      )
    }
  }

  return opts
}

function runCapture(cmd, cwd = ANYDB_DIR) {
  const proc = Bun.spawnSync(cmd, {
    cwd,
    stdout: 'pipe',
    stderr: 'pipe'
  })
  return {
    code: proc.exitCode,
    stdout: proc.stdout.toString(),
    stderr: proc.stderr.toString()
  }
}

async function runChecked(cmd, cwd = ANYDB_DIR, label = cmd[0]) {
  console.log(`$ ${cmd.join(' ')}`)
  const proc = Bun.spawn(cmd, {
    cwd,
    stdout: 'inherit',
    stderr: 'inherit',
    stdin: 'inherit'
  })
  const code = await proc.exited
  if (code !== 0) {
    throw new Error(`${label} failed with exit code ${code}`)
  }
}

function readWorkspaceVersion() {
  const toml = readFileSync(join(ANYDB_DIR, 'Cargo.toml'), 'utf8')
  const section = toml.match(/\[workspace\.package\]([\s\S]*?)(?:\n\[|$)/)
  const verMatch = section?.[1]?.match(/^\s*version\s*=\s*"([^"]+)"/m)
  return verMatch?.[1] || '0.1.0'
}

function readGitRevision() {
  const res = runCapture(['git', 'rev-parse', '--short', 'HEAD'], ANYDB_DIR)
  return res.code === 0 ? res.stdout.trim() : 'unknown'
}

function detectDockerHubUser() {
  try {
    const cfgPath = join(homedir(), '.docker', 'config.json')
    if (!existsSync(cfgPath)) return ''
    const cfg = JSON.parse(readFileSync(cfgPath, 'utf8'))
    const auths = cfg.auths || {}
    for (const key of [
      'https://index.docker.io/v1/',
      'https://index.docker.io/v1/access-token'
    ]) {
      const token = auths[key]?.auth
      if (token) {
        const user = Buffer.from(token, 'base64')
          .toString('utf8')
          .split(':')[0]
          ?.trim()
        if (user) return user
      }
    }
  } catch {
    // Ignore parse failures and fall back to default org.
  }
  return ''
}

function parseDockerHubRepo(image) {
  let clean = image.trim()
  if (clean.startsWith('docker.io/')) {
    clean = clean.slice('docker.io/'.length)
  }
  const parts = clean.split('/').filter(Boolean)
  if (parts.length !== 2) return null
  const [namespace, repo] = parts
  if (namespace.includes('.') || namespace.includes(':')) return null
  return { namespace, repo }
}

function decodeBasicAuth(b64) {
  if (!b64) return null
  const decoded = Buffer.from(b64, 'base64').toString('utf8')
  const idx = decoded.indexOf(':')
  if (idx < 0) return { user: '', secret: decoded }
  return {
    user: decoded.slice(0, idx).trim(),
    secret: decoded.slice(idx + 1)
  }
}

function runCredentialHelper(helperName, serverUrl) {
  const bin = `docker-credential-${helperName}`
  if (!Bun.which(bin)) return null
  const proc = Bun.spawnSync([bin, 'get'], {
    stdin: Buffer.from(`${serverUrl}\n`),
    stdout: 'pipe',
    stderr: 'pipe'
  })
  if (proc.exitCode !== 0) return null
  try {
    const parsed = JSON.parse(proc.stdout.toString('utf8'))
    const user = String(parsed.Username || '').trim()
    const secret = String(parsed.Secret || '')
    return secret ? { user, secret } : null
  } catch {
    return null
  }
}

function resolveDockerHubAuth() {
  const envUser = (process.env.DOCKER_HUB_USERNAME || '').trim()
  const envSecret =
    process.env.DOCKER_HUB_TOKEN || process.env.DOCKER_HUB_PASSWORD || ''
  if (envUser && envSecret) {
    return { user: envUser, secret: envSecret, accessToken: '' }
  }

  const cfgPath = join(homedir(), '.docker', 'config.json')
  if (!existsSync(cfgPath)) {
    throw new Error(
      'Docker Hub credentials not found (~/.docker/config.json missing). Run `docker login` or set DOCKER_HUB_USERNAME and DOCKER_HUB_TOKEN.'
    )
  }

  let cfg
  try {
    cfg = JSON.parse(readFileSync(cfgPath, 'utf8'))
  } catch (err) {
    throw new Error(
      `Failed to parse ~/.docker/config.json: ${err?.message || err}`
    )
  }

  const auths = cfg.auths || {}
  const serverKey = 'https://index.docker.io/v1/'
  let primary = decodeBasicAuth(auths[serverKey]?.auth)

  if (!primary?.secret) {
    const helperName = cfg.credHelpers?.[serverKey] || cfg.credsStore
    if (helperName) {
      primary = runCredentialHelper(helperName, serverKey)
    }
  }

  const jwtEntry = decodeBasicAuth(
    auths['https://index.docker.io/v1/access-token']?.auth
  )
  const accessToken = jwtEntry?.secret || ''
  const user = primary?.user || jwtEntry?.user || envUser
  const secret = primary?.secret || envSecret

  if (!user || (!secret && !accessToken)) {
    throw new Error(
      'Docker Hub credentials not found in ~/.docker/config.json or credential store. Run `docker login`.'
    )
  }

  return { user, secret, accessToken }
}

async function getDockerHubAuthHeader(creds) {
  if (creds.secret) {
    const tokenRes = await fetch('https://hub.docker.com/v2/auth/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ identifier: creds.user, secret: creds.secret })
    })
    if (tokenRes.ok) {
      const data = await tokenRes.json().catch(() => ({}))
      if (data?.access_token) return `Bearer ${data.access_token}`
    }

    const loginRes = await fetch('https://hub.docker.com/v2/users/login', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ username: creds.user, password: creds.secret })
    })
    if (loginRes.ok) {
      const data = await loginRes.json().catch(() => ({}))
      if (data?.token) return `JWT ${data.token}`
    }

    if (creds.accessToken) {
      return `Bearer ${creds.accessToken}`
    }

    const tokenErr = await tokenRes.text().catch(() => '')
    const loginErr = await loginRes.text().catch(() => '')
    throw new Error(
      `Docker Hub authentication failed (/v2/auth/token HTTP ${tokenRes.status} ${tokenErr}; /v2/users/login HTTP ${loginRes.status} ${loginErr})`
    )
  }

  if (creds.accessToken) {
    return `Bearer ${creds.accessToken}`
  }
  throw new Error('Docker Hub authentication failed: no usable token or secret')
}

function formatMarkdownForDockerHub(markdown) {
  const badgeLineRe = /^(?:\s*\[!\[[^\]]*\]\([^)]+\)\]\([^)]+\)\s*)+$/
  const badgeItemRe = /\[!\[([^\]]*)\]\([^)]+\)\]\(([^)]+)\)/g
  const out = []
  let inFence = false

  for (const line of markdown.split('\n')) {
    const trimmed = line.trimStart()
    if (trimmed.startsWith('```') || trimmed.startsWith('~~~')) {
      inFence = !inFence
      out.push(line)
      continue
    }
    if (!inFence && badgeLineRe.test(line)) {
      const links = []
      for (const m of line.matchAll(badgeItemRe)) {
        const label = m[1]?.trim() || m[2]
        links.push(`[${label}](${m[2]})`)
      }
      if (links.length > 0) {
        out.push(links.join(' · '))
        continue
      }
    }
    out.push(line)
  }

  return out.join('\n')
}

function resolveReadmeSource(readmeOverride) {
  if (readmeOverride) {
    const targetPath = resolve(DOCKER_DIR, readmeOverride)
    if (!existsSync(targetPath)) {
      throw new Error(`README file not found: ${targetPath}`)
    }
    const content = formatMarkdownForDockerHub(readFileSync(targetPath, 'utf8'))
    const bytes = Buffer.byteLength(content, 'utf8')
    if (bytes > DOCKER_HUB_README_MAX_BYTES) {
      throw new Error(
        `README ${targetPath} is ${bytes} UTF-8 bytes, exceeding Docker Hub limit (${DOCKER_HUB_README_MAX_BYTES} bytes)`
      )
    }
    return { path: targetPath, content, bytes }
  }

  const candidates = [
    resolve(ANYDB_DIR, '..', 'docker', 'README.md'),
    join(DOCKER_DIR, 'README.md'),
    join(DOCKER_DIR, 'i18n', 'en', 'README.md')
  ]
  for (const candidate of candidates) {
    if (!existsSync(candidate)) continue
    const content = formatMarkdownForDockerHub(readFileSync(candidate, 'utf8'))
    const bytes = Buffer.byteLength(content, 'utf8')
    if (bytes <= DOCKER_HUB_README_MAX_BYTES) {
      return { path: candidate, content, bytes }
    }
    console.warn(
      `Note: ${candidate} (${bytes} bytes) exceeds Docker Hub ${DOCKER_HUB_README_MAX_BYTES}-byte Overview limit; trying fallback.`
    )
  }

  throw new Error(
    `No README under ${DOCKER_HUB_README_MAX_BYTES} UTF-8 bytes found (checked README.md and i18n/en/README.md).`
  )
}

async function syncDockerHubReadme(image, readmeOverride, dryRun) {
  const parsed = parseDockerHubRepo(image)
  if (!parsed) {
    console.log(`Skipping Docker Hub Overview sync for non-Hub image: ${image}`)
    return
  }

  const { namespace, repo } = parsed
  const {
    path: readmePath,
    content,
    bytes
  } = resolveReadmeSource(readmeOverride)
  const endpoint = `https://hub.docker.com/v2/repositories/${namespace}/${repo}/`

  if (dryRun) {
    console.log(
      `[dry-run] PATCH ${endpoint} (README: ${readmePath}, ${bytes} bytes)`
    )
    return
  }

  console.log(
    `\n>>> Syncing Docker Hub Overview (${readmePath}, ${bytes} bytes)...`
  )
  const creds = resolveDockerHubAuth()
  let authHeader = await getDockerHubAuthHeader(creds)
  const payload = JSON.stringify({
    description: DOCKER_HUB_SHORT_DESC,
    full_description: content
  })

  let res = await fetch(endpoint, {
    method: 'PATCH',
    headers: {
      'Content-Type': 'application/json',
      Authorization: authHeader
    },
    body: payload
  })

  if (
    (res.status === 401 || res.status === 403) &&
    creds.accessToken &&
    authHeader !== `Bearer ${creds.accessToken}`
  ) {
    authHeader = `Bearer ${creds.accessToken}`
    res = await fetch(endpoint, {
      method: 'PATCH',
      headers: {
        'Content-Type': 'application/json',
        Authorization: authHeader
      },
      body: payload
    })
  }

  if (!res.ok) {
    const errBody = await res.text().catch(() => '')
    throw new Error(
      `Docker Hub Overview sync failed (HTTP ${res.status}): ${errBody}`
    )
  }

  console.log(
    `Synced Docker Hub Overview: https://hub.docker.com/r/${namespace}/${repo} (${bytes} bytes from ${readmePath})`
  )
}

function detectDockerContext(explicit) {
  if (explicit) {
    const res = runCapture(['docker', '--context', explicit, 'info'])
    if (res.code !== 0) {
      throw new Error(
        `Docker context "${explicit}" is unreachable: ${res.stderr.trim()}`
      )
    }
    return explicit
  }

  if (runCapture(['docker', 'info']).code === 0) {
    const active = runCapture(['docker', 'context', 'show'])
    return active.code === 0 ? active.stdout.trim() : ''
  }

  const listRes = runCapture([
    'docker',
    'context',
    'ls',
    '--format',
    '{{.Name}}'
  ])
  const discovered =
    listRes.code === 0
      ? listRes.stdout
          .split('\n')
          .map((s) => s.trim())
          .filter(Boolean)
      : []
  const probeOrder = [...new Set([...CONTEXT_CANDIDATES, ...discovered])]

  for (const name of probeOrder) {
    if (runCapture(['docker', '--context', name, 'info']).code === 0) {
      return name
    }
  }

  throw new Error(
    'No running Docker daemon found across default/vm64/orbstack/kiri contexts. Start Docker or pass --context <name>.'
  )
}

function builderSupportsAll(inspectStdout, platforms) {
  if (/Driver:\s+docker-container/.test(inspectStdout)) return true
  if (/Driver:\s+docker\b/.test(inspectStdout)) {
    const platLine = inspectStdout.match(/^Platforms:\s*(.+)$/m)?.[1] || ''
    return platforms.every((p) => platLine.includes(p))
  }
  return false
}

function detectBuilder(dockerPrefix, dockerContext, explicit, platforms) {
  if (explicit) return explicit
  if (dockerContext) {
    const inspectCtx = runCapture(
      [...dockerPrefix, 'buildx', 'inspect', dockerContext],
      DOCKER_DIR
    )
    if (
      inspectCtx.code === 0 &&
      builderSupportsAll(inspectCtx.stdout, platforms)
    ) {
      return dockerContext
    }
  }
  const inspectCur = runCapture(
    [...dockerPrefix, 'buildx', 'inspect'],
    DOCKER_DIR
  )
  if (
    inspectCur.code === 0 &&
    builderSupportsAll(inspectCur.stdout, platforms)
  ) {
    const nameMatch = inspectCur.stdout.match(/^Name:\s+(\S+)/m)
    if (nameMatch?.[1]) return nameMatch[1]
  }
  return FALLBACK_BUILDER
}

function ensureTools(opts) {
  if (!opts.skipBuild && !Bun.which('cargo-zigbuild')) {
    throw new Error(
      'cargo-zigbuild is required for cross-compiling linux/amd64 + linux/arm64 binaries'
    )
  }
  if (!opts.skipBuild && !Bun.which('zig')) {
    throw new Error('zig is required by cargo-zigbuild')
  }
  if (!Bun.which('docker')) {
    throw new Error('docker CLI not found in PATH')
  }
}

function ensureRustTargets(targets, dryRun) {
  const res = runCapture(['rustup', 'target', 'list', '--installed'], ANYDB_DIR)
  if (res.code !== 0) {
    throw new Error(`rustup target list failed: ${res.stderr.trim()}`)
  }
  const installed = new Set(
    res.stdout
      .split('\n')
      .map((s) => s.trim())
      .filter(Boolean)
  )
  const missing = targets.filter((t) => !installed.has(t))
  if (missing.length === 0) return

  if (dryRun) {
    console.log(`[dry-run] rustup target add ${missing.join(' ')}`)
    return
  }

  console.log(`Installing missing rustup targets: ${missing.join(', ')}`)
  const add = Bun.spawnSync(['rustup', 'target', 'add', ...missing], {
    cwd: ANYDB_DIR,
    stdout: 'inherit',
    stderr: 'inherit'
  })
  if (add.exitCode !== 0) {
    throw new Error(`rustup target add failed for ${missing.join(', ')}`)
  }
}

function ensureBuilder(dockerPrefix, builderName, dryRun) {
  const inspectCmd = [...dockerPrefix, 'buildx', 'inspect', builderName]
  const inspected = runCapture(inspectCmd, DOCKER_DIR)
  if (inspected.code === 0) {
    if (dryRun) {
      console.log(`[dry-run] reuse & bootstrap buildx builder ${builderName}`)
      return
    }
    const boot = Bun.spawnSync(
      [...dockerPrefix, 'buildx', 'inspect', '--bootstrap', builderName],
      {
        cwd: DOCKER_DIR,
        stdout: 'inherit',
        stderr: 'inherit'
      }
    )
    if (boot.exitCode !== 0) {
      throw new Error(`Failed to bootstrap buildx builder "${builderName}"`)
    }
    return
  }

  const createCmd = [
    ...dockerPrefix,
    'buildx',
    'create',
    '--name',
    builderName,
    '--driver',
    'docker-container',
    '--bootstrap'
  ]
  if (dryRun) {
    console.log(`[dry-run] ${createCmd.join(' ')}`)
    return
  }
  console.log(`Creating buildx builder "${builderName}"...`)
  const created = Bun.spawnSync(createCmd, {
    cwd: DOCKER_DIR,
    stdout: 'inherit',
    stderr: 'inherit'
  })
  if (created.exitCode !== 0) {
    throw new Error(`Failed to create buildx builder "${builderName}"`)
  }
}

function formatMiB(bytes) {
  return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`
}

async function main() {
  const opts = parseArgs(process.argv.slice(2))
  const hubUser = detectDockerHubUser() || 'anydb'
  const image = opts.image || `${hubUser}/anydb`

  if (opts.readmeOnly) {
    console.log('=== AnyDB Docker Hub Overview Sync ===')
    console.log(`Image     : ${image}`)
    await syncDockerHubReadme(image, opts.readme, opts.dryRun)
    return
  }

  ensureTools(opts)

  const version = readWorkspaceVersion()
  const revision = readGitRevision()

  const tagSet = new Set(
    opts.tags.length > 0
      ? opts.tags
      : [version, `${version}-${revision}`, 'latest']
  )
  const fullTags = [...tagSet].map((t) => `${image}:${t}`)

  const dockerContext =
    opts.dryRun && opts.context
      ? opts.context
      : detectDockerContext(opts.context)
  const dockerPrefix = dockerContext
    ? ['docker', '--context', dockerContext]
    : ['docker']
  const builderName = detectBuilder(
    dockerPrefix,
    dockerContext,
    opts.builder,
    opts.platforms
  )

  console.log('=== AnyDB Multi-Arch Docker Release ===')
  console.log(`Workspace : ${ANYDB_DIR}`)
  console.log(`DockerDir : ${DOCKER_DIR}`)
  console.log(`Version   : ${version} (${revision})`)
  console.log(`Context   : ${dockerContext || 'default'}`)
  console.log(`Builder   : ${builderName}`)
  console.log(`Platforms : ${opts.platforms.join(', ')}`)
  console.log(`glibc ABI : ${opts.glibc}`)
  console.log(`Images    : ${fullTags.join(', ')}`)
  console.log(
    `Mode      : ${opts.noPush ? 'build only (--no-push)' : 'build & push to registry'}`
  )

  const rustTargets = opts.platforms.map((p) => PLATFORM_MAP[p])
  ensureRustTargets(rustTargets, opts.dryRun)

  if (opts.dryRun) {
    for (const platform of opts.platforms) {
      const target = PLATFORM_MAP[platform]
      if (!opts.skipBuild) {
        console.log(
          `[dry-run] cargo zigbuild -Z build-std=std,panic_abort --release --features anydb_srv/mariadb --target ${target}.${opts.glibc} -p anydb_srv -p anydb_cli`
        )
      }
      console.log(
        `[dry-run] stage ${target}/release/{anydbd,anydb} -> ${DIST_DIR}/${platform}/`
      )
    }
    ensureBuilder(dockerPrefix, builderName, true)
    const buildArgs = [
      ...dockerPrefix,
      'buildx',
      'build',
      '--builder',
      builderName,
      '--platform',
      opts.platforms.join(','),
      '--build-arg',
      `VERSION=${version}`,
      '--build-arg',
      `REVISION=${revision}`,
      '--file',
      join(DOCKER_DIR, 'Dockerfile'),
      ...fullTags.flatMap((t) => ['-t', t]),
      opts.noPush ? (opts.platforms.length === 1 ? '--load' : '') : '--push',
      DOCKER_DIR
    ].filter(Boolean)
    console.log(`[dry-run] ${buildArgs.join(' ')}`)
    if (!opts.noPush && !opts.noReadme) {
      await syncDockerHubReadme(image, opts.readme, true)
    }
    return
  }

  await rm(DIST_DIR, { recursive: true, force: true })
  await mkdir(DIST_DIR, { recursive: true })

  try {
    // Compile native release binaries on host before starting BuildKit container.
    for (const platform of opts.platforms) {
      const target = PLATFORM_MAP[platform]
      if (!opts.skipBuild) {
        console.log(`\n>>> Compiling ${platform} (${target}.${opts.glibc})...`)
        await runChecked(
          [
            'cargo',
            'zigbuild',
            '-Z',
            'build-std=std,panic_abort',
            '--release',
            '--features',
            'anydb_srv/mariadb',
            '--target',
            `${target}.${opts.glibc}`,
            '-p',
            'anydb_srv',
            '-p',
            'anydb_cli'
          ],
          ANYDB_DIR,
          `cargo zigbuild (${target})`
        )
      }

      const relDir = join(ANYDB_DIR, 'target', target, 'release')
      const stageDir = join(DIST_DIR, platform)
      mkdirSync(stageDir, { recursive: true })

      for (const bin of ['anydbd', 'anydb']) {
        const src = join(relDir, bin)
        const dst = join(stageDir, bin)
        if (!existsSync(src)) {
          throw new Error(`Expected release binary missing: ${src}`)
        }
        await copyFile(src, dst)
        chmodSync(dst, 0o755)
        const size = statSync(dst).size
        console.log(
          `Staged ${platform}/${bin}: ${formatMiB(size)} (${size} bytes)`
        )
      }
    }

    if (opts.noPush && opts.platforms.length > 1) {
      console.warn(
        '\nNote: multi-platform build with --no-push stays in buildx cache only (docker --load only supports a single platform).'
      )
    }

    ensureBuilder(dockerPrefix, builderName, false)

    const buildxCmd = [
      ...dockerPrefix,
      'buildx',
      'build',
      '--builder',
      builderName,
      '--platform',
      opts.platforms.join(','),
      '--build-arg',
      `VERSION=${version}`,
      '--build-arg',
      `REVISION=${revision}`,
      '--file',
      join(DOCKER_DIR, 'Dockerfile'),
      ...fullTags.flatMap((t) => ['-t', t])
    ]

    if (!opts.noPush) {
      buildxCmd.push('--push')
    } else if (opts.platforms.length === 1) {
      buildxCmd.push('--load')
    }

    buildxCmd.push(DOCKER_DIR)

    console.log('\n>>> Building & packaging OCI multi-arch image...')
    await runChecked(buildxCmd, DOCKER_DIR, 'docker buildx build')

    if (!opts.noPush) {
      const inspectTarget = fullTags[fullTags.length - 1]
      console.log(`\n>>> Verifying published manifest (${inspectTarget})...`)
      await runChecked(
        [...dockerPrefix, 'buildx', 'imagetools', 'inspect', inspectTarget],
        DOCKER_DIR,
        'docker buildx imagetools inspect'
      )
      if (!opts.noReadme) {
        await syncDockerHubReadme(image, opts.readme, false)
      }
    }
  } finally {
    await rm(DIST_DIR, { recursive: true, force: true })
  }
}

await main().catch((err) => {
  console.error(`\nerror: ${err?.message || err}`)
  process.exit(1)
})
