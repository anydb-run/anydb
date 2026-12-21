#!/usr/bin/env bun
import { relative } from 'node:path'
import {
  ANYDB_DIR,
  BASE_ENV_PATH,
  WORKFLOW_DIR,
  envApplyPatch,
  envRead
} from './lib/env.js'
import { ghTokenRead } from './lib/exec.js'
import { workflowApplyRefs, workflowRead } from './lib/yaml.js'

const USAGE = `Usage: bun ./ci/tool/bump.js [--dry-run] [-h|--help]

Concurrently checks latest versions for:
  - GitHub Actions refs in .github/workflows/*.{yml,yaml}
  - BASE_IMAGE_DIGEST, RUST_NIGHTLY, ZIG_VERSION, CARGO_ZIGBUILD_VERSION,
    CARGO_XWIN_VERSION, APPLE_CODESIGN_VERSION, MACOS_SDK_VERSION,
    MACOS_DEPLOY_TARGET, and LINUX_GLIBC in ci/env/base.env`

const FETCH_TIMEOUT_MS = 30000

const fetchTimed = async (url, init = {}, timeoutMs = FETCH_TIMEOUT_MS) => {
  try {
    return await fetch(url, { ...init, signal: AbortSignal.timeout(timeoutMs) })
  } catch (err) {
    throw new Error(`Fetch failed for ${url}: ${err?.message || err}`)
  }
}

const ghHeaders = (token) => {
  const headers = {
    Accept: 'application/vnd.github+json',
    'User-Agent': 'anydb-ci-bump'
  }
  if (token) headers.Authorization = `Bearer ${token}`
  return headers
}

const ghJson = async (url, token) => {
  const res = await fetchTimed(url, { headers: ghHeaders(token) })
  if (res.status === 404) return null
  if (!res.ok) {
    const body = await res.text().catch(() => '')
    throw new Error(
      `GitHub API ${url} failed (${res.status}): ${body.slice(0, 200)}`
    )
  }
  return res.json()
}

const ghLatestTag = async (repo, token) => {
  const rel = await ghJson(
    `https://api.github.com/repos/${repo}/releases/latest`,
    token
  )
  if (rel?.tag_name) return String(rel.tag_name)
  const tags = await ghJson(
    `https://api.github.com/repos/${repo}/tags?per_page=10`,
    token
  )
  if (Array.isArray(tags) && tags.length > 0 && tags[0]?.name) {
    return String(tags[0].name)
  }
  throw new Error(`Could not resolve latest release or tag for ${repo}`)
}

const ghResolveActionRef = async (repo, token) => {
  const exactTag = await ghLatestTag(repo, token)
  const majorMatch = exactTag.match(/^(v\d+)(?:\.\d+)+$/)
  if (!majorMatch) return exactTag
  const majorTag = majorMatch[1]
  // Confirm the floating major tag exists before rewriting the workflow ref.
  const ref = await ghJson(
    `https://api.github.com/repos/${repo}/git/ref/tags/${majorTag}`,
    token
  )
  return ref ? majorTag : exactTag
}

const fetchDockerDigest = async (repo, tag) => {
  const fullRepo = repo.includes('/') ? repo : `library/${repo}`
  const tokenRes = await fetchTimed(
    `https://auth.docker.io/token?service=registry.docker.io&scope=repository:${fullRepo}:pull`
  )
  if (!tokenRes.ok) {
    throw new Error(
      `Docker Hub auth failed (${tokenRes.status}) for ${fullRepo}`
    )
  }
  const { token } = await tokenRes.json()
  const manifestRes = await fetchTimed(
    `https://registry-1.docker.io/v2/${fullRepo}/manifests/${tag}`,
    {
      method: 'HEAD',
      headers: {
        Authorization: `Bearer ${token}`,
        Accept: [
          'application/vnd.oci.image.index.v1+json',
          'application/vnd.docker.distribution.manifest.list.v2+json',
          'application/vnd.oci.image.manifest.v1+json',
          'application/vnd.docker.distribution.manifest.v2+json'
        ].join(', ')
      }
    }
  )
  if (!manifestRes.ok) {
    throw new Error(
      `Docker Hub manifest HEAD failed (${manifestRes.status}) for ${fullRepo}:${tag}`
    )
  }
  const digest = manifestRes.headers.get('docker-content-digest')
  if (!digest) {
    throw new Error(
      `Missing docker-content-digest header for ${fullRepo}:${tag}`
    )
  }
  return digest
}

const fetchRustNightly = async () => {
  // The manifest is ~900KB while `date` sits in the first few lines.
  const res = await fetchTimed(
    'https://static.rust-lang.org/dist/channel-rust-nightly.toml',
    {
      headers: { Range: 'bytes=0-2047' }
    }
  )
  if (!res.ok) {
    throw new Error(`Rust nightly channel fetch failed (${res.status})`)
  }
  const reader = res.body?.getReader()
  const decoder = new TextDecoder()
  let text = ''
  if (reader) {
    while (text.length < 4096) {
      const { value, done } = await reader.read()
      if (done) break
      text += decoder.decode(value, { stream: true })
      const hit = text.match(/^date\s*=\s*"(\d{4}-\d{2}-\d{2})"/m)
      if (hit) {
        await reader.cancel().catch(() => {})
        return `nightly-${hit[1]}`
      }
    }
  } else {
    text = await res.text()
  }
  const match = text.match(/^date\s*=\s*"(\d{4}-\d{2}-\d{2})"/m)
  if (!match) {
    throw new Error('Could not parse date from channel-rust-nightly.toml')
  }
  return `nightly-${match[1]}`
}

const fetchZigVersion = async () => {
  const res = await fetchTimed(
    'https://ziglang.org/download/index.json',
    {},
    60000
  )
  if (!res.ok) {
    throw new Error(`Zig index fetch failed (${res.status})`)
  }
  const index = await res.json()
  const version = Object.keys(index).find((key) => key !== 'master')
  if (!version) {
    throw new Error(
      'No release version found in ziglang.org/download/index.json'
    )
  }
  return version
}

const fetchDebianTrixieGlibc = async (fallback) => {
  try {
    const res = await fetchTimed(
      'https://sources.debian.org/api/src/glibc/',
      {},
      15000
    )
    if (!res.ok) return fallback
    const data = await res.json()
    const match = (data.versions || []).find(
      (entry) => Array.isArray(entry.suites) && entry.suites.includes('trixie')
    )
    const verMatch = match?.version?.match(/^(\d+\.\d+)/)
    return verMatch ? verMatch[1] : fallback
  } catch {
    return fallback
  }
}

const stripLeadingV = (tag) => tag.replace(/^v/, '')

const stripPrefix = (tag, prefix) =>
  tag.startsWith(prefix) ? tag.slice(prefix.length) : tag

const deployTargetFromSdk = (sdkVersion) => {
  const major = sdkVersion.split('.')[0]
  if (!/^\d+$/.test(major)) {
    throw new Error(`Unexpected macOS SDK version format: ${sdkVersion}`)
  }
  return `${major}.0`
}

const main = async () => {
  const args = process.argv.slice(2)
  if (args.includes('-h') || args.includes('--help')) {
    console.log(USAGE)
    return
  }
  const dryRun = args.includes('--dry-run')
  for (const arg of args) {
    if (arg !== '--dry-run') throw new Error(`Unknown argument: ${arg}`)
  }

  const token = ghTokenRead()

  // Phase 1: concurrently scan workflow YAML files and read ci/env/base.env.
  const glob = new Bun.Glob('*.{yml,yaml}')
  const wfPathList = []
  for await (const name of glob.scan({ cwd: WORKFLOW_DIR, absolute: true })) {
    wfPathList.push(name)
  }
  wfPathList.sort()

  const [envData, wfList] = await Promise.all([
    envRead(BASE_ENV_PATH),
    Promise.all(wfPathList.map((path) => workflowRead(path)))
  ])

  const actionRepoSet = new Set()
  for (const wf of wfList) {
    for (const ref of wf.refList) {
      actionRepoSet.add(ref.repo)
    }
  }
  const actionRepoList = [...actionRepoSet].sort()

  // Phase 2: fetch every upstream version in one concurrent batch.
  const [
    actionRefEntries,
    baseImageDigest,
    rustNightly,
    zigVersion,
    zigbuildTag,
    xwinTag,
    codesignTag,
    macosSdkTag,
    linuxGlibc
  ] = await Promise.all([
    Promise.all(
      actionRepoList.map(async (repo) => [
        repo,
        await ghResolveActionRef(repo, token)
      ])
    ),
    fetchDockerDigest(
      envData.map.BASE_IMAGE_REPO || 'library/debian',
      envData.map.BASE_IMAGE_TAG || 'trixie-slim'
    ),
    fetchRustNightly(),
    fetchZigVersion(),
    ghLatestTag('rust-cross/cargo-zigbuild', token),
    ghLatestTag('rust-cross/cargo-xwin', token),
    ghLatestTag('indygreg/apple-platform-rs', token),
    ghLatestTag('joseluisq/macosx-sdks', token),
    fetchDebianTrixieGlibc(envData.map.LINUX_GLIBC || '2.41')
  ])

  const actionRefMap = new Map(actionRefEntries)
  const macosSdkVersion = stripLeadingV(macosSdkTag)
  const envPatch = {
    BASE_IMAGE_DIGEST: baseImageDigest,
    RUST_NIGHTLY: rustNightly,
    ZIG_VERSION: zigVersion,
    CARGO_ZIGBUILD_VERSION: stripLeadingV(zigbuildTag),
    CARGO_XWIN_VERSION: stripLeadingV(xwinTag),
    APPLE_CODESIGN_VERSION: stripPrefix(codesignTag, 'apple-codesign/'),
    MACOS_SDK_VERSION: macosSdkVersion,
    MACOS_DEPLOY_TARGET: deployTargetFromSdk(macosSdkVersion),
    LINUX_GLIBC: linuxGlibc
  }

  // Phase 3: compute AST and env diffs in memory.
  const envRes = envApplyPatch(envData.lines, envPatch)
  const writeList = []
  const changeRows = []

  for (const ch of envRes.changeList) {
    changeRows.push({
      file: relative(ANYDB_DIR, BASE_ENV_PATH),
      key: ch.key,
      oldVal: ch.oldVal,
      newVal: ch.newVal
    })
  }
  if (envRes.changeList.length > 0) {
    writeList.push({ path: BASE_ENV_PATH, text: envRes.text })
  }

  for (const wf of wfList) {
    const res = workflowApplyRefs(wf, actionRefMap)
    for (const ch of res.changeList) {
      changeRows.push({
        file: relative(ANYDB_DIR, wf.path),
        key: ch.key,
        oldVal: ch.oldVal,
        newVal: ch.newVal
      })
    }
    if (res.changeList.length > 0) {
      writeList.push({ path: wf.path, text: res.text })
    }
  }

  if (changeRows.length === 0) {
    console.log('Everything is already up to date.')
    return
  }

  console.log(`Found ${changeRows.length} update(s):`)
  for (const row of changeRows) {
    console.log(`  ${row.file} | ${row.key} | ${row.oldVal} -> ${row.newVal}`)
  }

  if (dryRun) {
    console.log('Dry run enabled; no files were modified.')
    return
  }

  // Phase 4: write modified files concurrently.
  await Promise.all(writeList.map((item) => Bun.write(item.path, item.text)))
  console.log(`Updated ${writeList.length} file(s).`)
}

await main()
