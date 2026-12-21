import { existsSync } from 'node:fs'
import { mkdir, open, rename, rm } from 'node:fs/promises'
import { homedir } from 'node:os'
import { basename, join } from 'node:path'
import { runCapture } from './exec.js'

const CACHE_DIR = join(homedir(), '.cache', 'anydb-ci')

const ZIG_MIRROR_FALLBACK = [
  'https://zig.bcr.ist',
  'https://zig.chainsafe.dev',
  'https://zig.squirl.dev',
  'https://pkg.hexops.org/zig',
  'https://zig.mirror.mschae23.de/zig',
  'https://ziglang.freetls.fastly.net'
]

const dockerArchDetect = (dockerPrefix) => {
  const info = runCapture([
    ...dockerPrefix,
    'info',
    '--format',
    '{{.Architecture}}'
  ])
  if (info.code !== 0) {
    throw new Error(`docker info failed: ${info.stderr}`)
  }
  const arch = info.stdout.trim()
  if (arch === 'arm64' || arch === 'aarch64') return 'aarch64'
  if (arch === 'amd64' || arch === 'x86_64') return 'x86_64'
  throw new Error(`Unsupported Docker daemon architecture: ${arch}`)
}

const verifyArchive = (filePath) => {
  if (!existsSync(filePath)) return false
  const flag = filePath.endsWith('.tar.xz')
    ? '-tJf'
    : filePath.endsWith('.tar.gz')
      ? '-tzf'
      : ''
  if (!flag) return true
  const proc = Bun.spawnSync(['tar', flag, filePath], {
    stdout: 'ignore',
    stderr: 'ignore'
  })
  return proc.exitCode === 0
}

const probeMirror = async (url) => {
  try {
    const res = await fetch(url, {
      headers: { Range: 'bytes=0-0' },
      signal: AbortSignal.timeout(10000)
    })
    if (res.status !== 206) return null
    const range = res.headers.get('content-range') || ''
    const match = range.match(/\/(\d+)$/)
    await res.body?.cancel().catch(() => {})
    if (!match) return null
    return { url, size: Number(match[1]) }
  } catch {
    return null
  }
}

const fetchChunk = async (url, start, end) => {
  const res = await fetch(url, {
    headers: { Range: `bytes=${start}-${end}` },
    signal: AbortSignal.timeout(25000)
  })
  if (res.status !== 206) {
    throw new Error(`HTTP ${res.status} for range ${start}-${end} from ${url}`)
  }
  const buf = new Uint8Array(await res.arrayBuffer())
  const want = end - start + 1
  if (buf.length !== want) {
    throw new Error(
      `Short read (${buf.length}/${want}) for range ${start}-${end} from ${url}`
    )
  }
  return buf
}

// Downloads a file concurrently across multiple Range-capable mirrors.
const downloadRangeParallel = async (
  urls,
  destPath,
  label,
  { concurrency = 20, chunkSize = 256 * 1024 } = {}
) => {
  if (verifyArchive(destPath)) {
    console.log(`[cache hit] ${label}`)
    return
  }
  const uniqueUrls = [...new Set(urls.filter(Boolean))]
  console.log(
    `[prefetch] Probing ${uniqueUrls.length} mirror(s) for ${label}...`
  )
  const probes = (
    await Promise.all(uniqueUrls.map((u) => probeMirror(u)))
  ).filter(Boolean)
  if (probes.length === 0) {
    throw new Error(`No Range-capable mirror responded for ${label}`)
  }
  const size = probes[0].size
  const mirrors = probes.filter((p) => p.size === size).map((p) => p.url)
  console.log(
    `[prefetch] ${label}: ${(size / (1024 * 1024)).toFixed(2)} MiB via ${mirrors.length} mirror(s)`
  )

  const partPath = `${destPath}.part`
  await rm(partPath, { force: true })
  const fh = await open(partPath, 'w')
  try {
    await fh.truncate(size)
    const chunks = []
    for (let start = 0; start < size; start += chunkSize) {
      chunks.push([start, Math.min(start + chunkSize - 1, size - 1)])
    }
    let nextIdx = 0
    let doneCount = 0
    const worker = async (workerId) => {
      while (nextIdx < chunks.length) {
        const idx = nextIdx++
        const [start, end] = chunks[idx]
        let lastErr = null
        for (let attempt = 0; attempt < 12; attempt++) {
          const url = mirrors[(idx + workerId + attempt) % mirrors.length]
          try {
            const buf = await fetchChunk(url, start, end)
            await fh.write(buf, 0, buf.length, start)
            doneCount++
            if (doneCount % 20 === 0 || doneCount === chunks.length) {
              console.log(
                `[prefetch] ${label}: ${doneCount}/${chunks.length} chunks`
              )
            }
            lastErr = null
            break
          } catch (err) {
            lastErr = err
          }
        }
        if (lastErr) throw lastErr
      }
    }
    await Promise.all(
      Array.from({ length: Math.min(concurrency, chunks.length) }, (_, i) =>
        worker(i)
      )
    )
  } finally {
    await fh.close()
  }

  if (!verifyArchive(partPath)) {
    await rm(partPath, { force: true })
    throw new Error(`Archive integrity check failed for ${label}`)
  }
  await rename(partPath, destPath)
  console.log(`[prefetch] Ready: ${label}`)
}

const downloadSimple = async (url, destPath, label) => {
  if (verifyArchive(destPath)) {
    console.log(`[cache hit] ${label}`)
    return
  }
  const partPath = `${destPath}.part`
  console.log(`[prefetch] Downloading ${label}...`)
  const proc = Bun.spawn(
    [
      'curl',
      '--http1.1',
      '-fSL',
      '-C',
      '-',
      '--retry',
      '5',
      '--retry-all-errors',
      '--retry-delay',
      '2',
      '--connect-timeout',
      '20',
      '-o',
      partPath,
      url
    ],
    { stdout: 'inherit', stderr: 'inherit' }
  )
  const code = await proc.exited
  if (code !== 0) {
    throw new Error(`curl failed (${code}) for ${label}: ${url}`)
  }
  if (!verifyArchive(partPath)) {
    await rm(partPath, { force: true })
    throw new Error(`Archive integrity check failed for ${label}`)
  }
  await rename(partPath, destPath)
  console.log(`[prefetch] Ready: ${label}`)
}

const serveCacheDir = (fileMap) => {
  const server = Bun.serve({
    hostname: '0.0.0.0',
    port: 0,
    async fetch(req) {
      const url = new URL(req.url)
      const name = basename(decodeURIComponent(url.pathname))
      const filePath = fileMap.get(name)
      if (!filePath || !existsSync(filePath)) {
        return new Response('Not found', { status: 404 })
      }
      const file = Bun.file(filePath)
      const size = file.size
      const range = req.headers.get('range')
      if (range) {
        const match = range.match(/^bytes=(\d+)-(\d*)$/)
        if (match) {
          const start = Number(match[1])
          const end = match[2] ? Math.min(Number(match[2]), size - 1) : size - 1
          if (start <= end && start < size) {
            return new Response(
              req.method === 'HEAD' ? null : file.slice(start, end + 1),
              {
                status: 206,
                headers: {
                  'Content-Range': `bytes ${start}-${end}/${size}`,
                  'Content-Length': String(end - start + 1),
                  'Accept-Ranges': 'bytes'
                }
              }
            )
          }
        }
      }
      return new Response(req.method === 'HEAD' ? null : file, {
        status: 200,
        headers: {
          'Content-Length': String(size),
          'Accept-Ranges': 'bytes'
        }
      })
    }
  })
  return {
    url: `http://host.docker.internal:${server.port}`,
    close: () => server.stop(true)
  }
}

// Prefetches Layer 4 tarballs on the host and serves them to Docker BuildKit.
export const prefetchAndServe = async (envMap, dockerPrefix) => {
  await mkdir(CACHE_DIR, { recursive: true })
  const arch = dockerArchDetect(dockerPrefix)

  const zigFile = `zig-${arch}-linux-${envMap.ZIG_VERSION}.tar.xz`
  const zigbuildFile = `cargo-zigbuild-${arch}-unknown-linux-gnu.tar.xz`
  const xwinFile = `cargo-xwin-v${envMap.CARGO_XWIN_VERSION}.${arch}-unknown-linux-musl.tar.gz`
  const codesignFile = `apple-codesign-${envMap.APPLE_CODESIGN_VERSION}-${arch}-unknown-linux-musl.tar.gz`
  const sdkFile = `MacOSX${envMap.MACOS_SDK_VERSION}.sdk.tar.xz`

  const zigBaseList = [
    envMap.ZIG_MIRROR ? envMap.ZIG_MIRROR.replace(/\/+$/, '') : '',
    ...ZIG_MIRROR_FALLBACK
  ].filter(Boolean)

  const fileMap = new Map([
    [zigFile, join(CACHE_DIR, zigFile)],
    [zigbuildFile, join(CACHE_DIR, zigbuildFile)],
    [xwinFile, join(CACHE_DIR, xwinFile)],
    [codesignFile, join(CACHE_DIR, codesignFile)],
    [sdkFile, join(CACHE_DIR, sdkFile)]
  ])

  await Promise.all([
    downloadRangeParallel(
      zigBaseList.map((base) => `${base}/${zigFile}`),
      fileMap.get(zigFile),
      zigFile
    ),
    downloadSimple(
      `https://github.com/rust-cross/cargo-zigbuild/releases/download/v${envMap.CARGO_ZIGBUILD_VERSION}/${zigbuildFile}`,
      fileMap.get(zigbuildFile),
      zigbuildFile
    ),
    downloadSimple(
      `https://github.com/rust-cross/cargo-xwin/releases/download/v${envMap.CARGO_XWIN_VERSION}/${xwinFile}`,
      fileMap.get(xwinFile),
      xwinFile
    ),
    downloadSimple(
      `https://github.com/indygreg/apple-platform-rs/releases/download/apple-codesign%2F${envMap.APPLE_CODESIGN_VERSION}/${codesignFile}`,
      fileMap.get(codesignFile),
      codesignFile
    ),
    downloadSimple(
      `https://github.com/joseluisq/macosx-sdks/releases/download/${envMap.MACOS_SDK_VERSION}/${sdkFile}`,
      fileMap.get(sdkFile),
      sdkFile
    )
  ])

  const srv = serveCacheDir(fileMap)
  console.log(`[prefetch] Serving local cache at ${srv.url}`)
  return srv
}
