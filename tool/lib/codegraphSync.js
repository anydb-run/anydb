import {
  existsSync,
  lstatSync,
  mkdirSync,
  unlinkSync,
  writeFileSync
} from 'node:fs'
import { basename, join } from 'node:path'
import { LOG_DIR, ROOT, repoDir } from './repo.js'

const cmdRun = async (cmd_li, cwd) => {
  const proc = Bun.spawn(cmd_li, {
    cwd,
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe'
  })
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited
  ])
  return [exitCode ?? 1, stdout + stderr]
}

const LOCK_HINT = 'database is locked',
  SYNC_WAIT_MS = [0, 500, 1500],
  // A silent failure usually means the daemon was restarted by a concurrent
  // codegraph process, so retry it together with the index lock.
  transientFail = (out) => out.includes(LOCK_HINT) || out.trim() === '',
  brokenLinkClean = (cg_dir) => {
    const st = lstatSync(cg_dir, { throwIfNoEntry: false })
    if (st && st.isSymbolicLink() && !existsSync(cg_dir)) {
      try {
        unlinkSync(cg_dir)
        return true
      } catch (err) {
        if (err?.code === 'ENOENT') return false
        throw new Error(
          '清理失效 .codegraph 软链接失败 (' +
            cg_dir +
            '): ' +
            String(err?.message ?? err),
          { cause: err }
        )
      }
    }
    return false
  },
  logPath = (repo, log_dir = LOG_DIR) =>
    join(log_dir, 'codegraph-' + repo + '.log'),
  failLog = (repo, out, log_dir = LOG_DIR) => {
    const log_path = logPath(repo, log_dir)
    mkdirSync(join(log_path, '..'), { recursive: true })
    writeFileSync(log_path, out)
    console.error('codegraph warn (' + repo + ') log=' + log_path)
  },
  okLogClear = (repo, log_dir = LOG_DIR) => {
    const log_path = logPath(repo, log_dir)
    if (existsSync(log_path)) unlinkSync(log_path)
  },
  codegraphRun = async (cg_bin, cmd_li, dir) => {
    let code = 1,
      out = ''
    // Retry transient failures so a concurrent codegraph process cannot abort
    // the whole git sync.
    for (const wait_ms of SYNC_WAIT_MS) {
      if (wait_ms > 0) await Bun.sleep(wait_ms)
      ;[code, out] = await cmdRun([cg_bin, ...cmd_li], dir)
      if (code === 0 || !transientFail(out)) break
    }
    return code === 0 ? [true, ''] : [false, 'exit=' + code + '\n' + out]
  },
  codegraphSyncRepo = async (dir, init_if_missing = false) => {
    const cg_bin = Bun.which('codegraph')
    if (!cg_bin) return false
    const cg_dir = join(dir, '.codegraph')
    brokenLinkClean(cg_dir)
    const indexed = existsSync(cg_dir)
    if (!indexed && !init_if_missing) return false
    const [ok, out] = await codegraphRun(
      cg_bin,
      indexed ? ['sync', '-q', dir] : ['init', '-y', dir],
      dir
    )
    if (ok) {
      okLogClear(basename(dir))
    } else {
      failLog(basename(dir), out)
    }
    return ok
  },
  codegraphSyncList = async (repo_li, root_dir = ROOT, log_dir = LOG_DIR) => {
    const cg_bin = Bun.which('codegraph')
    if (!cg_bin) return []
    const synced_li = []
    for (const repo of new Set(repo_li)) {
      const dir = repoDir(root_dir, repo)
      if (!existsSync(join(dir, '.codegraph'))) continue
      const [ok, out] = await codegraphRun(cg_bin, ['sync', '-q', dir], dir)
      if (ok) {
        okLogClear(repo === '.' ? 'root' : repo, log_dir)
        synced_li.push(repo)
      } else {
        failLog(repo === '.' ? 'root' : repo, out, log_dir)
      }
    }
    return synced_li
  }

export { brokenLinkClean, codegraphSyncList, codegraphSyncRepo }
