import { existsSync, mkdirSync, writeFileSync } from 'node:fs'
import { dirname, isAbsolute, join } from 'node:path'
import cmdRun from './cmdRun.js'
import { codegraphSyncRepo } from './codegraphSync.js'
import gitSshLoad from './gitSsh.js'
import {
  ALL_REPO_LI,
  REPO_LOCAL,
  REPO_REMOTE,
  REPO_UPSTREAM,
  REPO_UPSTREAM_BRANCH,
  ROOT,
  WS_NESTED_LI,
  WS_TOP_LI,
  repoDir,
  repoGitExists,
  workspaceEntryListLoad
} from './repo.js'
import $ from './zx.js'

const REMOTE_BASE = 'https://atomgit.com/anydb/',
  LOCK_POLL_MS = 200,
  LOCK_TIMEOUT_MS = 15_000,
  DEFAULT_MODE = {
    push: false,
    autoCommit: false,
    concurrency: 4,
    installDeps: true
  },
  COMMIT_PROMPT =
    "查看当前 git status 与 git diff，如有改动执行 git add -A 并用英中双语两行标准格式执行 git commit -m '<英文行>' -m '<中文行>'（第1行英文 Conventional Commits：'<type>(<scope>): <英文摘要>' 或 '<type>: <英文摘要>'；第2行对应中文：'<中文类型>(<scope>): <中文摘要>' 或 '<中文类型>: <中文摘要>'；类型映射严格使用 feat/新增、fix/修复、docs/文档、refactor/重构、perf/性能、test/测试、chore/维护，不附加多余正文），不要修改代码也不要 git push",
  gitPathResolve = async (dir, name) => {
    const [code, out] = await cmdRun(
      ['git', 'rev-parse', '--git-path', name],
      dir
    )
    if (code !== 0) return ''
    const rel = out.trim()
    if (!rel) return ''
    return isAbsolute(rel) ? rel : join(dir, rel)
  },
  gitLockWait = async (dir) => {
    const lock_path = await gitPathResolve(dir, 'index.lock')
    if (!lock_path) return
    const deadline = Date.now() + LOCK_TIMEOUT_MS
    // Wait out a transient lock held by another git process before failing.
    while (existsSync(lock_path)) {
      if (Date.now() >= deadline) {
        throw new Error(
          'git index is locked: ' +
            lock_path +
            ' (remove it if no git process is running)'
        )
      }
      await Bun.sleep(LOCK_POLL_MS)
    }
  },
  gitStateCheck = async (dir) => {
    await gitLockWait(dir)
    for (const marker of GIT_BUSY_LI) {
      const full_path = await gitPathResolve(dir, marker)
      if (full_path && existsSync(full_path)) {
        throw new Error(
          'git repository has unfinished ' + marker + ' in ' + dir
        )
      }
    }
  },
  syncCommit = async (dir, mode) => {
    if (!mode.autoCommit) return
    const [code, out] = await cmdRun(['git', 'status', '--porcelain'], dir)
    if (code !== 0) {
      throw new Error('git status failed in ' + dir + ': ' + out.trim())
    }
    if (out.trim()) {
      await $`jcode run -C ${dir} ${COMMIT_PROMPT}`
    }
  },
  verSplit = (ver) => {
    const plus_idx = ver.indexOf('+'),
      clean = plus_idx >= 0 ? ver.slice(0, plus_idx) : ver,
      dash_idx = clean.indexOf('-')
    return dash_idx >= 0
      ? [clean.slice(0, dash_idx).split('.'), clean.slice(dash_idx + 1)]
      : [clean.split('.'), '']
  },
  verCmp = (a, b) => {
    const [a_num, a_pre] = verSplit(a),
      [b_num, b_pre] = verSplit(b),
      len = Math.max(a_num.length, b_num.length)
    for (let i = 0; i < len; i++) {
      const diff = (Number(a_num[i]) || 0) - (Number(b_num[i]) || 0)
      if (diff !== 0) return diff
    }
    if (a_pre === b_pre) return 0
    if (!a_pre) return 1
    if (!b_pre) return -1
    return a_pre < b_pre ? -1 : 1
  },
  lockParse = (text) => {
    const line_li = text.replace(/\r\n/g, '\n').split('\n')
    let i = 0
    while (i < line_li.length && !line_li[i].startsWith('[[')) i++
    const header = line_li.slice(0, i).join('\n').trim()
    if (header && !header.includes('version =')) return null
    const pkg_li = []
    while (i < line_li.length) {
      if (line_li[i].trim() === '') {
        i++
        continue
      }
      if (line_li[i] !== '[[package]]') return null
      i++
      const field = {},
        dep_li = []
      while (i < line_li.length && !line_li[i].startsWith('[[')) {
        const line = line_li[i]
        if (line.trim() === '') {
          i++
          continue
        }
        if (line.startsWith('dependencies = [')) {
          let part = line.slice('dependencies = ['.length)
          while (true) {
            const end = part.indexOf(']'),
              seg = end >= 0 ? part.slice(0, end) : part
            for (const match of seg.matchAll(/"((?:[^"\\]|\\.)*)"/g)) {
              dep_li.push(JSON.parse('"' + match[1] + '"'))
            }
            if (end >= 0) break
            i++
            if (i >= line_li.length) return null
            part = line_li[i]
          }
        } else {
          const match = line.match(/^([A-Za-z0-9_-]+)\s*=\s*(.+)$/)
          if (!match) return null
          const raw = match[2].trim()
          if (raw.startsWith('"')) field[match[1]] = JSON.parse(raw)
          else field[match[1]] = raw
        }
        i++
      }
      if (!field.name || !field.version) return null
      pkg_li.push({ field, dep_li: dep_li.sort() })
    }
    return { header, pkg_li }
  },
  lockEntryEq = (a, b) => {
    if (a === b) return true
    if (!a || !b) return false
    if (a.dep_li.join('\0') !== b.dep_li.join('\0')) return false
    const a_key = Object.keys(a.field).sort(),
      b_key = Object.keys(b.field).sort()
    if (a_key.length !== b_key.length) return false
    return a_key.every(
      (key, idx) => key === b_key[idx] && a.field[key] === b.field[key]
    )
  },
  lockGroupEq = (a, b) => {
    if (a.size !== b.size) return false
    for (const [ver, pkg] of a) {
      const other = b.get(ver)
      if (!other || !lockEntryEq(pkg, other)) return false
    }
    return true
  },
  lockDepMerge = (base, ours, theirs) => {
    if (!base) return [...new Set([...ours.dep_li, ...theirs.dep_li])].sort()
    const base_set = new Set(base.dep_li),
      ours_set = new Set(ours.dep_li),
      theirs_set = new Set(theirs.dep_li),
      res_set = new Set()
    for (const dep of ours_set) {
      if (theirs_set.has(dep)) res_set.add(dep)
    }
    for (const dep of ours_set) {
      if (!base_set.has(dep)) res_set.add(dep)
    }
    for (const dep of theirs_set) {
      if (!base_set.has(dep)) res_set.add(dep)
    }
    return [...res_set].sort()
  },
  lockEntryMerge = (base, ours, theirs) => {
    if (lockEntryEq(ours, theirs)) return ours
    if (base && lockEntryEq(ours, base)) return theirs
    if (base && lockEntryEq(theirs, base)) return ours
    return {
      field: { ...ours.field },
      dep_li: lockDepMerge(base, ours, theirs)
    }
  },
  lockGroupMaxVer = (group) => {
    let max = ''
    for (const ver of group.keys()) {
      if (!max || verCmp(ver, max) > 0) max = ver
    }
    return max
  },
  lockGroupMerge = (base, ours, theirs) => {
    const ours_ver = lockGroupMaxVer(ours),
      theirs_ver = lockGroupMaxVer(theirs)
    if (ours_ver !== theirs_ver) {
      // Prefer the higher compatible version so a lockfile downgrade on one
      // side does not overwrite a manifest version bump replayed meanwhile.
      return verCmp(ours_ver, theirs_ver) >= 0 ? ours : theirs
    }
    if (lockGroupEq(ours, base)) return theirs
    if (lockGroupEq(theirs, base)) return ours
    if (lockGroupEq(ours, theirs)) return ours
    const res = new Map(),
      ver_set = new Set([...ours.keys(), ...theirs.keys()])
    for (const ver of ver_set) {
      const base_pkg = base.get(ver),
        ours_pkg = ours.get(ver),
        theirs_pkg = theirs.get(ver)
      if (ours_pkg && theirs_pkg) {
        res.set(ver, lockEntryMerge(base_pkg, ours_pkg, theirs_pkg))
      } else {
        res.set(ver, ours_pkg || theirs_pkg)
      }
    }
    return res
  },
  lockPkgFormat = (pkg) => {
    const { field, dep_li } = pkg,
      line_li = ['[[package]]'],
      field_order = ['name', 'version', 'source', 'checksum']
    for (const key of field_order) {
      if (field[key] !== undefined) {
        line_li.push(key + ' = ' + JSON.stringify(String(field[key])))
      }
    }
    for (const key of Object.keys(field).sort()) {
      if (field_order.includes(key)) continue
      const val = field[key]
      line_li.push(
        key +
          ' = ' +
          (typeof val === 'string' ? JSON.stringify(val) : String(val))
      )
    }
    if (dep_li.length > 0) {
      line_li.push('dependencies = [')
      for (const dep of dep_li) {
        line_li.push(' ' + JSON.stringify(dep) + ',')
      }
      line_li.push(']')
    }
    return line_li.join('\n')
  },
  lockMerge = (base_text, ours_text, theirs_text) => {
    const empty_parsed = { header: '', pkg_li: [] },
      base_parsed = base_text.trim() ? lockParse(base_text) : empty_parsed,
      ours_parsed = lockParse(ours_text),
      theirs_parsed = lockParse(theirs_text)
    if (!base_parsed || !ours_parsed || !theirs_parsed) return null
    const toGroup = (parsed) => {
        const map = new Map()
        for (const pkg of parsed.pkg_li) {
          const key = pkg.field.name + '\0' + (pkg.field.source ?? '')
          let group = map.get(key)
          if (!group) {
            group = new Map()
            map.set(key, group)
          }
          group.set(pkg.field.version, pkg)
        }
        return map
      },
      base_map = toGroup(base_parsed),
      ours_map = toGroup(ours_parsed),
      theirs_map = toGroup(theirs_parsed),
      empty_group = new Map(),
      key_set = new Set([
        ...base_map.keys(),
        ...ours_map.keys(),
        ...theirs_map.keys()
      ]),
      pkg_li = []
    for (const key of key_set) {
      const group = lockGroupMerge(
        base_map.get(key) ?? empty_group,
        ours_map.get(key) ?? empty_group,
        theirs_map.get(key) ?? empty_group
      )
      for (const pkg of group.values()) pkg_li.push(pkg)
    }
    pkg_li.sort((a, b) => {
      if (a.field.name !== b.field.name) {
        return a.field.name < b.field.name ? -1 : 1
      }
      const vc = verCmp(a.field.version, b.field.version)
      if (vc !== 0) return vc
      const a_src = a.field.source ?? '',
        b_src = b.field.source ?? ''
      return a_src < b_src ? -1 : a_src > b_src ? 1 : 0
    })
    const header =
      ours_parsed.header || theirs_parsed.header || base_parsed.header
    if (!header) return null
    const blocks = pkg_li.map(lockPkgFormat)
    return header + '\n\n' + blocks.join('\n\n') + (blocks.length ? '\n' : '')
  },
  conflictListGet = async (dir) => {
    const [code, out] = await cmdRun(
      ['git', 'diff', '--name-only', '--diff-filter=U'],
      dir
    )
    if (code !== 0) return []
    return out
      .split('\n')
      .map((line) => line.trim())
      .filter(Boolean)
  },
  lockConflictResolve = async (dir) => {
    const file_li = await conflictListGet(dir)
    if (file_li.length === 0) return false
    if (!file_li.every((file) => file === 'Cargo.lock')) return false
    for (const file of file_li) {
      const [base_code, base_out] = await cmdRun(
          ['git', 'show', ':1:' + file],
          dir
        ),
        [ours_code, ours_out] = await cmdRun(
          ['git', 'show', ':2:' + file],
          dir
        ),
        [theirs_code, theirs_out] = await cmdRun(
          ['git', 'show', ':3:' + file],
          dir
        )
      if (ours_code !== 0 || theirs_code !== 0) return false
      // Cargo.lock is generated; merge its package blocks three-way instead of
      // hand-resolving conflict markers, without requiring cargo resolution.
      const merged = lockMerge(
        base_code === 0 ? base_out : '',
        ours_out,
        theirs_out
      )
      if (merged === null) return false
      writeFileSync(join(dir, file), merged)
      const [add_code, add_out] = await cmdRun(['git', 'add', '--', file], dir)
      if (add_code !== 0) {
        throw new Error(
          'git add failed (' + file + ') in ' + dir + ': ' + add_out.trim()
        )
      }
    }
    return true
  },
  rebaseRun = async (dir, arg_li) => {
    const env_extra = { GIT_EDITOR: 'true' }
    let [code, out] = await cmdRun(['git', 'rebase', ...arg_li], dir, env_extra)
    while (code !== 0) {
      let resolved = false
      try {
        resolved = await lockConflictResolve(dir)
      } catch (err) {
        await cmdRun(['git', 'rebase', '--abort'], dir)
        throw err
      }
      if (!resolved) {
        await cmdRun(['git', 'rebase', '--abort'], dir)
        throw new Error('git rebase failed in ' + dir + ':\n' + out.trim())
      }
      ;[code, out] = await cmdRun(
        ['git', 'rebase', '--continue'],
        dir,
        env_extra
      )
    }
  },
  upstreamDivergence = async (dir) => {
    const [up_code] = await cmdRun(
      ['git', 'rev-parse', '--abbrev-ref', '--symbolic-full-name', '@{u}'],
      dir
    )
    if (up_code !== 0) return [false, 0, 0]
    const [cnt_code, cnt_out] = await cmdRun(
      ['git', 'rev-list', '--left-right', '--count', '@{u}...HEAD'],
      dir
    )
    if (cnt_code !== 0) return [false, 0, 0]
    const part_li = cnt_out.trim().split(/\s+/)
    return [
      true,
      Number.parseInt(part_li[0] ?? '0', 10) || 0,
      Number.parseInt(part_li[1] ?? '0', 10) || 0
    ]
  },
  forkPointGet = async (dir) => {
    const [fp_code, fp_out] = await cmdRun(
        ['git', 'merge-base', '--fork-point', '@{u}', 'HEAD'],
        dir
      ),
      [hd_code, hd_out] = await cmdRun(['git', 'rev-parse', 'HEAD'], dir)
    if (fp_code !== 0 || hd_code !== 0) return ['', '']
    return [fp_out.trim(), hd_out.trim()]
  },
  upstreamRemoteEnsure = async (dir, upstream_url) => {
    const [code, out] = await cmdRun(
      ['git', 'remote', 'get-url', 'upstream'],
      dir
    )
    if (code !== 0) {
      await $`git -C ${dir} remote add upstream ${upstream_url}`
      return
    }
    if (out.trim() !== upstream_url) {
      await $`git -C ${dir} remote set-url upstream ${upstream_url}`
    }
  },
  syncUpstream = async (
    dir,
    upstream_url,
    upstream_branch = 'main',
    mode = DEFAULT_MODE
  ) => {
    if (!upstream_url) return false
    await upstreamRemoteEnsure(dir, upstream_url)
    await $`git -C ${dir} fetch upstream ${upstream_branch} --prune`
    const upstream_ref = 'refs/remotes/upstream/' + upstream_branch
    if (mode.push)
      await $`git -C ${dir} push origin ${upstream_ref + ':refs/heads/upstream'}`
    const [anc_code] = await cmdRun(
      ['git', 'merge-base', '--is-ancestor', upstream_ref, 'HEAD'],
      dir
    )
    if (anc_code === 0) return false
    const [merge_code, merge_out] = await cmdRun(
      ['git', 'merge', '--no-edit', upstream_ref],
      dir
    )
    if (merge_code === 0) return true
    await cmdRun(['git', 'merge', '--abort'], dir)
    console.warn(
      'upstream merge conflict (' +
        dir +
        '), aborted; origin/upstream updated:\n' +
        merge_out.trim()
    )
    return false
  },
  syncGit = async (
    dir,
    upstream_url = '',
    upstream_branch = 'main',
    mode = DEFAULT_MODE
  ) => {
    await gitStateCheck(dir)
    await syncCommit(dir, mode)
    await $`git -C ${dir} fetch --prune`
    const [has_upstream, behind, ahead] = await upstreamDivergence(dir)
    if (!has_upstream) {
      if (upstream_url)
        await syncUpstream(dir, upstream_url, upstream_branch, mode)
      if (mode.push) await $`git -C ${dir} push --set-upstream origin HEAD`
      return
    }
    if (behind > 0 && ahead === 0) {
      await $`git -C ${dir} merge --ff-only @{u}`
    } else if (behind > 0 && ahead > 0) {
      const [fork_point, head_sha] = await forkPointGet(dir)
      if (fork_point && fork_point === head_sha) {
        await $`git -C ${dir} reset --hard @{u}`
      } else if (fork_point) {
        await rebaseRun(dir, ['--rebase-merges', '--onto', '@{u}', fork_point])
      } else {
        await rebaseRun(dir, ['--rebase-merges', '@{u}'])
      }
    }
    if (upstream_url)
      await syncUpstream(dir, upstream_url, upstream_branch, mode)
    const [, , ahead_after] = await upstreamDivergence(dir)
    if (ahead_after > 0 && mode.push) {
      await $`git -C ${dir} push`
    }
  },
  syncRepo = async (
    repo,
    root_dir = ROOT,
    remote_base = REMOTE_BASE,
    remote_name = repo,
    upstream_url = '',
    upstream_branch = 'main',
    mode = DEFAULT_MODE
  ) => {
    const dir = repoDir(root_dir, repo)
    if (repoGitExists(dir)) {
      await syncGit(dir, upstream_url, upstream_branch, mode)
    } else {
      // Checkout in place: the directory may already hold nested repositories,
      // which `git clone` refuses to write into. A repository with no commits
      // yet is created empty instead of failing.
      mkdirSync(dir, { recursive: true })
      await $`git -C ${dir} init -b main`
      await $`git -C ${dir} remote add origin ${remote_base + remote_name + '.git'}`
      await $`git -C ${dir} fetch --prune origin`
      await cmdRun(
        ['git', '-C', dir, 'checkout', '-B', 'main', 'origin/main'],
        dir
      )
      if (upstream_url) {
        const merged = await syncUpstream(
          dir,
          upstream_url,
          upstream_branch,
          mode
        )
        if (merged && mode.push) await $`git -C ${dir} push`
      }
    }
    // Install the dependencies a fresh checkout needs: codegraph and the
    // commit tooling read package.json, and a missing node_modules makes the
    // repository look unfinished on a new machine.
    if (
      mode.installDeps !== false &&
      existsSync(join(dir, 'package.json')) &&
      !existsSync(join(dir, 'node_modules'))
    ) {
      const [code, out] = await cmdRun(['bun', 'i'], dir)
      if (code !== 0)
        console.warn('bun i 失败（' + repo + '）：' + out.trim().slice(0, 200))
    }
    // Run the version just synced, including on a fresh clone without node_modules.
    if (repo === 'ref') await $`bun ${join(dir, 'script/sync.js')}`
    if (!upstream_url) await codegraphSyncRepo(dir, true)
    return repo
  },
  // Bounded concurrency: a wave of sixty repositories must not open sixty
  // git fetches and bun installs at once.
  poolRun = async (item_li, worker, limit) => {
    const fail_li = []
    let next = 0
    const run = async () => {
      while (next < item_li.length) {
        const item = item_li[next++]
        try {
          await worker(item)
        } catch (err) {
          fail_li.push([item[REPO_LOCAL], err])
        }
      }
    }
    await Promise.all(
      Array.from({ length: Math.max(1, Math.min(limit, item_li.length)) }, run)
    )
    return fail_li
  },
  batchSync = async (entry_li, root_dir, remote_base, mode = DEFAULT_MODE) => {
    const limit =
      Number(mode.concurrency ?? DEFAULT_MODE.concurrency) ||
      DEFAULT_MODE.concurrency
    return poolRun(
      entry_li,
      (pair) =>
        syncRepo(
          pair[REPO_LOCAL],
          root_dir,
          remote_base,
          pair[REPO_REMOTE],
          pair[REPO_UPSTREAM],
          pair[REPO_UPSTREAM_BRANCH],
          mode
        ),
      limit
    )
  },
  // One wave per directory depth: a repository is checked out only after every
  // repository that owns one of its parent directories, so an embedded
  // repository never appears before the repository around it.
  entriesWaveSync = async (
    entry_li,
    root_dir,
    remote_base,
    mode = DEFAULT_MODE
  ) => {
    const by_depth = new Map()
    for (const pair of entry_li) {
      const depth = pair[REPO_LOCAL].split('/').length - 1
      if (!by_depth.has(depth)) by_depth.set(depth, [])
      by_depth.get(depth).push(pair)
    }
    const fail_li = []
    for (const depth of [...by_depth.keys()].sort((a, b) => a - b)) {
      fail_li.push(
        ...(await batchSync(by_depth.get(depth), root_dir, remote_base, mode))
      )
    }
    return fail_li
  },
  // Sync an explicit entry list: the public entry passes the registry read
  // from its own root, the private outer entry composes public, issue and
  // other repositories before calling this.
  syncEntries = async (
    entry_li,
    root_dir = ROOT,
    remote_base = REMOTE_BASE,
    mode = DEFAULT_MODE
  ) => {
    await gitSshLoad(root_dir)
    const fail_li = await entriesWaveSync(entry_li, root_dir, remote_base, mode)
    if (fail_li.length > 0) throw [ERR_SYNC_FAIL, fail_li]
    return entry_li.map((pair) => pair[REPO_LOCAL])
  },
  // Resolve a command line name against the registry. Exact local path wins,
  // then exact remote name, then a local directory prefix, then an unambiguous
  // short name with its prefix stripped.
  repoFilterResolve = (repo, entry_li) => {
    const exact_local_li = entry_li.filter((pair) => pair[REPO_LOCAL] === repo)
    if (exact_local_li.length > 0) return exact_local_li
    const exact_remote_li = entry_li.filter(
      (pair) => pair[REPO_REMOTE] === repo
    )
    if (exact_remote_li.length > 0) return exact_remote_li
    const prefix_li = entry_li.filter((pair) =>
      pair[REPO_LOCAL].startsWith(repo + '/')
    )
    if (prefix_li.length > 0) return prefix_li
    const short_li = entry_li.filter(
      (pair) => pair[REPO_REMOTE].replace(/^(alg|hio|anydb)-/, '') === repo
    )
    if (short_li.length === 1) return short_li
    if (short_li.length > 1) {
      throw new Error(
        'ambiguous repository "' +
          repo +
          '": ' +
          short_li.map((pair) => pair[REPO_LOCAL]).join(', ')
      )
    }
    throw new Error(
      'unknown repository "' +
        repo +
        '"; known names: ' +
        entry_li.map((pair) => pair[REPO_LOCAL]).join(', ')
    )
  }

export const ERR_SYNC_FAIL = 1,
  repoFilter = repoFilterResolve,
  syncEntryAll = syncEntries,
  GIT_BUSY_LI = [
    'rebase-merge',
    'rebase-apply',
    'MERGE_HEAD',
    'CHERRY_PICK_HEAD',
    'REVERT_HEAD',
    'BISECT_LOG'
  ],
  syncAll = async (
    repo_li = null,
    root_dir = ROOT,
    remote_base = REMOTE_BASE,
    mode = DEFAULT_MODE
  ) => {
    await gitSshLoad(root_dir)
    if (repo_li === null) {
      try {
        await syncRepo('.', root_dir, remote_base, '.', '', 'main', mode)
      } catch (err) {
        throw [ERR_SYNC_FAIL, [['.', err]]]
      }
      const ws = await workspaceEntryListLoad(root_dir),
        top_li = ws[WS_TOP_LI],
        nested_li = ws[WS_NESTED_LI],
        fail_li = await entriesWaveSync(
          [...top_li, ...nested_li],
          root_dir,
          remote_base,
          mode
        )
      if (fail_li.length > 0) throw [ERR_SYNC_FAIL, fail_li]
      return [
        '.',
        ...top_li.map((pair) => pair[REPO_LOCAL]),
        ...nested_li.map((pair) => pair[REPO_LOCAL])
      ]
    }
    const fail_li = []
    if (repo_li.includes('.')) {
      try {
        await syncRepo('.', root_dir, remote_base, '.', '', 'main', mode)
      } catch (err) {
        fail_li.push(['.', err])
      }
    }
    const ws = await workspaceEntryListLoad(root_dir),
      all_pair_li = [...ws[WS_TOP_LI], ...ws[WS_NESTED_LI]],
      target_li = repo_li
        .filter((repo) => repo !== '.')
        .flatMap((repo) => repoFilterResolve(repo, all_pair_li))
    if (target_li.length > 0) {
      fail_li.push(
        ...(await entriesWaveSync(target_li, root_dir, remote_base, mode))
      )
    }
    if (fail_li.length > 0) throw [ERR_SYNC_FAIL, fail_li]
    return repo_li
  }

export { ALL_REPO_LI }
