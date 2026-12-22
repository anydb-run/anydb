import { existsSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'

const entryAppend = (seen_set, target_li, pair) => {
  const local_path = pair[REPO_LOCAL]
  if (!local_path || seen_set.has(local_path)) return
  seen_set.add(local_path)
  target_li.push(pair)
}

export const ROOT = resolve(import.meta.dirname, '../..'),
  LOG_DIR = '/tmp/anydb/log',
  REPO_LOCAL = 0,
  REPO_REMOTE = 1,
  REPO_UPSTREAM = 2,
  REPO_UPSTREAM_BRANCH = 3,
  WS_TOP_LI = 0,
  WS_NESTED_LI = 1,
  repoEntryParse = (item) =>
    Array.isArray(item)
      ? [item[0], item[1] ?? item[0], item[2] ?? '', item[3] ?? 'main']
      : [item, item, '', 'main'],
  repoEntryListNormalize = (raw_li) => raw_li.map(repoEntryParse),
  // The registry is read at run time from <root>/conf/repo.js, so this
  // module carries no repository list of its own.
  REPO_ENTRY_LI = [],
  SUBREPO_LI = REPO_ENTRY_LI.map((pair) => pair[REPO_LOCAL]),
  REMOTE_REPO_LI = REPO_ENTRY_LI.map((pair) => pair[REPO_REMOTE]),
  ALL_REPO_LI = ['.', ...SUBREPO_LI],
  repoDir = (base, repo) => (repo === '.' ? base : join(base, repo)),
  repoGitExists = (dir) => existsSync(join(dir, '.git')),
  jsConfLoad = async (conf_path, fallback) => {
    if (!existsSync(conf_path)) return fallback
    const mod = await import(
      pathToFileURL(conf_path).href + '?t=' + String(Date.now())
    )
    return mod.default ?? fallback
  },
  workspaceEntryListLoad = async (root_dir = ROOT) => {
    const [raw_repo, raw_db] = await Promise.all([
        jsConfLoad(join(root_dir, 'conf/repo.js'), null),
        jsConfLoad(join(root_dir, 'conf/db.js'), null)
      ]),
      repo_pair_li = Array.isArray(raw_repo)
        ? repoEntryListNormalize(raw_repo)
        : [],
      db_pair_li = Array.isArray(raw_db)
        ? repoEntryListNormalize(raw_db)
        : raw_db && typeof raw_db === 'object'
          ? Object.entries(raw_db)
          : [],
      seen_set = new Set(),
      merged_li = []
    for (const pair of repo_pair_li) entryAppend(seen_set, merged_li, pair)
    for (const pair of db_pair_li) entryAppend(seen_set, merged_li, pair)
    return [
      merged_li.filter((pair) => !pair[REPO_LOCAL].includes('/')),
      merged_li.filter((pair) => pair[REPO_LOCAL].includes('/'))
    ]
  }
