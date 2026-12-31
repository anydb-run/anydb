import { mkdir, rename } from 'node:fs/promises'
import { join } from 'node:path'
import { HOST_ID, HOST_TITLE } from './hostConf.js'

const EXIT_COLLECT = 3,
  localRun = async (repo_dir, out_path) => {
    const tmp_path = out_path + '.tmp',
      proc = Bun.spawn(
        [
          'cargo',
          '+nightly',
          'run',
          '--profile',
          'bench',
          '-p',
          'mcut_bench',
          '--',
          '--json',
          tmp_path
        ],
        {
          cwd: repo_dir,
          stdout: 'inherit',
          stderr: 'inherit'
        }
      ),
      code = await proc.exited
    if (code !== 0) {
      throw [EXIT_COLLECT, 'mcut_bench failed with exit code ' + String(code)]
    }
    await rename(tmp_path, out_path)
  }

export default async (repo_dir, crate_dir, data_dir, target_li) => {
  await mkdir(data_dir, { recursive: true })
  const remote_li = target_li.filter((host) => host[HOST_ID] !== 'local'),
    has_local = target_li.some((host) => host[HOST_ID] === 'local')

  if (has_local) {
    const local_host = target_li.find((host) => host[HOST_ID] === 'local'),
      out_path = join(data_dir, local_host[HOST_ID] + '.json')
    console.log('collecting local benchmark on ' + local_host[HOST_TITLE])
    await localRun(repo_dir, out_path)
  }

  if (remote_li.length > 0) {
    const { benchRun } = await import('@i18n.site/rs.action/run/bench.js')
    await benchRun({
      cwd: crate_dir,
      host_li: remote_li.map((host) => host[HOST_ID]),
      out_dir: data_dir
    })
  }
}
