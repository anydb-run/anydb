import cmdRun from './cmdRun.js'
import { ROOT } from './repo.js'

const gitSshLoad = async (root_dir = ROOT) => {
  const [code, out] = await cmdRun(
      ['git', 'config', 'core.sshCommand'],
      root_dir
    ),
    ssh_cmd = code === 0 ? out.trim() : ''
  if (ssh_cmd) process.env.GIT_SSH_COMMAND = ssh_cmd
  return ssh_cmd
}

export default gitSshLoad
