import $ from './zx.js'

const cmdRun = async (cmd_li, cwd, env_extra = null) => {
  const opt = { cwd, nothrow: true, quiet: true, verbose: false }
  if (env_extra) opt.env = { ...process.env, ...env_extra }
  const out = await $(opt)`${cmd_li}`
  return [out.exitCode ?? 1, out.stdout + out.stderr]
}

export default cmdRun
