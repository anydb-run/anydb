import cmdRun from './cmdRun.js'
import { ROOT } from './repo.js'

export const CAP_CODE = 0,
  CAP_OUT = 1,
  CAP_ERR = 2,
  cmdChecked = async (cmd_li, cwd = ROOT, label = '') => {
    const [code, out] = await cmdRun(cmd_li, cwd)
    if (code !== 0) {
      throw new Error((label || cmd_li[0]) + ' failed: ' + out.trim())
    }
    return out.trim()
  },
  cmdInherit = async (cmd_li, cwd = ROOT) => {
    const proc = Bun.spawn(cmd_li, {
        cwd,
        stdout: 'inherit',
        stderr: 'inherit'
      }),
      code = await proc.exited
    if (code !== 0) {
      throw new Error('Command failed (' + code + '): ' + cmd_li.join(' '))
    }
  },
  cmdCapture = async (cmd_li, cwd = ROOT) => {
    const proc = Bun.spawn(cmd_li, {
        cwd,
        stdout: 'pipe',
        stderr: 'pipe'
      }),
      [stdout, stderr, code] = await Promise.all([
        new Response(proc.stdout).text(),
        new Response(proc.stderr).text(),
        proc.exited
      ])
    return [code, stdout.trim(), stderr.trim()]
  }
