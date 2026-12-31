// Release artifact builds and the Cargo JSON message stream parser shared by
// the memory and atomic audits.

import { stderr } from 'node:process'
import { $ } from 'zx'
import { ERR_EXEC, ROOT, ST_OK, TRIPLE_LOCAL } from '../base/const.js'
import { jsonLog } from '../proc/log.js'

const MSVC_SUFFIX = '-msvc'

// Cargo discovers the cross tool from the target, not from the caller: an MSVC
// triple uses cargo-xwin, a non-host triple uses cargo-zigbuild, and the host
// triple needs neither. cargo-xwin forwards a `build` subcommand to cargo,
// while cargo-zigbuild is itself the build command and takes the flags
// directly, so only the first two spell `build`.
export const cargoBuild = (target, arg_li, profile = 'release') => {
  let cmd_li
  if (target === TRIPLE_LOCAL) {
    cmd_li = ['cargo', 'build']
  } else if (target.endsWith(MSVC_SUFFIX)) {
    cmd_li = ['cargo', 'xwin', 'build']
  } else {
    cmd_li = ['cargo', 'zigbuild']
  }
  cmd_li.push(
    '--profile',
    profile,
    '--target',
    target,
    '--message-format=json',
    ...arg_li
  )
  return $({ cwd: ROOT, log: jsonLog })`${cmd_li}`.nothrow()
}

// A test target keeps its library kind while `profile.test` marks the test
// build; a bench or example target carries its own kind.
export const artifactParse = (stdout, kind, target = '', name = '') => {
  const exe_set = new Set(),
    diag_li = [],
    host_set = new Set()
  for (const line of stdout.split('\n')) {
    const text = line.trim()
    if (!text.startsWith('{')) continue
    let msg
    try {
      msg = JSON.parse(text)
    } catch {
      continue
    }
    if (msg.reason === 'compiler-artifact' && msg.executable) {
      const kind_li = msg.target?.kind ?? [],
        kind_match =
          kind === 'test' ? msg.profile?.test === true : kind_li.includes(kind),
        name_match = name === '' || msg.target?.name === name
      if (kind_match && name_match) {
        const is_host =
          kind_li.includes('proc-macro') === true ||
          (target !== '' && !msg.executable.split(/[\\/]/).includes(target))
        if (is_host) {
          host_set.add(msg.executable)
        } else {
          exe_set.add(msg.executable)
        }
      }
    } else if (msg.reason === 'compiler-message' && msg.message?.rendered) {
      diag_li.push(msg.message.rendered)
    }
  }
  return {
    exe_li: [...exe_set].sort(),
    diag_li,
    host_exe_li: [...host_set].sort()
  }
}

// Replay the rendered diagnostics once in plain text: the JSON stream is
// silenced, so the failure would otherwise be invisible.
export const diagPrint = (diag_li) => {
  for (const text of diag_li) {
    stderr.write(text.endsWith('\n') ? text : text + '\n')
  }
}

// Build one artifact and return its executable path. A missing executable or a
// non-zero status is reported once here, so every caller fails the same way.
export const artifactBuild = async (
  target,
  arg_li,
  kind,
  name,
  profile = 'release'
) => {
  const out = await cargoBuild(target, arg_li, profile),
    code = out.exitCode ?? ERR_EXEC,
    { exe_li, diag_li } = artifactParse(out.stdout, kind, target, name)
  if (code !== ST_OK) {
    diagPrint(diag_li)
    return { code, exe: '' }
  }
  if (exe_li.length === 0) {
    stderr.write(
      'error: cargo produced no ' +
        kind +
        ' executable for ' +
        name +
        ' @ ' +
        target +
        '\n'
    )
    return { code: ERR_EXEC, exe: '' }
  }
  return { code: ST_OK, exe: exe_li[0] }
}
