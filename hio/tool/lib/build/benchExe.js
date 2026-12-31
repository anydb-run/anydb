// Builds the `hio_bench` bench example shared by the benchmark tools.

import { exit, stderr } from 'node:process'
import { $ } from 'zx'
import { ERR_EXEC, ROOT, ST_OK } from '../base/const.js'
import { jsonLog } from '../proc/log.js'
import { procRun } from '../proc/run.js'
import { artifactParse, diagPrint } from './cargo.js'

const PKG = 'hio_bench',
  EXAMPLE = 'bench',
  PROFILE = 'bench',
  // The `bench-hiochan` slice is the one the channel tools measure; a full
  // audit passes `['--all-features']` instead.
  FEATURE_ARG_LI = ['--no-default-features', '--features', 'bench-hiochan']

/**
 * Builds the bench example and returns its executable.
 *
 * `build_arg_li` goes before the package selection, like a forwarded cargo
 * argument; `target_arg_li` names the feature set after the target. The
 * diagnostics are printed here so every caller reports a compile failure the
 * same way.
 */
export const benchExeBuild = async (
    build_arg_li = [],
    target_arg_li = FEATURE_ARG_LI
  ) => {
    console.log('==> build ' + PKG + ' example ' + EXAMPLE)
    const out = await procRun(
        $({
          cwd: ROOT,
          log: jsonLog
        })`cargo build --profile ${PROFILE} --message-format=json ${build_arg_li} -p ${PKG} --example ${EXAMPLE} ${target_arg_li}`.nothrow()
      ),
      code = out.exitCode ?? ERR_EXEC,
      { exe_li, diag_li } = artifactParse(out.stdout, 'example', '', EXAMPLE)
    diagPrint(diag_li)
    if (code !== ST_OK) return { code, exe: '' }
    if (exe_li.length === 0) {
      stderr.write('error: cargo produced no ' + EXAMPLE + ' executable\n')
      return { code: ERR_EXEC, exe: '' }
    }
    return { code: ST_OK, exe: exe_li[0] }
  },
  /**
   * Returns `exe` when the caller named an existing binary, otherwise builds
   * the bench example and exits on failure. The tools that measure one host
   * directly share this entry point.
   */
  benchExeEnsure = async (exe, build_arg_li = []) => {
    if (exe !== '') return exe
    const built = await benchExeBuild(build_arg_li)
    if (built.code !== ST_OK) exit(built.code)
    return built.exe
  }
