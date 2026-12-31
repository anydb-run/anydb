// Remote execution for binary audits: stage binaries locally, upload them, and run them remotely.

import process, { stderr } from 'node:process'
import { join, posix } from 'node:path'
import { $, quote } from 'zx'
import { ERR_EXEC, OS_WIN, ROOT, SSH_OPT_LI, ST_OK } from '../base/const.js'
import { dirRm, linkOrCopy, pathName, tmpDirNew } from '../base/fs.js'
import { cleanAdd, cleanDel, cleanTry } from '../proc/clean.js'
import { procRun } from '../proc/run.js'

// A single ssh invocation without a pty; the command text is already quoted for
// the remote shell.
export const remoteSh = (host, cmd_text, log_fn) =>
    procRun(
      $({
        cwd: ROOT,
        log: log_fn
      })`ssh -n ${SSH_OPT_LI} ${host.ssh} ${cmd_text}`.nothrow()
    ),
  // Create the local staging directory and the unique remote directory. Both
  // removals are registered before anything is created, so a signal cannot leave
  // either behind. `close` is idempotent and a no-op once the signal handler owns
  // the cleanup.
  remoteStageNew = async (host, run_id, log_fn, sigStopping) => {
    const { ssh, tmp } = host,
      remote_dir = posix.join(tmp, run_id),
      stage_dir = await tmpDirNew('hio_stage_'),
      rm_stage = () => dirRm(stage_dir),
      rm_remote = async () => {
        await $({
          cwd: ROOT,
          quiet: true
        })`ssh -n ${SSH_OPT_LI} ${ssh} ${'rm -rf -- ' + quote(remote_dir) + '; rmdir -- ' + quote(tmp) + ' 2>/dev/null; true'}`
          .nothrow()
          .timeout('20s')
      },
      close = async () => {
        if (sigStopping()) return
        // Clean before unregistering: a signal landing during the await then
        // finds the cleanup still registered, and a second run is idempotent.
        await cleanTry(rm_remote)
        cleanDel(rm_remote)
        await cleanTry(rm_stage)
        cleanDel(rm_stage)
      }
    cleanAdd(rm_stage)
    cleanAdd(rm_remote)
    const mk = await remoteSh(host, 'mkdir -p -- ' + quote(remote_dir), log_fn)
    return { remote_dir, stage_dir, mk_code: mk.exitCode ?? ERR_EXEC, close }
  },
  // MSYS2 Windows has no rsync, so the staged files travel as a tar stream over
  // the ssh stdin. COPYFILE_DISABLE keeps macOS from adding `._*` metadata files
  // to the archive.
  remotePut = (host, stage_dir, remote_dir, log_fn) =>
    host.os === OS_WIN
      ? procRun(
          $({
            cwd: ROOT,
            env: { ...process.env, COPYFILE_DISABLE: '1' },
            log: log_fn
          })`tar --format=ustar -czf - -C ${stage_dir} . | ssh ${SSH_OPT_LI} ${host.ssh} ${'tar -xzf - -C ' + quote(remote_dir)}`.nothrow()
        )
      : procRun(
          $({
            cwd: ROOT,
            log: log_fn
          })`rsync -az -e ${'ssh ' + SSH_OPT_LI.join(' ')} -s ${stage_dir + '/'} ${host.ssh + ':' + remote_dir + '/'}`.nothrow()
        ),
  // Run one uploaded binary inside its remote scratch directory.
  remoteBinRun = async (res, exe, arg_li, run_id, log_fn, sigStopping) => {
    const start = Date.now(),
      { host } = res
    let stage
    try {
      stage = await remoteStageNew(host, run_id, log_fn, sigStopping)
      if (stage.mk_code !== ST_OK) {
        res.code = stage.mk_code
        stderr.write(
          'error: ' + host.name + ': cannot create ' + stage.remote_dir + '\n'
        )
        return
      }
      const name = pathName(exe)
      await linkOrCopy(exe, join(stage.stage_dir, name))
      const up = await remotePut(
        host,
        stage.stage_dir,
        stage.remote_dir,
        log_fn
      )
      if (up.exitCode !== ST_OK) {
        res.code = up.exitCode ?? ERR_EXEC
        stderr.write(
          'error: ' + host.name + ': upload failed (exit ' + res.code + ')\n'
        )
        return
      }
      const arg_text = arg_li.map((arg) => ' ' + quote(arg)).join(''),
        cmd_text =
          'cd ' +
          quote(stage.remote_dir) +
          ' && ' +
          quote('./' + name) +
          arg_text +
          ' </dev/null',
        run = await remoteSh(host, cmd_text, log_fn)
      res.code = run.exitCode ?? ERR_EXEC
    } finally {
      if (stage) await stage.close()
      res.elapsed = Date.now() - start
    }
  }
