// Command-line parsing shared by every tool script. Two shapes exist: a script
// that accepts no argument at all, and a script that forwards cargo and
// test-binary arguments unchanged.

import { execFileSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { basename } from 'node:path'
import process, { exit, stderr } from 'node:process'
import yargs from 'yargs/yargs'
import { ERR_USAGE, ST_OK } from '../base/const.js'

// Forwarded arguments must survive verbatim, including unknown cargo flags and
// their values, so none of the parser's conveniences may rewrite them.
const PASS_CONF = {
  'unknown-options-as-args': true,
  'populate--': true,
  'short-option-groups': false,
  'camel-case-expansion': false,
  'boolean-negation': false,
  'dot-notation': false,
  'parse-numbers': false,
  'parse-positional-numbers': false,
  'duplicate-arguments-array': false
}

export const usageFail = (text) => {
    stderr.write('error: ' + text + '\n')
    exit(ERR_USAGE)
  },
  argUser = () => {
    const arg_li = process.argv.slice(2)
    // An empty list still needs the raw line: Bun drops a lone trailing `--`,
    // and that separator must be restored so a no-argument script rejects it.
    if (arg_li[0] === '--') return arg_li
    // Bun drops the first `--` when it directly follows the script path
    // (oven-sh/bun#13984). The raw OS command line still contains it, so it is
    // restored here; without it a test-only flag would reach cargo as a build
    // flag. The check is deliberately conservative: any failure to inspect the
    // raw command line just keeps the arguments Bun reported.
    let sep_found = false
    try {
      const script_path = process.argv[1],
        script_name = basename(script_path)
      if (process.platform === 'linux') {
        // Bun may prepend its own flags, so the script entry is located instead
        // of assuming the raw line keeps the same indices as `process.argv`.
        const item_li = readFileSync('/proc/self/cmdline', 'utf8').split('\0'),
          at = item_li.findIndex(
            (item) => item === script_path || basename(item) === script_name
          )
        sep_found = at >= 0 && item_li[at + 1] === '--'
      } else {
        let raw_text = ''
        if (process.platform === 'darwin') {
          raw_text = execFileSync(
            'ps',
            ['-ww', '-o', 'command=', '-p', String(process.pid)],
            { encoding: 'utf8' }
          )
        } else if (process.platform === 'win32') {
          raw_text = execFileSync(
            'powershell',
            [
              '-NoProfile',
              '-NonInteractive',
              '-Command',
              "(Get-CimInstance Win32_Process -Filter 'ProcessId=" +
                process.pid +
                "').CommandLine"
            ],
            { encoding: 'utf8' }
          )
        }
        // The full script path is preferred; the basename is only a fallback for
        // a shell that reports a different spelling of the same file. A quoted
        // Windows path leaves its closing quote right after the name.
        let at = raw_text.indexOf(script_path),
          name_len = script_path.length
        if (at < 0) {
          at = raw_text.indexOf(script_name)
          name_len = script_name.length
        }
        // `ps` ends its output with a newline, so the tail is trimmed on both
        // sides before it is compared with the separator.
        const tail_text =
          at < 0
            ? ''
            : raw_text
                .slice(at + name_len)
                .replace(/^["']/, '')
                .trim()
        sep_found = tail_text === '--' || tail_text.startsWith('-- ')
      }
    } catch {
      return arg_li
    }
    return sep_found ? ['--', ...arg_li] : arg_li
  },
  // A release test build makes Cargo force `unwind` for the libtest harness,
  // while the root manifest pins `abort`; a build-std run would then build two
  // std variants and fail with E0152, so unwind is pinned unless the caller
  // passed a `--config` of their own. The override only matters when the tool
  // also passes build-std.
  releaseUnwind = (build_li) => {
    let is_release = false,
      has_conf = false
    for (let i = 0; i < build_li.length; ++i) {
      const arg = build_li[i]
      if (
        arg === '-r' ||
        arg === '--release' ||
        arg === '--profile=release' ||
        (arg === 'release' && build_li[i - 1] === '--profile')
      ) {
        is_release = true
      }
      if (arg === '--config' || arg.startsWith('--config=')) {
        has_conf = true
      }
    }
    if (is_release && !has_conf) {
      build_li.push('--config', 'profile.release.panic="unwind"')
    }
    return build_li
  },
  // A script that must not receive arguments. A bare `--` leaves `argv._`
  // empty, so the raw list is checked as well.
  cliEmpty = (script_name, desc) => {
    const raw_li = argUser(),
      plain_li = raw_li.filter((arg) => arg !== '-h' && arg !== '--help'),
      cli = yargs(raw_li)
        .scriptName(script_name)
        .usage('usage: $0')
        .epilog(desc)
        .strict()
        .version(false)
        .help(false)
        .option('help', {
          alias: 'h',
          type: 'boolean',
          describe: 'print this help and exit'
        })
        .check((argv) => {
          if (argv._.length !== 0 || plain_li.length !== 0) {
            throw new Error(
              'no argument expected, got ' +
                Math.max(argv._.length, plain_li.length)
            )
          }
          return true
        })
        .fail((msg, _err, y) => {
          stderr.write(msg + '\n')
          y.showHelp((text) => stderr.write(text + '\n'))
          exit(ERR_USAGE)
        })
        .exitProcess(false),
      argv = cli.parseSync()
    if (argv.help) {
      cli.showHelp((text) => console.log(text))
      exit(ST_OK)
    }
    return argv
  },
  // A script that forwards cargo arguments before the first `--` and test-binary
  // arguments after it. `onBuild` registers the script's own options.
  cliPass = (script_name, usage, onBuild) => {
    const cli = yargs(argUser())
      .parserConfiguration(PASS_CONF)
      .scriptName(script_name)
      .usage(usage)
      .version(false)
      .help(false)
      .option('help', {
        alias: 'h',
        type: 'boolean',
        describe: 'print this help and exit'
      })
    onBuild?.(cli)
    cli
      .fail((msg, _err, y) => {
        y.showHelp((text) => stderr.write(text + '\n'))
        stderr.write('error: ' + msg + '\n')
        exit(ERR_USAGE)
      })
      .exitProcess(false)
    const argv = cli.parseSync()
    // `-- --help` lands in `argv['--']` and must reach the test binary instead of
    // printing this script's help.
    if (argv.help) {
      cli.showHelp((text) => console.log(text))
      exit(ST_OK)
    }
    return [
      argv,
      releaseUnwind((argv._ ?? []).map(String)),
      (argv['--'] ?? []).map(String)
    ]
  }
