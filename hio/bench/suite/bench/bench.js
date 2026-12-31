#!/usr/bin/env -S bun
// One-command multi-host and local benchmark driver for hio_bench.
//
// Usage:
//   ./bench/suite/bench/bench.js                    # every BENCH host of ~/.config/action/bench.js
//   ./bench/suite/bench/bench.js --local [name]     # run natively on this host (default: local)
//   ./bench/suite/bench/bench.js --local --name c1  # run natively and write data/c1.json
//   ./bench/suite/bench/bench.js --host n1          # update one named host only
//   ./bench/suite/bench/bench.js --host n1,sea      # update comma-separated hosts only
//   ./bench/suite/bench/bench.js --render           # re-render docs from cached data
//   ./bench/suite/bench/bench.js --offline          # reuse existing SVG links, skip upload (all modes)
//   ./bench/suite/bench/bench.js --timeout 1800     # per-host wall clock limit in seconds

import { mkdir, mkdtemp, readdir, rename, rm, stat } from 'node:fs/promises'
import { join, resolve } from 'node:path'

import { SCENE_BENCH, errThrow } from '@i18n.site/rs.action/const.js'
import { confLoad } from '@i18n.site/rs.action/conf/load.js'
import { confMerge, projectConfLoad } from '@i18n.site/rs.action/conf/merge.js'
import { routeLiResolve } from '@i18n.site/rs.action/conf/route.js'
import { benchRun } from '@i18n.site/rs.action/run/bench.js'
import { parityAssert } from '@i18n.site/rs.action/util/benchMd.js'

import { crateGen, crateXmlLi } from './crateGen.js'
import { mdGen, xmlDetail, xmlOverview } from './mdGen.js'

const ROOT = resolve(import.meta.dirname, '..'),
  WS_ROOT = resolve(ROOT, '..', '..'),
  DATA_DIR = join(ROOT, 'bench', 'data'),
  MD_DIR = join(ROOT, 'i18n', 'zh', 'bench'),
  PKG_NAME = 'hio_bench',
  EXAMPLE_NAME = 'bench',
  PROFILE_NAME = 'bench',
  BENCH_FEAT = 'bench',
  LOCAL_DEFAULT = 'local',
  ERR_ARG = 1,
  ERR_PARITY = 2,
  ERR_HOST = 3,
  // One old phone runs a whole matrix in tens of minutes; the default only
  // catches a wedged host, not a slow one.
  DEFAULT_TIMEOUT_SEC = 1800,
  ERR_TIMEOUT = 4,
  MODE_ALL = 1,
  MODE_HOST = 2,
  MODE_LOCAL = 3,
  MODE_RENDER = 4,
  MUSL_SUFFIX = '-unknown-linux-musl',
  GNU_SUFFIX = '-unknown-linux-gnu',
  // Host distro -> native Rust target suffix.
  HOST_OS_SUFFIX = {
    ubuntu: 'unknown-linux-gnu',
    nixos: 'unknown-linux-gnu',
    arch: 'unknown-linux-gnu',
    macos: 'apple-darwin',
    windows: 'pc-windows-msvc'
  },
  // Host `tag_li` -> native CPU architecture, in priority order.
  HOST_ARCH_TAG = [
    ['aarch64', ['aarch64', 'arm64', 'apple']],
    ['x86_64', ['x86_64', 'x64', 'amd', 'intel']]
  ]

const nameValid = (raw) => {
    const trimmed = typeof raw === 'string' ? raw.trim() : ''
    if (
      !trimmed ||
      trimmed.includes('/') ||
      trimmed.includes('\\') ||
      trimmed.includes('..') ||
      trimmed.startsWith('.') ||
      trimmed.startsWith('-')
    ) {
      errThrow(ERR_ARG, 'invalid host result name: ' + raw)
    }
    return trimmed
  },
  flagTake = (arg_li, flag, parseFn) => {
    const idx = arg_li.indexOf(flag)
    if (idx === -1) return [undefined, arg_li]
    const raw = arg_li[idx + 1]
    if (raw === undefined) {
      errThrow(ERR_ARG, flag + ' requires a value')
    }
    return [parseFn(raw), [...arg_li.slice(0, idx), ...arg_li.slice(idx + 2)]]
  },
  cliParse = (arg_li) => {
    const offline = arg_li.includes('--offline')
    let rest_li = arg_li.filter((arg) => arg !== '--offline')
    const [timeout_raw, after_timeout] = flagTake(
      rest_li,
      '--timeout',
      (raw) => {
        const sec = Number(raw)
        if (!Number.isInteger(sec) || sec <= 0) {
          errThrow(ERR_ARG, '--timeout expects positive seconds, got ' + raw)
        }
        return sec
      }
    )
    rest_li = after_timeout
    const [name_arg, after_name] = flagTake(rest_li, '--name', nameValid)
    rest_li = after_name
    const timeout_sec = timeout_raw ?? DEFAULT_TIMEOUT_SEC
    if (
      name_arg === undefined &&
      (!rest_li.length || (rest_li.length === 1 && rest_li[0] === '--all'))
    ) {
      return {
        mode: MODE_ALL,
        route_arg_li: [],
        local_name: '',
        offline,
        timeout_sec
      }
    }
    if (rest_li[0] === '--local') {
      if (rest_li.length === 1) {
        return {
          mode: MODE_LOCAL,
          route_arg_li: [],
          local_name: name_arg ?? LOCAL_DEFAULT,
          offline,
          timeout_sec
        }
      }
      if (rest_li.length === 2 && name_arg === undefined) {
        return {
          mode: MODE_LOCAL,
          route_arg_li: [],
          local_name: nameValid(rest_li[1]),
          offline,
          timeout_sec
        }
      }
    }
    if (name_arg !== undefined) {
      errThrow(ERR_ARG, '--name only applies to --local')
    }
    if (rest_li.length === 1 && rest_li[0] === '--render') {
      return {
        mode: MODE_RENDER,
        route_arg_li: [],
        local_name: '',
        offline,
        timeout_sec
      }
    }
    if (rest_li.length === 2 && rest_li[0] === '--host') {
      const host_arg_li = rest_li[1]
        .split(',')
        .map((item) => item.trim())
        .filter(Boolean)
      if (!host_arg_li.length) {
        errThrow(
          ERR_ARG,
          '--host expects non-empty host list, got ' + rest_li[1]
        )
      }
      return {
        mode: MODE_HOST,
        route_arg_li: host_arg_li,
        local_name: '',
        offline,
        timeout_sec
      }
    }
    errThrow(ERR_ARG, 'unknown bench arguments: ' + arg_li.join(' '))
  },
  // Disables musl on Linux targets so benchmarks always measure native glibc.
  linuxNoMusl = (target, same_host) => {
    if (!target || !target.endsWith(MUSL_SUFFIX)) return target ?? ''
    if (same_host) return ''
    return target.slice(0, -MUSL_SUFFIX.length) + GNU_SUFFIX
  },
  // A `run@build[:target]` route names its result file after the run host.
  hostName = (route) => route.split(/[@:]/)[0],
  // Rebuilds route text after stripping musl Linux targets, keeping the exact
  // resolved route set so `benchRun` shares build barriers and host queues.
  routeText = ({ run_host, build_host, target, same_host }) => {
    const clean_target = linuxNoMusl(target, same_host)
    return (
      run_host.name +
      (same_host
        ? clean_target
          ? ':' + clean_target
          : ''
        : '@' + build_host.name + (clean_target ? ':' + clean_target : ''))
    )
  },
  specText = ({ run, build, target }) =>
    run +
    (build && build !== run ? '@' + build : '') +
    (target ? ':' + target : ''),
  // Derives a build host's native triple from its distro and hardware tags, so
  // a targetless `same_host` route can share an explicit sibling target.
  hostArch = (host) => {
    const tag_li = host.tag_li ?? []
    return (
      HOST_ARCH_TAG.find(([, tag_al_li]) =>
        tag_al_li.some((tag) => tag_li.includes(tag))
      )?.[0] ?? ''
    )
  },
  nativeTarget = (host) => {
    const suffix = HOST_OS_SUFFIX[host.distro],
      arch = hostArch(host)
    return suffix && arch ? arch + '-' + suffix : ''
  },
  // A targetless `same_host` route normally builds natively. When a sibling
  // route built on the same host already requests that host's native gnu
  // binary, adopt its target: `buildPlanGroup` then compiles one task for both
  // routes and they run in parallel instead of compiling the host twice.
  routeTarget = (route, route_li) => {
    const clean_target = linuxNoMusl(route.target, route.same_host)
    if (!route.same_host) return clean_target
    const native = nativeTarget(route.build_host)
    if (!native) return clean_target
    const coalesce = route_li.some(
      (other) =>
        other !== route &&
        !other.same_host &&
        other.build_host.name === route.build_host.name &&
        linuxNoMusl(other.target, false) === native
    )
    return coalesce ? native : clean_target
  },
  // Build hosts aliasing the same physical machine (`ssh` differs from `name`)
  // share one build barrier. Point alias routes at the primary host and fold
  // the alias build env into just that route, so both targets compile before
  // the primary host starts benchmarking and the alias runs in parallel.
  routeSpecLi = (route_li) => {
    const primary_map = new Map()
    for (const { build_host } of route_li) {
      const key = build_host.ssh || build_host.name,
        current = primary_map.get(key)
      if (!current || (build_host.name === key && current.name !== key)) {
        primary_map.set(key, build_host)
      }
    }
    return route_li.map((route) => {
      const { run_host, build_host, env, pin } = route,
        primary = primary_map.get(build_host.ssh || build_host.name),
        primary_is_self =
          !!primary && primary.name === (primary.ssh || primary.name),
        spec = {
          run: run_host.name,
          build: build_host.name,
          target: routeTarget(route, route_li),
          env
        }
      // Windows aliases stay separate on purpose: `@i18n.site/rs.action` hands
      // a non-fused build a POSIX `/tmp/net3/...` path, but native Bun on
      // Windows resolves it as `\tmp\net3\...` without the MSYS2 root, so the
      // handoff fails. Keeping the primary `winyx` route fused lets it run
      // `actionBench` inline, while `winyx-arm` builds on its own host.
      if (
        primary_is_self &&
        !route.same_host &&
        primary.name !== build_host.name &&
        primary.distro !== 'windows'
      ) {
        spec.build = primary.name
        spec.env = { ...build_host.env, ...env }
      }
      if (pin) spec.pin = pin
      return spec
    })
  },
  // Partitions the resolved specs into connected components of physical hosts:
  // routes sharing any run/build host or resolved spec host stay together so
  // shared build barriers remain, while an SSH or rsync failure in one component
  // never aborts an unrelated component.
  routeGroupLi = (route_li) => {
    const spec_li = routeSpecLi(route_li),
      root_li = route_li.map((_, idx) => idx),
      rootOf = (idx) => {
        while (root_li[idx] !== idx) idx = root_li[idx]
        return idx
      },
      union = (a, b) => {
        const [root_a, root_b] = [rootOf(a), rootOf(b)]
        if (root_a !== root_b) root_li[root_b] = root_a
      },
      owner_map = new Map()
    for (let idx = 0; idx < route_li.length; ++idx) {
      const { run_host, build_host } = route_li[idx],
        key_li = [
          run_host.ssh || run_host.name,
          build_host.ssh || build_host.name,
          spec_li[idx].run,
          spec_li[idx].build
        ]
      for (const key of key_li) {
        const owner = owner_map.get(key)
        if (owner === undefined) owner_map.set(key, idx)
        else union(owner, idx)
      }
    }
    // Insertion order keeps groups in first-appearance order.
    const group_map = new Map()
    for (let idx = 0; idx < spec_li.length; ++idx) {
      const root = rootOf(idx),
        group_li = group_map.get(root) ?? []
      group_li.push(spec_li[idx])
      group_map.set(root, group_li)
    }
    return [...group_map.values()]
  },
  // A wedged run must not hold the render hostage. Runs optional abort callback
  // (e.g. `proc.kill()`) so timed-out local children terminate promptly.
  withTimeout = (promise, timeout_sec, label, onTimeout) => {
    let timer
    const guard = new Promise((_, reject) => {
      // setTimeout fires immediately for delays above 2^31-1 ms.
      timer = setTimeout(
        () => {
          onTimeout?.()
          reject([
            ERR_TIMEOUT,
            label + ' exceeded ' + timeout_sec + 's, dropped'
          ])
        },
        Math.min(timeout_sec * 1000, 2 ** 31 - 1)
      )
    })
    return Promise.race([promise, guard]).finally(() => clearTimeout(timer))
  },
  spawnRead = async (cmd_li, timeout_sec, label) => {
    const proc = Bun.spawn(cmd_li, {
      cwd: WS_ROOT,
      stdout: 'pipe',
      stderr: 'inherit'
    })
    return withTimeout(
      Promise.all([new Response(proc.stdout).text(), proc.exited]),
      timeout_sec,
      label,
      () => proc.kill()
    )
  },
  localBuild = async (timeout_sec, label) => {
    const [stdout_text, exit_code] = await spawnRead(
      [
        'cargo',
        'build',
        '--profile',
        PROFILE_NAME,
        '--message-format=json',
        '-p',
        PKG_NAME,
        '--example',
        EXAMPLE_NAME,
        '--features',
        BENCH_FEAT
      ],
      timeout_sec,
      label
    )
    if (exit_code !== 0) {
      errThrow(ERR_HOST, 'local cargo build exited with code ' + exit_code)
    }
    let exe_path = ''
    for (const line of stdout_text.split('\n')) {
      if (!line.startsWith('{')) continue
      let msg
      try {
        msg = JSON.parse(line)
      } catch {
        continue
      }
      if (
        msg.reason === 'compiler-artifact' &&
        msg.target?.name === EXAMPLE_NAME &&
        Array.isArray(msg.target?.kind) &&
        msg.target.kind.includes('example') &&
        msg.executable
      ) {
        exe_path = msg.executable
      }
    }
    if (!exe_path) {
      errThrow(
        ERR_HOST,
        'cargo build produced no ' + EXAMPLE_NAME + ' executable'
      )
    }
    return exe_path
  },
  runLocal = async (local_name, timeout_sec) => {
    try {
      const exe_path = await localBuild(
          timeout_sec,
          'local build (' + local_name + ')'
        ),
        [stdout_text, exit_code] = await spawnRead(
          [exe_path, '--json'],
          timeout_sec,
          'local bench (' + local_name + ')'
        )
      if (exit_code !== 0) {
        errThrow(ERR_HOST, exe_path + ' --json exited with code ' + exit_code)
      }
      // Validate payload parses before overwriting cached host data.
      JSON.parse(stdout_text)
      const out_path = join(DATA_DIR, local_name + '.json'),
        tmp_path = out_path + '.tmp'
      await Bun.write(tmp_path, stdout_text)
      await rename(tmp_path, out_path)
      console.log('collected ' + local_name + ' -> ' + out_path)
      return []
    } catch (reason) {
      return [[local_name, reason]]
    }
  },
  // A staged result is only promoted once it is a complete payload; a half
  // written file must never replace a good cache.
  resultValid = (data) =>
    !!data &&
    typeof data === 'object' &&
    !!data.meta &&
    Array.isArray(data.row_li) &&
    data.parity !== undefined,
  resultRead = async (path) => {
    try {
      const data = await Bun.file(path).json()
      return resultValid(data) ? data : null
    } catch {
      return null
    }
  },
  mtimeOf = async (path) => {
    try {
      return (await stat(path)).mtimeMs
    } catch {
      return -1
    }
  },
  stagePromote = async (src_path, dst_path) => {
    const [src_mtime, dst_mtime] = await Promise.all([
      mtimeOf(src_path),
      mtimeOf(dst_path)
    ])
    if (src_mtime <= dst_mtime || !(await resultRead(src_path))) return false
    await rename(src_path, dst_path)
    return true
  },
  // Salvages every complete host result already staged, so one failing or
  // timed-out host never discards the hosts that finished before it.
  stageSalvage = async (stage_dir, out_dir) => {
    let name_li
    try {
      name_li = await readdir(stage_dir)
    } catch {
      return []
    }
    const promoted_li = []
    for (const name of name_li) {
      if (name.startsWith('.') || !name.endsWith('.json')) continue
      if (await stagePromote(join(stage_dir, name), join(out_dir, name))) {
        promoted_li.push(name.slice(0, -5))
      }
    }
    return promoted_li
  },
  pidAlive = (pid) => {
    if (!Number.isInteger(pid) || pid <= 0) return false
    try {
      process.kill(pid, 0)
      return true
    } catch (err) {
      return err.code === 'EPERM'
    }
  },
  stagePid = async (dir) => {
    try {
      return Number((await Bun.file(join(dir, '.pid')).text()).trim())
    } catch {
      return 0
    }
  },
  // Removes `.run-*` staging dirs left behind by a crashed process, promoting
  // their completed results first. Live dirs are left to their owner.
  staleStageClean = async (data_dir) => {
    let name_li
    try {
      name_li = await readdir(data_dir)
    } catch {
      return []
    }
    const promoted_li = []
    for (const name of name_li) {
      if (!name.startsWith('.run-')) continue
      const dir = join(data_dir, name)
      if (pidAlive(await stagePid(dir))) continue
      promoted_li.push(...(await stageSalvage(dir, data_dir)))
      await rm(dir, { recursive: true, force: true })
    }
    return promoted_li
  },
  // Stages collected host outputs in a temporary directory and atomically swaps
  // only the hosts that succeeded, leaving untouched and prior caches intact.
  // Groups run concurrently, so one failing group never aborts the others.
  runAll = async (group_li, timeout_sec) => {
    const stage_dir = await mkdtemp(join(DATA_DIR, '.run-'))
    await Bun.write(join(stage_dir, '.pid'), String(process.pid))
    const runGroup = async (spec_li, stage_dir, timeout_sec) => {
      const label = spec_li.map(specText).join(',')
      try {
        const { result_li } = await withTimeout(
          benchRun({
            cwd: ROOT,
            host_li: spec_li,
            pkg_name: PKG_NAME,
            example_name: EXAMPLE_NAME,
            out_dir: stage_dir,
            out_file_fn: (host) => host.name + '.json',
            capture_stdout: true,
            cmd_arg_li: ['--json']
          }),
          timeout_sec * Math.max(1, spec_li.length),
          'bench run (' + label + ')'
        )
        for (const [host, staged_path] of result_li) {
          const dst_path = join(DATA_DIR, host.name + '.json')
          await rename(staged_path, dst_path)
          console.log('collected ' + host.name + ' -> ' + dst_path)
        }
        return []
      } catch (reason) {
        return [[label, reason]]
      }
    }
    try {
      const nested_fail_li = await Promise.all(
        group_li.map((spec_li) => runGroup(spec_li, stage_dir, timeout_sec))
      )
      return nested_fail_li.flat()
    } finally {
      // Salvage complete hosts even when another host in the same group failed.
      const promoted_li = await stageSalvage(stage_dir, DATA_DIR)
      if (promoted_li.length) {
        console.log('salvaged stale run: ' + promoted_li.join(', '))
      }
      await rm(stage_dir, { recursive: true, force: true })
    }
  },
  // `benchRun` rejects with `[code, message]`; only the message is useful here.
  failText = ([route, reason]) =>
    route + ': ' + (Array.isArray(reason) ? reason.at(-1) : reason),
  // Loads every cached host result. A result file with no host in the route is
  // kept and warned about: the route list can lag the data directory (a host
  // missing from one platform branch, a manual run), and dropping it would hide
  // a real measurement from the report.
  cacheLoad = async (host_li) => {
    const name_li = (await readdir(DATA_DIR)).filter(
        (name) => name.endsWith('.json') && !name.startsWith('.')
      ),
      route_set = host_li === null ? null : new Set(host_li),
      warn_li =
        route_set === null
          ? []
          : name_li.filter((name) => !route_set.has(name.slice(0, -5)))
    if (warn_li.length) {
      console.warn(
        'warning: cached result has no host in the bench route, keeping it: ' +
          warn_li.join(', ')
      )
    }
    const pair_li = await Promise.all(
      name_li.map(async (name) => [
        name.slice(0, -5),
        await Bun.file(join(DATA_DIR, name)).json()
      ])
    )
    if (!pair_li.length) {
      errThrow(ERR_PARITY, 'no cached result under ' + DATA_DIR)
    }
    return pair_li
  },
  // The registry itself differs per os and architecture (Linux adds the
  // io_uring runtimes, Windows the ARM64 toolchain), so fingerprints only have
  // to agree among hosts of one os + arch bucket.
  parityCheck = (pair_li) => {
    const group_map = new Map()
    for (const pair of pair_li) {
      const key = pair[1].meta.os + '/' + pair[1].meta.arch,
        group_li = group_map.get(key) ?? []
      group_li.push(pair)
      group_map.set(key, group_li)
    }
    for (const [key, group_li] of group_map) {
      parityAssert(
        group_li,
        (parity) => parity,
        (host) => host + ' (' + key + ')',
        ERR_PARITY
      )
    }
  },
  // Partial runs (`--local`, `--host`) and `--render` must tolerate older cached
  // hosts whose parity hash differs while still strictly checking hosts that ran
  // together in this invocation; `--all` checks every configured host strictly.
  parityGuard = (pair_li, partial, run_name_li = null) => {
    if (!partial) {
      const check_li =
        run_name_li === null
          ? pair_li
          : pair_li.filter(([host]) => run_name_li.includes(host))
      parityCheck(check_li)
      return
    }
    if (Array.isArray(run_name_li) && run_name_li.length > 1) {
      const ran_li = pair_li.filter(([host]) => run_name_li.includes(host))
      if (ran_li.length > 1) parityCheck(ran_li)
    }
    try {
      parityCheck(pair_li)
    } catch (err) {
      if (!Array.isArray(err) || err[0] !== ERR_PARITY) throw err
      console.warn(
        'warning: cached results disagree: ' +
          err[1] +
          '\n  rendering anyway; re-run every host on the same build to refresh the data'
      )
    }
  },
  svgUpload = async (xml_li) => {
    const { default: svg } = await import('@i18n.site/s3up/svg.js')
    return Promise.all(xml_li.map((xml) => svg(xml)))
  },
  main = async () => {
    const { mode, route_arg_li, local_name, offline, timeout_sec } = cliParse(
      process.argv.slice(2)
    )
    if (mode !== MODE_RENDER) {
      await mkdir(DATA_DIR, { recursive: true })
    }
    const salvaged_li = await staleStageClean(DATA_DIR)
    if (salvaged_li.length) {
      console.log('salvaged stale run: ' + salvaged_li.join(', '))
    }
    let fail_li = [],
      route_host_li = null,
      run_name_li = null
    if (mode === MODE_LOCAL) {
      fail_li = await runLocal(local_name, timeout_sec)
      run_name_li = [local_name]
    } else {
      const [global_conf, project_conf] = await Promise.all([
          confLoad(),
          projectConfLoad(ROOT)
        ]),
        conf = confMerge(global_conf, project_conf),
        conf_route_li = routeLiResolve(conf, SCENE_BENCH, [], project_conf),
        run_arg_li = mode === MODE_HOST ? route_arg_li : [],
        run_route_li = run_arg_li.length
          ? routeLiResolve(conf, SCENE_BENCH, run_arg_li, project_conf)
          : conf_route_li,
        route_name_li = [
          ...new Set(
            [...conf_route_li, ...run_route_li].map(
              ({ run_host }) => run_host.name
            )
          )
        ]
      route_host_li = route_name_li.length ? route_name_li : null
      run_name_li =
        mode === MODE_HOST
          ? run_route_li.map(({ run_host }) => run_host.name)
          : route_host_li
      if (mode !== MODE_RENDER) {
        if (!run_route_li.length) {
          errThrow(ERR_HOST, 'no bench route in ~/.config/action/bench.js')
        }
        fail_li = await runAll(routeGroupLi(run_route_li), timeout_sec)
      }
    }
    let pair_li
    try {
      pair_li = await cacheLoad(route_host_li)
    } catch (err) {
      if (fail_li.length) {
        errThrow(ERR_HOST, fail_li.map(failText).join('\n\n'))
      }
      throw err
    }
    const partial = mode !== MODE_ALL
    parityGuard(pair_li, partial, run_name_li)
    // Every SVG goes out in one batch: the two overview charts first, then one
    // per crate. The crate fragments are rendered after the upload so the
    // links can be written into them; offline renders reuse the previous links.
    const crate_svg_li = offline ? [] : crateXmlLi(pair_li),
      url_li = offline
        ? null
        : await svgUpload([
            xmlOverview(pair_li),
            xmlDetail(pair_li),
            ...crate_svg_li.map(({ xml }) => xml)
          ]),
      crate_url_map = new Map(
        crate_svg_li.map(({ crate }, idx) => [
          crate.file,
          url_li?.[idx + 2] ?? ''
        ])
      )
    await mdGen(MD_DIR, pair_li, url_li ? url_li.slice(0, 2) : null)
    await crateGen(
      WS_ROOT,
      pair_li,
      offline ? null : (crate) => crate_url_map.get(crate.file) ?? ''
    )
    console.log(
      'rendered ' +
        MD_DIR +
        '/{overview,detail}.md and <crate>/i18n/zh/bench.md'
    )
    if (fail_li.length) {
      errThrow(ERR_HOST, fail_li.map(failText).join('\n\n'))
    }
  }

export {
  MODE_ALL,
  MODE_HOST,
  MODE_LOCAL,
  MODE_RENDER,
  cliParse,
  hostName,
  linuxNoMusl,
  parityGuard,
  routeGroupLi,
  routeSpecLi,
  routeText,
  staleStageClean
}

if (import.meta.main) {
  await main()
}
