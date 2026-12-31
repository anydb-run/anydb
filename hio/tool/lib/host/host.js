// Host inventory: load and validate the shared rs.action registry (~/.config/action/bench.js + action.js),
// select hosts, and render them as a table.

import { SCENE_TEST } from '@i18n.site/rs.action/const.js'
import { confLoad } from '@i18n.site/rs.action/conf/load.js'
import { confMerge, projectConfLoad } from '@i18n.site/rs.action/conf/merge.js'
import { routeLiResolve } from '@i18n.site/rs.action/conf/route.js'
import {
  OS_LINUX,
  OS_MAC,
  OS_WIN,
  REMOTE_TMP,
  ROOT,
  TRIPLE_LOCAL
} from '../base/const.js'
import { usageFail } from '../cli/arg.js'
import { tablePrint } from '../cli/table.js'

const TXT_LOCAL = 'local',
  TRIPLE_MAC_ARM = 'aarch64-apple-darwin',
  TRIPLE_MAC_X64 = 'x86_64-apple-darwin',
  TRIPLE_WIN_ARM = 'aarch64-pc-windows-msvc',
  TRIPLE_WIN_X64 = 'x86_64-pc-windows-msvc',
  TRIPLE_LINUX_ARM = 'aarch64-unknown-linux-gnu',
  TRIPLE_LINUX_X64 = 'x86_64-unknown-linux-gnu',
  // Canonical Rust target triple of a host whose configuration names none.
  tripleDerive = (distro, tag_li = []) => {
    if (distro === 'macos') {
      return tag_li.includes('x86_64') ? TRIPLE_MAC_X64 : TRIPLE_MAC_ARM
    }
    if (distro === 'windows') {
      return tag_li.includes('arm64') ? TRIPLE_WIN_ARM : TRIPLE_WIN_X64
    }
    return tag_li.includes('arm64') ? TRIPLE_LINUX_ARM : TRIPLE_LINUX_X64
  },
  hostFromAction = (host, route_target = '') => {
    const { name, distro, is_local, ssh, tag_li, target, tmp } = host,
      os =
        distro === 'macos' ? OS_MAC : distro === 'windows' ? OS_WIN : OS_LINUX,
      resolved_target =
        route_target ||
        target ||
        (is_local ? TRIPLE_LOCAL : tripleDerive(distro, tag_li))
    return {
      name,
      distro,
      os,
      target: resolved_target,
      ssh: is_local ? undefined : ssh,
      tmp: tmp || REMOTE_TMP
    }
  }

export const hostList = (host_li) => {
    tablePrint(
      ['host', 'distro', 'target', 'endpoint'],
      host_li.map((host) => [
        host.name,
        host.distro,
        host.target,
        host.ssh ?? TXT_LOCAL
      ])
    )
  },
  hostLoad = async (
    scene_key = SCENE_TEST,
    raw_host = null,
    allow_empty = false
  ) => {
    try {
      const global_conf = await confLoad(),
        project_conf = await projectConfLoad(ROOT),
        conf = confMerge(global_conf, project_conf)
      let cli_host_li = []
      if (raw_host !== null) {
        cli_host_li = raw_host.split(',').map((name) => {
          const key = name.trim()
          if (key === '') usageFail('empty host name')
          return key
        })
      }
      const selected_li =
        scene_key === null && cli_host_li.length === 0
          ? conf.host_li.map((host) => hostFromAction(host))
          : routeLiResolve(
              conf,
              scene_key ?? SCENE_TEST,
              cli_host_li,
              project_conf
            ).map((route) => hostFromAction(route.run_host, route.target))
      if (selected_li.length === 0 && !allow_empty)
        usageFail('config has no enabled host')
      return selected_li
    } catch (err) {
      if (Array.isArray(err) && typeof err[1] === 'string') {
        usageFail(err[1])
      }
      throw err
    }
  }
