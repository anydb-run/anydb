#!/usr/bin/env bun
import { readdir } from 'node:fs/promises'
import { resolve } from 'node:path'

if (process.argv.length !== 3) {
  throw new Error('Usage: bun compare.js /path/to/ops')
}

// Only the generator itself is loaded from ops. Reject new imports before
// module resolution can reach an inventory file or a package registry.
const generator = resolve(process.argv[2], 'nix/lib/anydb.js'),
  build = await Bun.build({
    entrypoints: [generator],
    target: 'bun',
    plugins: [
      {
        name: 'synthetic-fleet',
        setup(builder) {
          builder.onResolve({ filter: /.*/ }, ({ path }) => {
            if (path === generator) return
            if (
              ![
                'conf/net/easytier.js',
                'lib/host/flat.js',
                'lib/net/easytier.js'
              ].includes(path)
            ) {
              throw new Error('Unexpected generator import ' + path)
            }
            return { path, namespace: 'fixture' }
          })
          builder.onLoad({ filter: /.*/, namespace: 'fixture' }, () => ({
            contents: [
              'export default []',
              'export const HOST_NAME=0,HOST_IPV4=1,HOST_IPV6=4',
              'export const CFG_CIDR_PREFIX=2,ET_IP=1,etNodeLi=()=>[],etMeshCidr=()=>""'
            ].join('\n'),
            loader: 'js'
          }))
        }
      }
    ]
  }),
  { anydbSrvNtBuild } = await import(
    'data:text/javascript;base64,' +
      Buffer.from(await build.outputs[0].arrayBuffer()).toString('base64')
  ),
  host = (i) => ['srv-' + i, '192.0.2.' + i, 24, '', '2001:db8::' + i],
  fleet = [host(3), host(1), host(2)],
  extra = host(4),
  cases = [
    ['witness', anydbSrvNtBuild(fleet[1], fleet, { rpc_port: 9000 })],
    [
      'non_voter',
      anydbSrvNtBuild(
        extra,
        [...fleet, extra],
        {
          rpc_port: 9200,
          ip_mode: 'ipv6',
          lease_ttl_ms: 6500,
          heartbeat_ms: 900
        },
        1,
        {
          has_dedicated_compact: true,
          shard_count: 1024,
          heartbeat_ms: 750,
          node_key: '/etc/anydb/keys/node.key',
          pg_listen: '[::1]:5544',
          s3_listen: '[::1]:9110'
        }
      )
    ]
  ]

for (const [name, entries] of cases) {
  const dir = import.meta.dirname + '/' + name,
    files = await readdir(dir, { withFileTypes: true }),
    expected = new Map(entries)
  if (expected.size !== entries.length || files.length !== entries.length) {
    throw new Error('Mismatched file count in ' + name)
  }
  for (const file of files) {
    const path = dir + '/' + file.name
    if (!file.isFile() || !expected.has(file.name)) {
      throw new Error('Unexpected fixture ' + path)
    }
    const bytes = await Bun.file(path).bytes()
    if (!Buffer.from(expected.get(file.name)).equals(bytes)) {
      throw new Error('Generator output differs from ' + path)
    }
  }
  console.log(name + ' matched ' + files.length + ' generated files')
}
