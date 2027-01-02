import { expect, test } from 'bun:test'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import topoCheck from './topoCheck.js'

const put = (root, rel, content) => {
  const full = join(root, rel)
  mkdirSync(dirname(full), { recursive: true })
  writeFileSync(full, content)
}

const withTempRoot = (fn) => {
  const dir = mkdtempSync(join(tmpdir(), 'anydb-topo-check-'))
  try {
    fn(dir)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
}

test('detects cycles, R01 reverse-layer, cross-frontend, and hio facade violations', () => {
  withTempRoot((dir) => {
    put(dir, 'hio/Cargo.toml', '[package]\nname = "hio"\n')
    put(dir, 'hio/src/lib.rs', 'pub fn init() {}\n')

    put(
      dir,
      'hio/net/bad/Cargo.toml',
      '[package]\nname = "hio_bad"\n[dependencies]\nhio = { path = "../.." }\n'
    )
    put(dir, 'hio/net/bad/src/lib.rs', 'pub fn b() {}\n')

    put(
      dir,
      'hio/bench/ok/Cargo.toml',
      '[package]\nname = "hio_bench_ok"\n[dependencies]\nhio = { path = "../.." }\n'
    )
    put(dir, 'hio/bench/ok/src/main.rs', 'fn main() {}\n')

    put(
      dir,
      'kv/a/Cargo.toml',
      '[package]\nname = "kv_a"\n[dependencies]\nkv_b = { path = "../b" }\n'
    )
    put(dir, 'kv/a/src/lib.rs', 'pub fn a() {}\n')

    put(
      dir,
      'kv/b/Cargo.toml',
      '[package]\nname = "kv_b"\n[dependencies]\nkv_a = { path = "../a" }\n'
    )
    put(dir, 'kv/b/src/lib.rs', 'pub fn b() {}\n')

    put(dir, 'db/pg/srv/Cargo.toml', '[package]\nname = "pg_srv"\n')
    put(dir, 'db/pg/srv/src/lib.rs', 'pub fn p() {}\n')

    put(
      dir,
      'db/valkey/srv/Cargo.toml',
      '[package]\nname = "valkey_srv"\n[dependencies]\npg_srv = { path = "../../pg/srv" }\n'
    )
    put(dir, 'db/valkey/srv/src/lib.rs', 'pub fn v() {}\n')

    put(
      dir,
      'alg/hash/low/Cargo.toml',
      '[package]\nname = "alg_low"\n[dependencies]\nkv_a = { path = "../../../kv/a" }\n'
    )
    put(dir, 'alg/hash/low/src/lib.rs', 'pub fn l() {}\n')

    const res = topoCheck(dir)
    expect(res.parse_errors).toEqual([])
    expect(res.cycles).toEqual([['kv/a', 'kv/b']])
    expect(res.facade_violations).toEqual([
      {
        kind: 'facade_hio_dep',
        from: 'hio/net/bad',
        to: 'hio',
        detail: 'hio_bad 依赖门面 hio'
      }
    ])
    expect(
      res.violations.some(
        (v) => v.kind === 'cross_frontend' && v.from === 'db/valkey/srv'
      )
    ).toBe(true)
    expect(
      res.violations.some(
        (v) => v.kind === 'reverse_layer' && v.from === 'alg/hash/low'
      )
    ).toBe(true)
  })
})

test('detects uncompiled orphan .rs files while honoring mod, #[path], cfg_attr, inline mod, and include!', () => {
  withTempRoot((dir) => {
    put(dir, 'app/srv/Cargo.toml', '[package]\nname = "srv"\n')
    put(
      dir,
      'app/srv/src/lib.rs',
      `mod used;
#[path = "custom_dir/alt.rs"]
mod alt;
#[cfg_attr(unix, path = "unix_sys.rs")]
mod sys;
mod outer {
  pub mod inner;
}
include!("gen.rs");
// mod commented_out;
const S: &str = "mod in_string;";
`
    )
    put(dir, 'app/srv/src/used.rs', 'pub fn u() {}\n')
    put(dir, 'app/srv/src/custom_dir/alt.rs', 'pub fn a() {}\n')
    put(dir, 'app/srv/src/unix_sys.rs', 'pub fn s() {}\n')
    put(dir, 'app/srv/src/outer/inner.rs', 'pub fn i() {}\n')
    put(dir, 'app/srv/src/gen.rs', 'pub const G: usize = 1;\n')
    put(dir, 'app/srv/src/orphan.rs', 'pub fn dead() {}\n')
    put(dir, 'app/srv/src/commented_out.rs', 'pub fn c() {}\n')
    put(dir, 'app/srv/src/in_string.rs', 'pub fn s() {}\n')

    const res = topoCheck(dir)
    expect(res.orphan_files.map((o) => o.file)).toEqual([
      'app/srv/src/commented_out.rs',
      'app/srv/src/in_string.rs',
      'app/srv/src/orphan.rs'
    ])
  })
})

test('skips external workerd Bazel subrepo except worker/workerd/anydb/rs', () => {
  withTempRoot((dir) => {
    put(
      dir,
      'worker/workerd/src/foo/Cargo.toml',
      '[package]\nname = "bazel_junk"\n'
    )
    put(dir, 'worker/workerd/src/foo/src/lib.rs', 'pub fn x() {}\n')
    put(
      dir,
      'worker/workerd/anydb/rs/Cargo.toml',
      '[package]\nname = "anydb_worker_workerd"\n'
    )
    put(dir, 'worker/workerd/anydb/rs/src/lib.rs', 'pub fn ok() {}\n')

    const res = topoCheck(dir)
    expect(res.crate_count).toBe(1)
  })
})

test('reports corrupt Cargo.toml in parse_errors and propagates non-ENOENT directory errors', () => {
  withTempRoot((dir) => {
    put(dir, 'app/bad/Cargo.toml', '[package\nname = "broken"')
    const badRes = topoCheck(dir)
    expect(badRes.parse_errors).toHaveLength(1)
    expect(badRes.parse_errors[0].path).toBe('app/bad/Cargo.toml')

    // Replace src/bin directory with a regular file to trigger ENOTDIR deterministically even as root.
    put(dir, 'app/ok/Cargo.toml', '[package]\nname = "ok_pkg"\n')
    put(dir, 'app/ok/src/lib.rs', 'pub fn x() {}\n')
    put(dir, 'app/ok/src/bin', 'not-a-directory')
    expect(() => topoCheck(dir)).toThrow()
  })
})

test('CG1_20: enforces spi/* purity (blocks hio_exec/std::fs/std::net IO, whitelists pure std::net value types)', () => {
  withTempRoot((dir) => {
    put(dir, 'hio/core/exec/Cargo.toml', '[package]\nname = "hio_exec"\n')
    put(dir, 'hio/core/exec/src/lib.rs', 'pub fn now() -> u64 { 0 }\n')

    put(dir, 'spi/type/Cargo.toml', '[package]\nname = "anydb_spi_type"\n')
    put(
      dir,
      'spi/type/src/lib.rs',
      'use std::net::{IpAddr, SocketAddr};\npub fn ok(a: SocketAddr) -> IpAddr { a.ip() }\n'
    )

    put(
      dir,
      'spi/bad/Cargo.toml',
      '[package]\nname = "anydb_spi_bad"\n[dependencies]\nhio_exec = { path = "../../hio/core/exec" }\n'
    )
    put(
      dir,
      'spi/bad/src/lib.rs',
      'use std::fs::File;\nuse std::net::TcpStream;\npub fn bad() { let _ = hio_exec::now(); }\n'
    )

    const res = topoCheck(dir)
    const kinds = new Set(res.violations.map((v) => v.kind))
    expect(kinds.has('spi_forbidden_hio')).toBe(true)
    expect(kinds.has('spi_forbidden_std_io')).toBe(true)
    expect(kinds.has('spi_forbidden_std_net')).toBe(true)
    expect(kinds.has('spi_forbidden_hio_import')).toBe(true)
    expect(res.violations.some((v) => v.from === 'spi/type')).toBe(false)
  })
})

test('reads conf/layers.json from the target root instead of main anydb conf/layers.json', () => {
  withTempRoot((dir) => {
    put(
      dir,
      'conf/layers.json',
      JSON.stringify({
        LAYER_SPEC_LI: [
          ['alg/hash', 10, 'alg-hash'],
          ['kv', 5, 'anydb-kv'],
          ['engine', 9, 'anydb-rel'],
          ['spi', 4, 'spi'],
          ['proto/custom_a', 11, 'custom-fe-a'],
          ['proto/custom_b', 11, 'custom-fe-b']
        ],
        FRONTEND_GROUP_SET: ['custom-fe-a', 'custom-fe-b'],
        SPI_FORBIDDEN_EXT_SET: ['custom_forbidden_ext'],
        SPI_FORBIDDEN_HIO_SET: ['custom_hio'],
        SPI_ALLOWED_STD_NET_TYPES: ['TcpStream']
      })
    )

    put(dir, 'engine/x/Cargo.toml', '[package]\nname = "engine_x"\n')
    put(dir, 'engine/x/src/lib.rs', 'pub fn e() {}\n')

    put(
      dir,
      'kv/a/Cargo.toml',
      '[package]\nname = "kv_a"\n[dependencies]\nengine_x = { path = "../../engine/x" }\n'
    )
    put(dir, 'kv/a/src/lib.rs', 'pub fn k() {}\n')

    // Under anydb/conf/layers.json (alg/hash=L0, kv=L9) this would fail reverse_layer,
    // but dir/conf/layers.json moves alg/hash to L10 above kv (L5).
    put(
      dir,
      'alg/hash/low/Cargo.toml',
      '[package]\nname = "alg_low"\n[dependencies]\nkv_a = { path = "../../../kv/a" }\n'
    )
    put(dir, 'alg/hash/low/src/lib.rs', 'pub fn l() {}\n')

    put(dir, 'proto/custom_a/Cargo.toml', '[package]\nname = "custom_a"\n')
    put(dir, 'proto/custom_a/src/lib.rs', 'pub fn a() {}\n')
    put(
      dir,
      'proto/custom_b/Cargo.toml',
      '[package]\nname = "custom_b"\n[dependencies]\ncustom_a = { path = "../custom_a" }\n'
    )
    put(dir, 'proto/custom_b/src/lib.rs', 'pub fn b() {}\n')

    put(
      dir,
      'spi/custom/Cargo.toml',
      '[package]\nname = "anydb_spi_custom"\n[dependencies]\ncustom_forbidden_ext = "1"\n'
    )
    put(
      dir,
      'spi/custom/src/lib.rs',
      'use std::net::TcpStream;\npub fn s(_: TcpStream) {}\n'
    )

    const res = topoCheck(dir)
    expect(res.parse_errors).toEqual([])
    expect(
      res.violations.some(
        (v) => v.kind === 'reverse_layer' && v.from === 'alg/hash/low'
      )
    ).toBe(false)
    expect(res.violations).toContainEqual({
      kind: 'reverse_layer',
      from: 'kv/a',
      to: 'engine/x',
      detail: 'kv_a(L5) -> engine_x(L9)'
    })
    expect(res.violations).toContainEqual({
      kind: 'cross_frontend',
      from: 'proto/custom_b',
      to: 'proto/custom_a',
      detail: 'custom-fe-b -> custom-fe-a'
    })
    expect(res.violations).toContainEqual({
      kind: 'spi_forbidden_ext',
      from: 'spi/custom',
      to: 'custom_forbidden_ext',
      detail: 'anydb_spi_custom 依赖禁用外部包 custom_forbidden_ext'
    })
    expect(
      res.violations.some(
        (v) => v.kind === 'spi_forbidden_std_net' && v.from === 'spi/custom'
      )
    ).toBe(false)
  })
})
