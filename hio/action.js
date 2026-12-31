// Default bench scene of @i18n.site/rs.action for this workspace.
// Hosts come from ~/.config/action/run.js (BENCH list); override per run with
// `bunx rs.bench -H local,c2` and pass extra binary flags after `--`.
export const bench = {
  package: 'hio_bench',
  example_name: 'bench',
  cargo_arg_li: ['--features', 'bench'],
  cmd_arg_li: ['--json'],
  capture_stdout: true,
  sleep_sec: 2
}
