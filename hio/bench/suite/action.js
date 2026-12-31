// Benchmark binary must be built with the workspace `bench` profile: Cargo
// forces `panic = "unwind"` for bench targets and the profile matches it, so
// the prebuilt standard library links as is. The release profile's
// `panic = "abort"` would instead need a rebuilt `core`.
export const bench = {
  profile: 'bench',
  // Reuse the remote target directory: a cached `bench` build only relinks the
  // changed crates, while cleaning it costs a full std rebuild per run.
  cache_clean: false
}
