//! Renders `.fdl` files into self-contained Rust model files.
//!
//! Usage: `fdl_gen <input.fdl|dir> [out_dir] [--check]`.

use std::{
  env,
  ffi::OsStr,
  fs,
  io::{self, Write},
  path::{Path, PathBuf},
  process::ExitCode,
};

use anydb_fdl::{parse_checked, render_rust};
use ihash::{HashSet, HashSetExt};

/// Input extension accepted by the scanner.
const FDL_EXT: &str = "fdl";
/// Output extension written by the renderer.
const RS_EXT: &str = "rs";
/// Command-line synopsis.
const USAGE: &str = "usage: fdl_gen <input.fdl|dir> [out_dir] [--check]";

fn main() -> ExitCode {
  let arg_li: Vec<String> = env::args().skip(1).collect();
  if arg_li.iter().any(|arg| arg == "--help" || arg == "-h") {
    let mut out = io::stdout();
    let _ = out.write_all(USAGE.as_bytes());
    let _ = out.write_all(b"\n");
    return ExitCode::SUCCESS;
  }
  match run(&arg_li) {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      report(&message);
      ExitCode::FAILURE
    }
  }
}

fn report(message: &str) {
  let mut err = io::stderr();
  let _ = err.write_all(b"fdl_gen: ");
  let _ = err.write_all(message.as_bytes());
  let _ = err.write_all(b"\n");
}

struct Arg {
  input: PathBuf,
  out_dir: PathBuf,
  check: bool,
}

fn run(arg_li: &[String]) -> Result<(), String> {
  let arg = parse_arg(arg_li)?;
  let path_li = collect_fdl(&arg.input)?;
  if path_li.is_empty() {
    return Err(format!("no .fdl files found in {}", arg.input.display()));
  }
  let mut seen: HashSet<PathBuf> = HashSet::new();
  let mut target_li = Vec::with_capacity(path_li.len());
  for path in &path_li {
    let out_path = output_path(&arg.out_dir, path)?;
    if !seen.insert(out_path.clone()) {
      return Err(format!("duplicate output path {}", out_path.display()));
    }
    target_li.push((path, out_path));
  }
  if !arg.check {
    fs::create_dir_all(&arg.out_dir)
      .map_err(|error| format!("cannot create {}: {error}", arg.out_dir.display()))?;
  }
  for (path, out_path) in target_li {
    generate_one(path, &out_path, arg.check)?;
  }
  Ok(())
}

fn output_path(out_dir: &Path, path: &Path) -> Result<PathBuf, String> {
  let name = path
    .file_name()
    .ok_or_else(|| format!("{} has no file name", path.display()))?;
  Ok(out_dir.join(Path::new(name).with_extension(RS_EXT)))
}

fn generate_one(path: &Path, out_path: &Path, check: bool) -> Result<(), String> {
  let src =
    fs::read_to_string(path).map_err(|error| format!("cannot read {}: {error}", path.display()))?;
  let file = parse_checked(&src).map_err(|error| format!("{}: {error}", path.display()))?;
  let rust = render_rust(&file).map_err(|error| format!("{}: {error}", path.display()))?;
  if check {
    let current = match fs::read_to_string(out_path) {
      Ok(text) => text,
      Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
      Err(error) => {
        return Err(format!("cannot read {}: {error}", out_path.display()));
      }
    };
    if current != rust {
      return Err(format!("{} is out of date", out_path.display()));
    }
    return Ok(());
  }
  fs::write(out_path, rust).map_err(|error| format!("cannot write {}: {error}", out_path.display()))
}

fn parse_arg(arg_li: &[String]) -> Result<Arg, String> {
  let mut input = None;
  let mut out_dir = None;
  let mut check = false;
  for arg in arg_li {
    match arg.as_str() {
      "--check" => check = true,
      value if value.starts_with('-') => return Err(format!("unknown option `{value}`")),
      value if input.is_none() => input = Some(PathBuf::from(value)),
      value if out_dir.is_none() => out_dir = Some(PathBuf::from(value)),
      value => return Err(format!("unexpected argument `{value}`")),
    }
  }
  let input = input.ok_or_else(|| USAGE.to_owned())?;
  let out_dir = out_dir.unwrap_or_else(|| default_out_dir(&input));
  Ok(Arg {
    input,
    out_dir,
    check,
  })
}

fn default_out_dir(input: &Path) -> PathBuf {
  if input.is_dir() {
    input.to_path_buf()
  } else {
    input
      .parent()
      .filter(|path| !path.as_os_str().is_empty())
      .unwrap_or_else(|| Path::new("."))
      .to_path_buf()
  }
}

fn collect_fdl(input: &Path) -> Result<Vec<PathBuf>, String> {
  if input.is_file() {
    if input.extension() != Some(OsStr::new(FDL_EXT)) {
      return Err(format!("{} is not a .fdl file", input.display()));
    }
    return Ok(vec![input.to_path_buf()]);
  }
  if !input.is_dir() {
    return Err(format!("{} does not exist", input.display()));
  }
  let mut out = Vec::new();
  let mut pending_dir_li = vec![input.to_path_buf()];
  while let Some(dir) = pending_dir_li.pop() {
    let entry_li =
      fs::read_dir(&dir).map_err(|error| format!("cannot read {}: {error}", dir.display()))?;
    for entry in entry_li {
      let entry = entry.map_err(|error| format!("cannot read {}: {error}", dir.display()))?;
      let file_type = entry
        .file_type()
        .map_err(|error| format!("cannot inspect {}: {error}", entry.path().display()))?;
      let path = entry.path();
      if file_type.is_dir() {
        pending_dir_li.push(path);
      } else if path.extension() == Some(OsStr::new(FDL_EXT)) {
        out.push(path);
      }
    }
  }
  out.sort();
  Ok(out)
}
