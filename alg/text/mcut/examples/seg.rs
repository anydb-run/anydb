//! Command-line segmentation example.
//!
//! Run with:
//!
//! ```text
//! cargo run --example seg -- "南京市长江大桥"
//! cargo run --example seg -- -m full -s "南京市长江大桥"
//! cargo run --example seg -- -m search -o "Hello, 世界 2026!"
//! cargo run --example seg -- -d 船在漏水 "结果发现船在漏水"
//! echo "Hello, 世界 2026!" | cargo run --example seg -- -m search
//! ```
//!
//! Options: `-m/--mode` (precise, full, search), `-s/--sep` (keep spaces and
//! punctuation), `-o/--offset` (print byte ranges), `-d/--dict` (repeatable
//! user dictionary word), and `--stat` (language and count summary on stderr).

use std::io::{self, Read};

use clap_args::{ArgAction, arg};
use mcut::{Cut, CutMode, CutOption, Cutter, MCUT, OwnedUserDict, UserDict, detect_lang};

const MODE_VALUE_LI: [&str; CutMode::ALL.len()] = ["precise", "full", "search"];

fn main() -> aok::Result<()> {
  let Some(m) = clap_args::parse!(|cmd| {
    cmd
      .about("mcut 分词命令行示例：读取参数或标准输入并输出词序列")
      .arg(arg!([TEXT]... "待分词文本；省略时从标准输入读取"))
      .arg(
        arg!(-m --mode <MODE> "分词模式: precise | full | search")
          .default_value("precise")
          .value_parser(MODE_VALUE_LI),
      )
      .arg(arg!(-s --sep "保留空白和标点").action(ArgAction::SetTrue))
      .arg(arg!(-o --offset "逐行输出字节区间、类型和词").action(ArgAction::SetTrue))
      .arg(arg!(-d --dict <WORD> ... "用户词典词条，可重复"))
      .arg(arg!(--stat "向 stderr 输出语种、模式与词数统计").action(ArgAction::SetTrue))
  }) else {
    return Ok(());
  };

  let text = match m.get_many::<String>("TEXT") {
    Some(li) => li.map(String::as_str).collect::<Vec<_>>().join(" "),
    None => {
      let mut buf = String::new();
      io::stdin().read_to_string(&mut buf)?;
      buf
    }
  };
  let text = text.trim_end();
  if text.is_empty() {
    aok::throw!("没有输入文本：请把句子作为参数传入，或用管道从标准输入读取");
  }

  let mode = match m.get_one::<String>("mode").map(String::as_str) {
    Some("full") => CutMode::Full,
    Some("search") => CutMode::Search,
    _ => CutMode::Precise,
  };
  let opt = CutOption {
    mode,
    keep_separator: m.get_flag("sep"),
  };

  let owned_dict = match m.get_many::<String>("dict") {
    Some(li) => Some(OwnedUserDict::from_word_li(li.map(String::as_str))?),
    None => None,
  };
  let cutter = match owned_dict.as_ref() {
    Some(owned) => {
      let user_dict = UserDict::from_slice(owned.as_slice())?;
      Cutter::builder().with_user_dict(user_dict).build()
    }
    None => MCUT,
  };

  let mut count = 0usize;
  let mut first = true;
  if m.get_flag("offset") {
    cutter.cut_each(text, opt, |tok| {
      count += 1;
      println!(
        "{:>4}..{:<4} {:?} {}",
        tok.start, tok.end, tok.kind, tok.text
      );
    });
  } else {
    cutter.cut_each(text, opt, |tok| {
      count += 1;
      if first {
        first = false;
      } else {
        print!("/");
      }
      print!("{}", tok.text);
    });
    println!();
  }

  if m.get_flag("stat") {
    eprintln!(
      "lang={} mode={mode} chars={} bytes={} tokens={count}",
      detect_lang(text),
      text.chars().count(),
      text.len()
    );
  }
  Ok(())
}
