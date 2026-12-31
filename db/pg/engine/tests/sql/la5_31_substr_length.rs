//! `substr` and `substring` reject a negative length with SQLSTATE 22011.

use hio::MockRuntime;
use pl_sql::{cell_str, exec_all as exec, exec_err};

use crate::{pl_sql, review};

type TestResult = Result<(), String>;

const SUBSTRING_ERROR: &str = "22011";

#[test]
fn negative_length_reports_substring_error() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let mut s = review::build("la531", "la531_db").await?;
    exec(&mut s, "CREATE TABLE la531_sub (t text, n int4)").await?;
    exec(
      &mut s,
      "INSERT INTO la531_sub VALUES ('abcdef', -1), ('abcdef', -2147483648), ('中文国', -1), ('中文国', 1), ('abcdef', 0), (NULL, 1)",
    )
    .await?;

    for func in ["substr", "substring"] {
      for sql in [
        format!("SELECT {func}('abcdef', 1, -1)"),
        format!("SELECT {func}('abcdef', 1, (-2147483648)::int4)"),
        format!("SELECT {func}(t, 1, n) FROM la531_sub WHERE n < 0"),
      ] {
        assert_eq!(exec_err(&mut s, &sql).await?, SUBSTRING_ERROR, "{sql}");
      }

      // Zero lengths and starts at zero stay empty, matching PostgreSQL.
      for (sql, expected) in [
        (format!("SELECT {func}('abcdef', 1, 0)"), String::new()),
        (format!("SELECT {func}('abcdef', 0, 1)"), String::new()),
        (format!("SELECT {func}('abcdef', 0, 3)"), String::from("ab")),
        (format!("SELECT {func}('abcdef', -1, 5)"), String::from("abc")),
        (
          format!("SELECT {func}(t, 1, n) FROM la531_sub WHERE n = 0"),
          String::new(),
        ),
        (
          format!("SELECT {func}(t, 2, n) FROM la531_sub WHERE t = '中文国' AND n = 1"),
          String::from("文"),
        ),
        (
          format!("SELECT {func}('中文国', 2, 1)"),
          String::from("文"),
        ),
        (
          format!("SELECT {func}('中文国', 2, 2)"),
          String::from("文国"),
        ),
        (
          format!("SELECT {func}('abcdef', 2)"),
          String::from("bcdef"),
        ),
        (
          format!("SELECT {func}('abcdef', 0)"),
          String::from("abcdef"),
        ),
        (format!("SELECT {func}('abcdef', 7)"), String::new()),
        (
          format!("SELECT {func}(t, 2) FROM la531_sub WHERE n = 0"),
          String::from("bcdef"),
        ),
      ] {
        assert_eq!(
          cell_str(&mut s, &sql).await?,
          Some(expected),
          "{sql}"
        );
      }

      for sql in [
        format!("SELECT {func}(NULL, 1, 1)"),
        format!("SELECT {func}('abcdef', NULL)"),
        format!("SELECT {func}(t, 1, n) FROM la531_sub WHERE t IS NULL"),
      ] {
        assert_eq!(cell_str(&mut s, &sql).await?, None, "{sql}");
      }
    }
    Ok::<(), String>(())
  }))?;
  Ok(())
}
