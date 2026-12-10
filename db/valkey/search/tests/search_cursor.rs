mod common;

use std::{thread::sleep, time::Duration};

use anydb_fts_core::TsConfig;
use anydb_valkey_search::{CursorReply, Document, Error, IndexSchema, ParamBag, SearchReply};
use common::{Fixture, block_on};

fn schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema
}

fn key_li(reply: &SearchReply) -> Vec<String> {
  reply
    .hit_li
    .iter()
    .map(|hit| String::from_utf8_lossy(&hit.key).into_owned())
    .collect()
}

fn open(fixture: &Fixture) {
  block_on(async {
    let engine = fixture.engine();
    engine.create_index(schema()).await.unwrap();
    for doc_id in 1..=30_u64 {
      engine
        .add_document(
          "idx",
          Document::new(doc_id, &format!("doc:{doc_id}"))
            .text("title", "cursor row")
            .number("year", doc_id as f64),
        )
        .await
        .unwrap();
    }
  });
}

#[test]
fn cursor_pages_are_bounded_and_deleted_when_exhausted() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let first = engine
      .ft_search(
        "idx",
        "*",
        &["SORTBY", "year", "ASC", "WITHCURSOR", "COUNT", "3"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    assert_eq!(key_li(&first), vec!["doc:1", "doc:2", "doc:3"]);
    let cursor = first.cursor.unwrap();

    // The stored state is bounded: one compact row independent of the 27
    // remaining hits.
    let index = engine.index("idx").await.unwrap();
    let prefix = fixture.physical(&index.key().cursor_prefix(index.index_id()));
    let row_li: Vec<Vec<u8>> = fixture
      .key_li()
      .into_iter()
      .filter(|key| key.starts_with(&prefix))
      .collect();
    assert_eq!(row_li.len(), 1);
    let raw = fixture
      .cluster
      .get_value(&row_li[0], fixture.cluster.tso_one())
      .unwrap();
    assert!(raw.len() < 512);

    let mut seen = key_li(&first);
    loop {
      let CursorReply::Search(reply) = engine.ft_cursor_read("idx", cursor, 4).await.unwrap()
      else {
        panic!("expected search cursor");
      };
      seen.extend(key_li(&reply));
      if reply.cursor.is_none() {
        break;
      }
    }
    assert_eq!(seen.len(), 30);
    let mut unique = seen.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), 30);
    assert!(!engine.ft_cursor_del("idx", cursor).await.unwrap());
  });
}

#[test]
fn cursor_del_removes_the_state() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let first = engine
      .ft_search(
        "idx",
        "*",
        &["SORTBY", "year", "ASC", "WITHCURSOR", "COUNT", "2"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    let cursor = first.cursor.unwrap();
    assert!(engine.ft_cursor_del("idx", cursor).await.unwrap());
    assert!(matches!(
      engine.ft_cursor_read("idx", cursor, 2).await,
      Err(Error::CursorMissing(_))
    ));
  });
}

#[test]
fn cursor_idle_timeout_removes_the_state() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let first = engine
      .ft_search(
        "idx",
        "*",
        &[
          "SORTBY",
          "year",
          "ASC",
          "WITHCURSOR",
          "COUNT",
          "2",
          "MAXIDLE",
          "1",
        ],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    let cursor = first.cursor.unwrap();
    sleep(Duration::from_millis(20));
    assert!(matches!(
      engine.ft_cursor_read("idx", cursor, 2).await,
      Err(Error::CursorMissing(_))
    ));
    assert!(!engine.ft_cursor_del("idx", cursor).await.unwrap());
  });
}

#[test]
fn dropping_the_index_invalidates_open_cursors() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let first = engine
      .ft_search(
        "idx",
        "*",
        &["SORTBY", "year", "ASC", "WITHCURSOR", "COUNT", "2"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    let cursor = first.cursor.unwrap();
    engine.ft_dropindex(&["idx"]).await.unwrap();
    engine.create_index(schema()).await.unwrap();
    assert!(matches!(
      engine.ft_cursor_read("idx", cursor, 2).await,
      Err(Error::CursorMissing(_))
    ));
  });
}
