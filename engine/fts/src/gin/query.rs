//! Boolean posting-set evaluation and handle resolution.

use std::collections::VecDeque;

use anydb_base::{TimeoutBudget, strinc};
use anydb_fts_core::{TsQuery, TsVector};
use anydb_index::Handle;
use roaring::RoaringBitmap;

use super::ShardedGin;
use crate::{
  KvPair,
  doc_set::DocSet,
  error::{Error, Result},
  key::{DELTA_DEAD, DELTA_LIVE, GinKeySpace, after_key, decode_handle, past_end, push_lexeme},
  store::{GinStore, SCAN_PAGE, check_budget},
};

impl ShardedGin {
  /// Posting set of one lexeme: compressed shards overlaid with live deltas.
  pub async fn lexeme_doc_set(
    &self,
    store: &mut impl GinStore,
    lexeme: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let mut out = DocSet::new();
    let mut escaped = Vec::with_capacity(lexeme.len());
    push_lexeme(&mut escaped, lexeme);
    let chunk_begin = self.key.chunk_lexeme_prefix(lexeme);
    let chunk_end = strinc(&chunk_begin).unwrap_or_default();
    let mut cursor = chunk_begin;
    loop {
      let page = store.scan(&cursor, &chunk_end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = after_key(last_key);
      for (key, value) in page {
        let Some((found, chunk)) = self.key.parse_chunk_key(&key) else {
          continue;
        };
        if found != escaped.as_slice() {
          continue;
        }
        let bitmap = RoaringBitmap::deserialize_from(value.as_slice())?;
        if !bitmap.is_empty() {
          out.chunk_li.insert(chunk, bitmap);
        }
      }
      if short || past_end(&cursor, &chunk_end) {
        break;
      }
    }
    let delta_begin = self.key.delta_prefix(lexeme);
    let delta_end = strinc(&delta_begin).unwrap_or_default();
    let mut cursor = delta_begin;
    loop {
      let page = store.scan(&cursor, &delta_end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = after_key(last_key);
      for (key, value) in page {
        let Some((found, doc_id)) = self.key.parse_delta(&key) else {
          continue;
        };
        if found != escaped.as_slice() {
          continue;
        }
        apply_delta(&mut out, doc_id, &value)?;
      }
      if short || past_end(&cursor, &delta_end) {
        break;
      }
    }
    Ok(out)
  }

  /// Posting set of every lexeme starting with `prefix`.
  ///
  /// Chunk keys and delta keys are merge-joined by escaped lexeme, so only one
  /// lexeme's shard set is resident while a prefix matches many lexemes.
  pub async fn prefix_doc_set(
    &self,
    store: &mut impl GinStore,
    prefix: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    if prefix.is_empty() {
      return Ok(DocSet::new());
    }
    let chunk_begin = self.key.chunk_prefix_scan(prefix);
    let chunk_end = strinc(&chunk_begin).unwrap_or_default();
    let delta_begin = self.key.delta_prefix_scan(prefix);
    let delta_end = strinc(&delta_begin).unwrap_or_default();
    let mut chunk_cur = PageCursor::new(chunk_begin, chunk_end);
    let mut delta_cur = PageCursor::new(delta_begin, delta_end);
    let mut out = DocSet::new();
    loop {
      chunk_cur.ensure(store, SCAN_PAGE, budget).await?;
      delta_cur.ensure(store, SCAN_PAGE, budget).await?;
      let chunk_lexeme = chunk_cur.peek_escaped_chunk(&self.key);
      let delta_lexeme = delta_cur.peek_escaped_delta(&self.key);
      let Some(lexeme) = min_lexeme(chunk_lexeme, delta_lexeme).map(<[u8]>::to_vec) else {
        break;
      };
      let mut set = DocSet::new();
      while let Some(escaped) = chunk_cur.peek_escaped_chunk(&self.key) {
        if escaped != lexeme.as_slice() {
          break;
        }
        let Some((key, value)) = chunk_cur.pop() else {
          break;
        };
        if let Some((_, chunk)) = self.key.parse_chunk_key(&key) {
          let bitmap = RoaringBitmap::deserialize_from(value.as_slice())?;
          if !bitmap.is_empty() {
            set.chunk_li.insert(chunk, bitmap);
          }
        }
        chunk_cur.ensure(store, SCAN_PAGE, budget).await?;
      }
      while let Some(escaped) = delta_cur.peek_escaped_delta(&self.key) {
        if escaped != lexeme.as_slice() {
          break;
        }
        let Some((key, value)) = delta_cur.pop() else {
          break;
        };
        if let Some((_, doc_id)) = self.key.parse_delta(&key) {
          apply_delta(&mut set, doc_id, &value)?;
        }
        delta_cur.ensure(store, SCAN_PAGE, budget).await?;
      }
      out.or_assign(&set);
    }
    Ok(out)
  }

  /// Resolves document identifiers back to their stored primary-key [`Handle`]s.
  pub async fn resolve_handle_li(
    &self,
    store: &mut impl GinStore,
    doc_id_li: &[u64],
    budget: TimeoutBudget,
  ) -> Result<Vec<Handle>> {
    self.handle_li_of(store, doc_id_li, budget).await
  }

  /// Every live document id of this index.
  pub async fn all_doc_set(
    &self,
    store: &mut impl GinStore,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let begin = self.key.doc_handle_prefix();
    let end = strinc(&begin).unwrap_or_default();
    let mut out = DocSet::new();
    let mut cursor = begin;
    loop {
      let page = store.scan(&cursor, &end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = after_key(last_key);
      for (key, _) in page {
        if let Some(doc_id) = self.key.parse_doc_handle(&key) {
          out.insert(doc_id);
        }
      }
      if short || past_end(&cursor, &end) {
        break;
      }
    }
    Ok(out)
  }

  /// Evaluates the boolean bitmap of `query`.
  ///
  /// The query is first compiled into a postfix program, then executed
  /// iteratively, so a deeply nested tree never allocates one boxed future per
  /// node. `Not` subtracts from a streamed document complement instead of
  /// materializing the universe first, and a `Not` that needs an exact recheck
  /// degrades to the universe as before.
  async fn eval(
    &self,
    store: &mut impl GinStore,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let mut op_li = Vec::new();
    compile_query(query, &mut op_li);
    self.eval_program(store, &op_li, budget).await
  }

  /// Evaluates one postfix instruction program.
  ///
  /// `search` feeds this interpreter the compiler output. Keeping it public
  /// lets the malformed-program guard be exercised without a hand-built tree.
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidQuery`] when the program underflows the stack or
  /// leaves more than one result behind.
  pub async fn eval_program(
    &self,
    store: &mut impl GinStore,
    op_li: &[EvalOp<'_>],
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let mut stack: Vec<DocSet> = Vec::with_capacity(op_li.len());
    for &op in op_li {
      match op {
        EvalOp::Lexeme(lexeme) => stack.push(self.lexeme_doc_set(store, lexeme, budget).await?),
        EvalOp::Prefix(prefix) => stack.push(self.prefix_doc_set(store, prefix, budget).await?),
        EvalOp::Empty => stack.push(DocSet::new()),
        EvalOp::All => stack.push(self.all_doc_set(store, budget).await?),
        EvalOp::Not => {
          let excluded = stack.pop().ok_or(Error::InvalidQuery)?;
          stack.push(self.complement_doc_set(store, &excluded, budget).await?);
        }
        EvalOp::Intersect(cnt) => {
          let mut out = stack.pop().ok_or(Error::InvalidQuery)?;
          for _ in 1..cnt {
            let other = stack.pop().ok_or(Error::InvalidQuery)?;
            // An empty intersection still has to consume every operand the
            // compiler pushed, otherwise the leftovers corrupt the enclosing
            // `Or`, `Difference` or `Phrase`. Skip the work, not the pop.
            if out.is_empty() {
              continue;
            }
            out.and_assign(&other);
          }
          stack.push(out);
        }
        EvalOp::Union(cnt) => {
          let mut out = stack.pop().ok_or(Error::InvalidQuery)?;
          for _ in 1..cnt {
            let other = stack.pop().ok_or(Error::InvalidQuery)?;
            out.or_assign(&other);
          }
          stack.push(out);
        }
        EvalOp::Difference => {
          let excluded = stack.pop().ok_or(Error::InvalidQuery)?;
          let out = stack.last_mut().ok_or(Error::InvalidQuery)?;
          out.difference_assign(&excluded);
        }
      }
    }
    // A well-formed program leaves exactly one result; a leftover operand
    // means the suffix was unbalanced and must not be silently dropped.
    if stack.len() != 1 {
      return Err(Error::InvalidQuery);
    }
    stack.pop().ok_or(Error::InvalidQuery)
  }

  /// Every live document not in `excluded`, streamed from the document rows.
  ///
  /// A `Not` therefore keeps one page of document rows resident instead of
  /// materializing the full universe and subtracting afterwards.
  async fn complement_doc_set(
    &self,
    store: &mut impl GinStore,
    excluded: &DocSet,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    if excluded.is_empty() {
      return self.all_doc_set(store, budget).await;
    }
    let begin = self.key.doc_handle_prefix();
    let end = strinc(&begin).unwrap_or_default();
    let mut out = DocSet::new();
    let mut cursor = begin;
    loop {
      let page = store.scan(&cursor, &end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = after_key(last_key);
      for (key, _) in page {
        if let Some(doc_id) = self.key.parse_doc_handle(&key)
          && !excluded.contains(doc_id)
        {
          out.insert(doc_id);
        }
      }
      if short || past_end(&cursor, &end) {
        break;
      }
    }
    Ok(out)
  }

  /// Runs one query, verifying exact phrases against stored `tsvector` rows.
  pub async fn search(
    &self,
    store: &mut impl GinStore,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Result<Vec<u64>> {
    let candidate_set = self.eval(store, query, budget).await?;
    let doc_id_li: Vec<u64> = candidate_set.iter().collect();
    if !query.needs_recheck() || doc_id_li.is_empty() {
      return Ok(doc_id_li);
    }
    let mut out = Vec::with_capacity(doc_id_li.len());
    // Verify one bounded page at a time: a wide `Not` candidate set never
    // holds every stored vector resident at once.
    for chunk in doc_id_li.chunks(SCAN_PAGE as usize) {
      check_budget(budget)?;
      let key_li: Vec<Vec<u8>> = chunk
        .iter()
        .map(|&id| self.key.doc_vector_key(id))
        .collect();
      let raw_li = store.batch_get(&key_li, budget).await?;
      for (&doc_id, raw_opt) in chunk.iter().zip(raw_li) {
        let Some(raw) = raw_opt else {
          continue;
        };
        let vector = TsVector::decode(&raw)?;
        if query.matches(&vector) {
          out.push(doc_id);
        }
      }
    }
    Ok(out)
  }

  /// Runs one query and returns the matching table primary-key [`Handle`]s.
  pub async fn search_handle_li(
    &self,
    store: &mut impl GinStore,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Result<Vec<Handle>> {
    let candidate_set = self.eval(store, query, budget).await?;
    let doc_id_li: Vec<u64> = candidate_set.iter().collect();
    if doc_id_li.is_empty() {
      return Ok(Vec::new());
    }
    if !query.needs_recheck() {
      return self.handle_li_of(store, &doc_id_li, budget).await;
    }
    // Recheck the cheap stored vectors first, then fetch only the handles of
    // documents that survive the exact match. Both passes stay page-bounded.
    let mut matched_li = Vec::new();
    for chunk in doc_id_li.chunks(SCAN_PAGE as usize) {
      check_budget(budget)?;
      let vector_key_li: Vec<Vec<u8>> = chunk
        .iter()
        .map(|&id| self.key.doc_vector_key(id))
        .collect();
      let vector_raw_li = store.batch_get(&vector_key_li, budget).await?;
      for (&doc_id, vector_raw) in chunk.iter().zip(vector_raw_li) {
        let Some(raw) = vector_raw else {
          continue;
        };
        let vector = TsVector::decode(&raw)?;
        if query.matches(&vector) {
          matched_li.push(doc_id);
        }
      }
    }
    self.handle_li_of(store, &matched_li, budget).await
  }

  /// Resolves document numbers to handles one bounded page at a time.
  async fn handle_li_of(
    &self,
    store: &mut impl GinStore,
    doc_id_li: &[u64],
    budget: TimeoutBudget,
  ) -> Result<Vec<Handle>> {
    let mut handle_li = Vec::with_capacity(doc_id_li.len());
    for chunk in doc_id_li.chunks(SCAN_PAGE as usize) {
      check_budget(budget)?;
      let key_li: Vec<Vec<u8>> = chunk
        .iter()
        .map(|&id| self.key.doc_handle_key(id))
        .collect();
      let raw_li = store.batch_get(&key_li, budget).await?;
      for raw in raw_li.into_iter().flatten() {
        handle_li.push(decode_handle(&raw)?);
      }
    }
    Ok(handle_li)
  }
}

/// One paginated scan cursor over a fixed key range.
struct PageCursor {
  begin: Vec<u8>,
  end: Vec<u8>,
  page: VecDeque<KvPair>,
  done: bool,
}

impl PageCursor {
  /// Creates a cursor over `[begin, end)`.
  fn new(begin: Vec<u8>, end: Vec<u8>) -> Self {
    Self {
      begin,
      end,
      page: VecDeque::new(),
      done: false,
    }
  }

  /// Fetches the next page when the buffered one is empty.
  async fn ensure(
    &mut self,
    store: &mut impl GinStore,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !self.page.is_empty() || self.done {
      return Ok(());
    }
    if past_end(&self.begin, &self.end) {
      self.done = true;
      return Ok(());
    }
    let page = store.scan(&self.begin, &self.end, limit, budget).await?;
    if page.is_empty() {
      self.done = true;
      return Ok(());
    }
    // A short page is the last page; marking the cursor done here avoids one
    // extra empty range scan after the final pair is consumed.
    self.done = page.len() < limit as usize;
    self.page.extend(page);
    Ok(())
  }

  /// Pops one pair and advances the page bound once the page drains.
  fn pop(&mut self) -> Option<KvPair> {
    let pair = self.page.pop_front()?;
    if self.page.is_empty() {
      self.begin = after_key(&pair.0);
    }
    Some(pair)
  }

  /// Escaped lexeme of the front chunk key.
  fn peek_escaped_chunk<'a>(&'a self, key: &GinKeySpace) -> Option<&'a [u8]> {
    key
      .parse_chunk_key(&self.page.front()?.0)
      .map(|(esc, _)| esc)
  }

  /// Escaped lexeme of the front delta key.
  fn peek_escaped_delta<'a>(&'a self, key: &GinKeySpace) -> Option<&'a [u8]> {
    key.parse_delta(&self.page.front()?.0).map(|(esc, _)| esc)
  }
}

/// Smaller of two optional escaped lexemes.
fn min_lexeme<'a>(left: Option<&'a [u8]>, right: Option<&'a [u8]>) -> Option<&'a [u8]> {
  match (left, right) {
    (Some(a), Some(b)) => Some(if a <= b { a } else { b }),
    (Some(a), None) => Some(a),
    (None, Some(b)) => Some(b),
    (None, None) => None,
  }
}

fn apply_delta(out: &mut DocSet, doc_id: u64, value: &[u8]) -> Result<()> {
  let op = value.first().copied().unwrap_or(0) as i8;
  match op {
    DELTA_LIVE => {
      out.insert(doc_id);
    }
    DELTA_DEAD => {
      out.remove(doc_id);
    }
    _ => return Err(Error::CorruptRow("unknown delta operation")),
  }
  Ok(())
}

/// One instruction of the postfix query program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvalOp<'a> {
  /// Evaluate one lexeme posting set.
  Lexeme(&'a str),
  /// Evaluate one lexeme-prefix posting set.
  Prefix(&'a str),
  /// Push the empty set.
  Empty,
  /// Push the universe of live documents.
  All,
  /// Replace the top set with its complement.
  Not,
  /// Intersect the top `n` sets.
  Intersect(usize),
  /// Union the top `n` sets.
  Union(usize),
  /// Subtract the top set from the one below it.
  Difference,
}

/// Whether a query subtree contains any `Not` node.
fn contains_not(query: &TsQuery) -> bool {
  use TsQuery;
  match query {
    TsQuery::Not(_) => true,
    TsQuery::And(item_li) | TsQuery::Or(item_li) => item_li.iter().any(contains_not),
    TsQuery::Weighted { query, .. } => contains_not(query),
    TsQuery::Phrase { left, right, .. } => contains_not(left) || contains_not(right),
    TsQuery::Lexeme(_) | TsQuery::Prefix(_) => false,
  }
}

/// Flattens nested conjunctions into their leaf terms.
fn collect_and_term_li<'a>(item_li: &'a [TsQuery], out: &mut Vec<&'a TsQuery>) {
  for item in item_li {
    if let TsQuery::And(nested) = item {
      collect_and_term_li(nested, out);
    } else {
      out.push(item);
    }
  }
}

/// Compiles one query tree into a postfix program.
///
/// The compiler folds away constructs whose set result is a syntactic superset
/// (`Weighted`, `Phrase`) and keeps a `Not` that needs an exact recheck as the
/// universe, exactly like the previous recursive evaluator.
fn compile_query<'a>(query: &'a TsQuery, out: &mut Vec<EvalOp<'a>>) {
  use TsQuery;
  match query {
    TsQuery::Lexeme(lexeme) => out.push(EvalOp::Lexeme(lexeme)),
    TsQuery::Prefix(prefix) => {
      if prefix.is_empty() {
        out.push(EvalOp::Empty);
      } else {
        out.push(EvalOp::Prefix(prefix));
      }
    }
    TsQuery::Weighted { query, weight_mask } => {
      if weight_mask.is_empty() {
        out.push(EvalOp::Empty);
      } else if contains_not(query) {
        // A masked `Not` filters on the mask, so subtracting its document set
        // could drop a document the exact recheck accepts.
        out.push(EvalOp::All);
      } else {
        compile_query(query, out);
      }
    }
    TsQuery::And(item_li) => {
      let mut flat = Vec::new();
      collect_and_term_li(item_li, &mut flat);
      let mut positive_li = Vec::new();
      let mut negative_li = Vec::new();
      for item in flat {
        match item {
          TsQuery::Not(inner) => negative_li.push(inner.as_ref()),
          other => positive_li.push(other),
        }
      }
      if positive_li.is_empty() && negative_li.is_empty() {
        out.push(EvalOp::Empty);
        return;
      }
      if positive_li.is_empty() {
        if negative_li.iter().any(|inner| inner.needs_recheck()) {
          out.push(EvalOp::All);
          return;
        }
        let cnt = negative_li.len();
        for inner in negative_li {
          compile_query(inner, out);
        }
        if cnt > 1 {
          out.push(EvalOp::Union(cnt));
        }
        // The complement of the union is the conjunction of the negations,
        // streamed instead of materializing the universe first.
        out.push(EvalOp::Not);
        return;
      }
      // Selective terms first so an empty intersection short-circuits before
      // a wide prefix or disjunction scan.
      positive_li.sort_by_key(|item| query_cost_rank(item));
      let cnt = positive_li.len();
      for item in &positive_li {
        compile_query(item, out);
      }
      if cnt > 1 {
        out.push(EvalOp::Intersect(cnt));
      }
      for inner in negative_li {
        if inner.needs_recheck() {
          continue;
        }
        compile_query(inner, out);
        out.push(EvalOp::Difference);
      }
    }
    TsQuery::Or(item_li) => {
      if item_li.is_empty() {
        out.push(EvalOp::Empty);
        return;
      }
      let cnt = item_li.len();
      for item in item_li {
        compile_query(item, out);
      }
      if cnt > 1 {
        out.push(EvalOp::Union(cnt));
      }
    }
    TsQuery::Not(inner) => {
      if inner.needs_recheck() {
        out.push(EvalOp::All);
      } else {
        compile_query(inner, out);
        out.push(EvalOp::Not);
      }
    }
    TsQuery::Phrase { left, right, .. } => match (contains_not(left), contains_not(right)) {
      // A negated phrase side is position-sensitive, so only the non-negated
      // side bounds the candidate set.
      (true, true) => out.push(EvalOp::All),
      (true, false) => compile_query(right, out),
      (false, true) => compile_query(left, out),
      (false, false) => {
        compile_query(left, out);
        compile_query(right, out);
        out.push(EvalOp::Intersect(2));
      }
    },
  }
}

fn query_cost_rank(query: &TsQuery) -> u8 {
  use TsQuery;
  match query {
    TsQuery::Lexeme(_) => 0,
    TsQuery::Weighted { query, .. } => query_cost_rank(query),
    TsQuery::Prefix(_) => 1,
    TsQuery::Phrase { .. } => 2,
    TsQuery::Or(_) => 3,
    TsQuery::And(_) => 3,
    TsQuery::Not(_) => 4,
  }
}
