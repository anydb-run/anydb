//! Boolean posting-set evaluation and handle resolution.

use anydb_base::{PrefixRange, TimeoutBudget, next_key};
use anydb_fts_core::TsQuery;
use anydb_index::Handle;

use super::ShardedGin;
use crate::{
  codec::{decode_doc, decode_vector},
  doc_set::DocSet,
  error::{Error, Result},
  key::past_end,
  store::{GinStore, SCAN_PAGE, batch_get_page, check_budget},
};

impl ShardedGin {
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
    let (begin, end) = PrefixRange::new(&self.key.doc_prefix()).into_bound();
    let mut out = DocSet::new();
    let mut cursor = begin;
    loop {
      let page = store
        .scan(&cursor, end.as_deref(), SCAN_PAGE, budget)
        .await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = next_key(last_key);
      for (key, _) in page {
        let doc_id = self
          .key
          .parse_doc_key(&key)
          .ok_or(Error::CorruptRow("document key"))?;
        out.insert(doc_id);
      }
      if short || past_end(&cursor, end.as_deref()) {
        break;
      }
    }
    Ok(out)
  }

  /// Evaluates the boolean bitmap of `query`.
  ///
  /// The query is first compiled into a postfix program, then executed
  /// iteratively, so a deeply nested tree never allocates one boxed future per
  /// node. A run of plain lexemes ending in an intersection is evaluated with a
  /// chunk-skip `BatchGet` plan instead of materializing every posting set.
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
    let mut index = 0;
    while let Some(&op) = op_li.get(index) {
      if let Some((cnt, lexeme_li)) = lexeme_run(op_li, index) {
        stack.push(self.intersect_lexeme(store, &lexeme_li, budget).await?);
        index += cnt + 1;
        continue;
      }
      match op {
        EvalOp::Intersect(0) | EvalOp::Union(0) => return Err(Error::InvalidQuery),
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
      index += 1;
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
    let (begin, end) = PrefixRange::new(&self.key.doc_prefix()).into_bound();
    let mut out = DocSet::new();
    let mut cursor = begin;
    loop {
      let page = store
        .scan(&cursor, end.as_deref(), SCAN_PAGE, budget)
        .await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = next_key(last_key);
      for (key, _) in page {
        let doc_id = self
          .key
          .parse_doc_key(&key)
          .ok_or(Error::CorruptRow("document key"))?;
        if !excluded.contains(doc_id) {
          out.insert(doc_id);
        }
      }
      if short || past_end(&cursor, end.as_deref()) {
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
        let raw = raw_opt.ok_or(Error::CorruptRow("document vector row"))?;
        let vector = decode_vector(&raw)?;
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
        let raw = vector_raw.ok_or(Error::CorruptRow("document vector row"))?;
        let vector = decode_vector(&raw)?;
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
    if self.key.config().direct_int_doc_id {
      let mut out = Vec::with_capacity(doc_id_li.len());
      for &doc_id in doc_id_li {
        out.push(Handle::Int(
          i64::try_from(doc_id).map_err(|_| Error::DirectDocId)?,
        ));
      }
      return Ok(out);
    }
    let mut handle_li = Vec::with_capacity(doc_id_li.len());
    for chunk in doc_id_li.chunks(SCAN_PAGE as usize) {
      check_budget(budget)?;
      let key_li: Vec<Vec<u8>> = chunk.iter().map(|&id| self.key.doc_key(id)).collect();
      let raw_li = batch_get_page(store, &key_li, budget).await?;
      for raw_opt in raw_li {
        let raw = raw_opt.ok_or(Error::CorruptRow("document row"))?;
        let handle = decode_doc(&raw)?
          .1
          .ok_or(Error::CorruptRow("document row handle"))?;
        handle_li.push(handle);
      }
    }
    Ok(handle_li)
  }
}

/// Recognizes a run of lexemes ending in their own intersection.
///
/// `EvalOp` has no owned variant for a lexeme list, so the interpreter detects
/// the pattern `Lexeme.. Intersect(n)` in place and evaluates it as one
/// chunk-skip plan.
fn lexeme_run<'a>(op_li: &[EvalOp<'a>], start: usize) -> Option<(usize, Vec<&'a str>)> {
  let mut lexeme_li = Vec::new();
  let mut index = start;
  while let Some(EvalOp::Lexeme(lexeme)) = op_li.get(index) {
    lexeme_li.push(*lexeme);
    index += 1;
  }
  match op_li.get(index) {
    Some(EvalOp::Intersect(cnt)) if *cnt == lexeme_li.len() && *cnt >= 2 => Some((*cnt, lexeme_li)),
    _ => None,
  }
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
    TsQuery::Phrase(item_li) => item_li.iter().any(|(item, _)| contains_not(item)),
    TsQuery::PhraseRange { left, right, .. } => contains_not(left) || contains_not(right),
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
    TsQuery::Phrase(item_li) => {
      // A negated phrase item is position-sensitive, so only the non-negated
      // items bound the candidate set.
      let mut compiled = 0_usize;
      for (item, _) in item_li {
        if contains_not(item) {
          continue;
        }
        compile_query(item, out);
        compiled += 1;
      }
      match compiled {
        0 => out.push(EvalOp::All),
        1 => {}
        cnt => out.push(EvalOp::Intersect(cnt)),
      }
    }
    TsQuery::PhraseRange { left, right, .. } => {
      // Distance and ordering are verified by the exact recheck; the two
      // operands only bound the candidate set.
      let mut compiled = 0_usize;
      for item in [left.as_ref(), right.as_ref()] {
        if contains_not(item) {
          continue;
        }
        compile_query(item, out);
        compiled += 1;
      }
      match compiled {
        0 => out.push(EvalOp::All),
        1 => {}
        cnt => out.push(EvalOp::Intersect(cnt)),
      }
    }
  }
}

fn query_cost_rank(query: &TsQuery) -> u8 {
  use TsQuery;
  match query {
    TsQuery::Lexeme(_) => 0,
    TsQuery::Weighted { query, .. } => query_cost_rank(query),
    TsQuery::Prefix(_) => 1,
    TsQuery::Phrase(_) => 2,
    TsQuery::PhraseRange { .. } => 2,
    TsQuery::Or(_) => 3,
    TsQuery::And(_) => 3,
    TsQuery::Not(_) => 4,
  }
}
