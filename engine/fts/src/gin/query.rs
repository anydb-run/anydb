//! Boolean posting-set evaluation and handle resolution.

use anydb_base::{PrefixRange, TimeoutBudget};
use anydb_fts_core::TsQuery;
use anydb_index::Handle;

use super::ShardedGin;
use crate::{
  codec::{decode_doc, decode_vector},
  doc_set::DocSet,
  error::{Error, Result},
  key::ScanSpan,
  store::{GinStore, SCAN_PAGE, Scan, batch_get_page},
};

impl ShardedGin {
  /// Every live document id of this index.
  pub async fn all_doc_set(
    &self,
    store: &mut impl GinStore,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    self.complement_doc_set(store, &DocSet::new(), budget).await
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
    let mut run_end = 0;
    while let Some(&op) = op_li.get(index) {
      if let EvalOp::Lexeme(driver) = op {
        // Scan each run once, including the case of a wide union. A trailing
        // intersection can cover a suffix of a longer run of literals.
        if index >= run_end {
          run_end = index
            + op_li[index..]
              .iter()
              .take_while(|op| matches!(op, EvalOp::Lexeme(_)))
              .count();
        }
        if let Some(&EvalOp::Intersect(cnt)) = op_li.get(run_end)
          && cnt >= 2
          && cnt == run_end - index
        {
          let rest = op_li[index + 1..run_end].iter().filter_map(|op| match op {
            EvalOp::Lexeme(term) => Some(*term),
            _ => None,
          });
          stack.push(self.intersect_lexeme(store, driver, rest, budget).await?);
          index = run_end + 1;
          continue;
        }
      }
      match op {
        EvalOp::Intersect(0) | EvalOp::Union(0) => return Err(Error::InvalidQuery),
        EvalOp::Lexeme(lexeme) => stack.push(self.lexeme_doc_set(store, lexeme, budget).await?),
        EvalOp::Prefix(prefix) => stack.push(self.prefix_doc_set(store, prefix, budget).await?),
        EvalOp::SkipIfEmpty(end) => {
          if end <= index || end > op_li.len() {
            return Err(Error::InvalidQuery);
          }
          if stack.last().ok_or(Error::InvalidQuery)?.is_empty() {
            index = end;
            continue;
          }
        }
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
    let (begin, end) = PrefixRange::new(&self.key.doc_prefix()).into_bound();
    let mut scan = Scan::new(ScanSpan { begin, end });
    let mut out = DocSet::new();
    while let Some((key, _)) = scan.peek(store, budget).await? {
      let doc_id = self
        .key
        .parse_doc_key(key)
        .ok_or(Error::CorruptRow("document key"))?;
      if !excluded.contains(doc_id) {
        out.insert(doc_id);
      }
      scan.advance();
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
      let key_li: Vec<Vec<u8>> = chunk
        .iter()
        .map(|&id| self.key.doc_vector_key(id))
        .collect();
      let raw_li = batch_get_page(store, &key_li, budget).await?;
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
    let doc_id_li = self.search(store, query, budget).await?;
    self.resolve_handle_li(store, &doc_id_li, budget).await
  }

  /// Resolves document numbers to handles one bounded page at a time.
  pub async fn resolve_handle_li(
    &self,
    store: &mut impl GinStore,
    doc_id_li: &[u64],
    budget: TimeoutBudget,
  ) -> Result<Vec<Handle>> {
    let mut handle_li = Vec::with_capacity(doc_id_li.len());
    for chunk in doc_id_li.chunks(SCAN_PAGE as usize) {
      let key_li: Vec<Vec<u8>> = chunk.iter().map(|&id| self.key.doc_key(id)).collect();
      let raw_li = batch_get_page(store, &key_li, budget).await?;
      for raw_opt in raw_li {
        let raw = raw_opt.ok_or(Error::CorruptRow("document row"))?;
        let handle = decode_doc(&raw)?.1;
        handle_li.push(handle);
      }
    }
    Ok(handle_li)
  }
}

/// One instruction of the postfix query program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvalOp<'a> {
  /// Evaluate one lexeme posting set.
  Lexeme(&'a str),
  /// Evaluate one lexeme-prefix posting set.
  Prefix(&'a str),
  /// Skip to the given forward instruction when the current set is empty.
  SkipIfEmpty(usize),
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
  match query {
    TsQuery::Not(_) => true,
    TsQuery::And(item_li) | TsQuery::Or(item_li) => item_li.iter().any(contains_not),
    TsQuery::Weighted { query, .. } => contains_not(query),
    TsQuery::Phrase(item_li) => item_li.iter().any(|(item, _)| contains_not(item)),
    TsQuery::PhraseRange { left, right, .. } => contains_not(left) || contains_not(right),
    TsQuery::Lexeme(_) | TsQuery::Prefix(_) => false,
  }
}

/// Flatten a conjunction and separate subtractions in one pass.
fn collect_and_term_li<'a>(
  item_li: &'a [TsQuery],
  positive: &mut Vec<&'a TsQuery>,
  negative: &mut Vec<&'a TsQuery>,
) {
  for item in item_li {
    match item {
      TsQuery::And(nested) => collect_and_term_li(nested, positive, negative),
      TsQuery::Not(inner) => negative.push(inner),
      other => positive.push(other),
    }
  }
}

/// Guard one complete operand, including its combining instruction. A jump
/// preserves the empty accumulator and cannot skip a surrounding disjunction.
fn compile_guarded<'a>(query: &'a TsQuery, combine: EvalOp<'a>, out: &mut Vec<EvalOp<'a>>) {
  let guard = out.len();
  out.push(EvalOp::SkipIfEmpty(0));
  compile_query(query, out);
  out.push(combine);
  out[guard] = EvalOp::SkipIfEmpty(out.len());
}

fn compile_phrase<'a>(item_li: impl Iterator<Item = &'a TsQuery>, out: &mut Vec<EvalOp<'a>>) {
  // Exclude negated terms from the candidate bound until positional recheck.
  let mut count = 0;
  for item in item_li.filter(|item| !contains_not(item)) {
    compile_query(item, out);
    count += 1;
  }
  match count {
    0 => out.push(EvalOp::All),
    1 => {}
    n => out.push(EvalOp::Intersect(n)),
  }
}

/// Compiles one query tree into a postfix program.
///
/// The compiler folds away constructs whose set result is a syntactic superset
/// (`Weighted`, `Phrase`) and keeps a `Not` that needs an exact recheck as the
/// universe, exactly like the previous recursive evaluator.
fn compile_query<'a>(query: &'a TsQuery, out: &mut Vec<EvalOp<'a>>) {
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
      let mut positive_li = Vec::new();
      let mut negative_li = Vec::new();
      collect_and_term_li(item_li, &mut positive_li, &mut negative_li);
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
      // Keep exact terms contiguous so mixed queries also use shard probes.
      positive_li.sort_by_key(|item| query_cost_rank(item));
      let exact = positive_li.partition_point(|item| matches!(item, TsQuery::Lexeme(_)));
      let (first, rest) = positive_li.split_at(exact.max(1));
      for item in first {
        compile_query(item, out);
      }
      if first.len() > 1 {
        out.push(EvalOp::Intersect(first.len()));
      }
      for item in rest {
        compile_guarded(item, EvalOp::Intersect(2), out);
      }
      for inner in negative_li {
        if !inner.needs_recheck() {
          compile_guarded(inner, EvalOp::Difference, out);
        }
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
    TsQuery::Phrase(item_li) => compile_phrase(item_li.iter().map(|(item, _)| item), out),
    TsQuery::PhraseRange { left, right, .. } => {
      compile_phrase([left.as_ref(), right.as_ref()].into_iter(), out)
    }
  }
}

fn query_cost_rank(query: &TsQuery) -> u8 {
  match query {
    TsQuery::Lexeme(_) => 0,
    TsQuery::Weighted { .. } => 1,
    TsQuery::Prefix(_) => 2,
    TsQuery::Phrase(_) | TsQuery::PhraseRange { .. } => 3,
    TsQuery::Or(_) | TsQuery::And(_) | TsQuery::Not(_) => 4,
  }
}
