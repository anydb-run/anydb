//! Canonical textual rendering of sorted-set scores.

/// Formats one score the way the Valkey store renders it.
pub(crate) fn score_text(score: f64) -> String {
  if score == 0.0 {
    String::from("0")
  } else {
    format!("{score}")
  }
}
