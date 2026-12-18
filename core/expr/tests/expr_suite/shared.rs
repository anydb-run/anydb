//! Helpers shared by the merged suite and standalone Oracle test targets.

use anydb_base::OwnedDatum;

pub fn text_of(datum: &OwnedDatum) -> &str {
  datum.as_datum().as_text().expect("text result")
}
