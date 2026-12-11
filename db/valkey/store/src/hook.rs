//! Secondary-index hooks running inside one data transaction.
//!
//! A data command stages its container mutations and then hands that same
//! transaction to a [`TxnHook`]. The hook appends the index rows of every
//! affected key before the commit, so the container data and its index become
//! visible at one timestamp. Once the commit succeeds, the hook flushes the
//! pending vector merges of the indexes it reported.
//!
//! A hook is stateless with respect to the keys: the store passes every
//! affected key and the hook reads the post-write state through the open
//! transaction, so one hook instance serves every command of a database.

use core::{future::Future, result::Result as CoreResult};

use anydb_kv::{KvClient, TiKvTxn};

use crate::Error;

/// Secondary-index maintenance of one data transaction.
pub trait TxnHook<B: KvClient + 'static> {
  /// Failure reported by this hook.
  type Error;

  /// Appends the index mutations of `key_li` to `txn`.
  ///
  /// The container mutations are already staged, so every read through `txn`
  /// observes the post-write state. The returned names are the vector indexes
  /// whose pending merges must be flushed after the commit.
  fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    key_li: &'a [&'a [u8]],
  ) -> impl Future<Output = CoreResult<Vec<Box<str>>, Self::Error>> + 'a;

  /// Flushes the pending merges of the indexes returned by [`Self::attach`].
  fn after_commit<'a>(
    &'a self,
    name_li: &'a [Box<str>],
  ) -> impl Future<Output = CoreResult<(), Self::Error>> + 'a;
}

/// Hook of a command that maintains no secondary index.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoHook;

impl<B: KvClient + 'static> TxnHook<B> for NoHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<B>,
    _key_li: &'a [&'a [u8]],
  ) -> CoreResult<Vec<Box<str>>, Error> {
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> CoreResult<(), Error> {
    Ok(())
  }
}
