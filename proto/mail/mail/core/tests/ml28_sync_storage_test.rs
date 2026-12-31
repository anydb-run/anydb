//! Integration tests for ML28: per-folder UIDVALIDITY/UIDNEXT, monotonic mod_seq/create_seq,
//! VANISHED tombstones + pruning, RFC822.SIZE vs storage quota accounting, custom keyword dict,
//! extended message metadata, and RFC 5256 / header-reference email threading.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  AttachmentInput, BLOB_KIND_MAILBOX, CreateAccountReq, CreateFolderReq, Error, FOLDER_ARCHIVE,
  FOLDER_DRAFTS, FOLDER_INBOX, FOLDER_JUNK, FOLDER_SENT, FOLDER_TRASH, INITIAL_MOD_SEQ_FLOOR,
  InboundMessageInput, MAX_CUSTOM_KEYWORDS, MSG_FLAG_FLAGGED, MSG_FLAG_SEEN, MailPlane,
  MoveMessageReq, ParsedInboundReq, RenameFolderReq, SPECIAL_USE_ARCHIVE, SPECIAL_USE_NONE,
  SetMessageFlagsReq, SetMessageKeywordReq, normalize_subject_base, parse_mail_raw,
  parse_thread_headers,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

#[path = "ml28_sync_storage_test/part1.rs"]
mod part1;
#[path = "ml28_sync_storage_test/part2.rs"]
mod part2;
