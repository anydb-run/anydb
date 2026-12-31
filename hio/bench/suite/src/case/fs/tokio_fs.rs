//! `tokio::fs` implementation of the file scenes.

use tokio::{fs as afs, io as aio};

use crate::rt::tokio_rt::TokioCt;

super::async_fs::async_fs_case!(afs, aio, TokioCt, TokioCt::real, "tokio");
