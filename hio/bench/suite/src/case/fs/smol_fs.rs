//! `smol::fs` implementation of the file scenes.
//!
//! `smol::fs` runs the blocking file calls on the blocking pool of the smol
//! ecosystem, so the rows show the cost of that dispatch on top of the same
//! page-cache path as the other buffered seats.

use smol::{fs as afs, io as aio};

use crate::rt::smol_rt::SmolRt;

super::async_fs::async_fs_case!(afs, aio, SmolRt, SmolRt::new, "smol");
