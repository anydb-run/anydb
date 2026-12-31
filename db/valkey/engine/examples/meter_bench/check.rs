//! Reply verification shared by the metering benchmark and its tests.
//!
//! Every expected reply is matched against a frame decoded from the actual
//! output buffer. The verified count therefore reflects successful replies
//! rather than constructed requests.

use anydb_valkey_proto::{RespDecoder, RespFrame};

/// Expected shape and value of one command reply.
#[derive(Debug)]
pub(crate) enum Expect {
  /// Simple `+OK` status used by writes.
  Ok,
  /// Bulk string carrying an exact value.
  Bulk(Vec<u8>),
  /// Array of bulk strings carrying exact values.
  BulkArray(Vec<Vec<u8>>),
}

fn check_frame(frame: &RespFrame<'_>, expect: &Expect) -> Result<(), String> {
  if let RespFrame::Error(raw) | RespFrame::BlobError(raw) = frame {
    return Err(format!("error reply: {}", String::from_utf8_lossy(raw)));
  }
  match expect {
    Expect::Ok => match frame {
      RespFrame::Simple(raw) if *raw == b"OK" => Ok(()),
      _ => Err(format!("expected OK status, got {frame:?}")),
    },
    Expect::Bulk(value) => match frame {
      RespFrame::Bulk(Some(raw)) if *raw == value.as_slice() => Ok(()),
      RespFrame::Bulk(None) => Err(format!(
        "expected bulk value {}, got null bulk",
        String::from_utf8_lossy(value)
      )),
      _ => Err(format!(
        "expected bulk value {}, got {frame:?}",
        String::from_utf8_lossy(value)
      )),
    },
    Expect::BulkArray(values) => match frame {
      RespFrame::Array(Some(items)) => {
        if items.len() != values.len() {
          return Err(format!(
            "expected {} array items, got {}",
            values.len(),
            items.len()
          ));
        }
        for (index, (item, value)) in items.iter().zip(values.iter()).enumerate() {
          match item {
            RespFrame::Bulk(Some(raw)) if *raw == value.as_slice() => {}
            RespFrame::Bulk(None) => {
              return Err(format!(
                "expected item {index} to be bulk value {}, got null bulk",
                String::from_utf8_lossy(value)
              ));
            }
            _ => {
              return Err(format!(
                "expected item {index} to be bulk value {}, got {item:?}",
                String::from_utf8_lossy(value)
              ));
            }
          }
        }
        Ok(())
      }
      _ => Err(format!(
        "expected array of {} bulk items, got {frame:?}",
        values.len()
      )),
    },
  }
}

/// Decodes every reply frame and verifies count, type and key value.
///
/// Returns the number of replies that matched the expectation. Any anomaly
/// rejects the whole batch with the scenario, repetition, stage and command
/// position that produced it.
pub(crate) fn check_replies(
  scenario: &str,
  rep: usize,
  stage: &str,
  cmd_base: usize,
  expected: &[Expect],
  out: &[u8],
) -> Result<u64, String> {
  let mut decoder = RespDecoder::new(out);
  let mut ok_cnt = 0_u64;
  let mut index = 0_usize;
  loop {
    let frame = match decoder.next_frame() {
      Ok(Some(frame)) => frame,
      Ok(None) => break,
      Err(err) => {
        return Err(format!(
          "scenario={scenario} rep={rep} stage={stage} cmd={}: reply decode failed: {err}",
          cmd_base + index
        ));
      }
    };
    let Some(expect) = expected.get(index) else {
      return Err(format!(
        "scenario={scenario} rep={rep} stage={stage} cmd={}: unexpected extra reply",
        cmd_base + index
      ));
    };
    if let Err(reason) = check_frame(&frame, expect) {
      return Err(format!(
        "scenario={scenario} rep={rep} stage={stage} cmd={}: {reason}",
        cmd_base + index
      ));
    }
    ok_cnt = ok_cnt.saturating_add(1);
    index += 1;
  }
  if index != expected.len() {
    return Err(format!(
      "scenario={scenario} rep={rep} stage={stage} cmd={}: missing reply, received {index} of {}",
      cmd_base + index,
      expected.len()
    ));
  }
  Ok(ok_cnt)
}
