use quepaxa_io::{Action, Envelope, Input, PersistMode, PersistRecord, Replica};

pub fn ack_all(rep: &mut Replica, acts: Vec<Action>, disk: &mut Vec<PersistRecord>) -> Vec<Action> {
  let mut follow = Vec::new();
  let mut pids = Vec::new();
  for act in acts {
    match act {
      Action::Persist {
        id,
        mode,
        records,
        then,
      } => {
        match mode {
          PersistMode::Append => disk.extend(records),
          PersistMode::Replace => *disk = records,
        }
        for env in then {
          follow.push(Action::Send(env));
        }
        pids.push(id);
      }
      other => follow.push(other),
    }
  }
  for pid in pids {
    let more = rep.step(Input::Persisted(pid)).unwrap();
    if !more.is_empty() {
      follow.extend(ack_all(rep, more, disk));
    }
  }
  follow
}

pub fn all_envelopes(acts: &[Action]) -> Vec<Envelope> {
  let mut out = Vec::new();
  for act in acts {
    match act {
      Action::Send(env) => out.push(env.clone()),
      Action::Persist { then, .. } => out.extend(then.iter().cloned()),
      _ => {}
    }
  }
  out
}
