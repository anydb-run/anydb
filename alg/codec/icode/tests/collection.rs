use std::{
  collections::{BTreeMap, BTreeSet},
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  rc::Rc,
};

use icode::{Buffer, Error, decode, encode};
#[cfg(feature = "derive")]
use icode::{Decode, Encode};

#[test]
fn duplicate_in_batch_and_buffer_reuse() {
  type Row<'a> = Option<Box<BTreeMap<&'a str, Rc<u8>>>>;
  let mut buf = Buffer::new();
  let bad = encode(&[Some(vec![("x", 1u8), ("x", 2)]), Some(vec![("y", 3)])]);
  assert_eq!(buf.decode::<[Row<'_>; 2]>(&bad), Err(Error::DuplicateKey));
  drop(bad);

  let good = [
    Some(Box::new(BTreeMap::from([
      ("x", Rc::new(1u8)),
      ("y", Rc::new(2)),
    ]))),
    None,
  ];
  let raw = encode(&good);
  assert_eq!(buf.decode(&raw), Ok(good));

  let raw = encode(&vec![Err::<(), _>(vec![1u8, 1]), Ok(())]);
  assert_eq!(
    decode::<Vec<Result<(), BTreeSet<u8>>>>(&raw),
    Err(Error::DuplicateKey)
  );
}

#[cfg(feature = "derive")]
#[test]
fn key_projection() {
  #[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Encode, Decode)]
  struct Old(u8);

  #[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Encode, Decode)]
  struct New(u8, #[icode(default)] u8);

  #[derive(Debug, PartialEq, Encode, Decode)]
  struct Row(u8, #[icode(default)] BTreeSet<Old>);

  #[derive(Encode)]
  struct Source(u8, BTreeSet<New>);

  let map = BTreeMap::from([(New(1, 2), 111u8), (New(1, 3), 222)]);
  assert_eq!(
    decode::<BTreeMap<Old, u8>>(&encode(&map)),
    Err(Error::DuplicateKey)
  );
  let set = map.into_keys().collect::<BTreeSet<_>>();
  let mut buf = Buffer::new();
  let raw = encode(&(Old(4), set));
  assert_eq!(
    buf.decode::<(Old, BTreeSet<Old>)>(&raw),
    Err(Error::DuplicateKey)
  );

  let raw = encode(&Source(4, BTreeSet::from([New(1, 2), New(1, 3)])));
  assert_eq!(buf.decode::<Row>(&raw), Err(Error::DuplicateKey));
  // A missing column must not inherit the failure from an earlier frame.
  assert_eq!(buf.decode(&encode(&Old(4))), Ok(Row(4, BTreeSet::new())));
  let raw = encode(&Source(4, BTreeSet::from([New(1, 2), New(2, 3)])));
  assert_eq!(
    buf.decode(&raw),
    Ok(Row(4, BTreeSet::from([Old(1), Old(2)])))
  );

  // Buffer reuse: DuplicateKey on Call 1 must not poison empty Vec<Struct> (n == 0) on Call 2.
  let bad_row = encode(&Source(4, BTreeSet::from([New(1, 2), New(1, 3)])));
  assert_eq!(buf.decode::<Row>(&bad_row), Err(Error::DuplicateKey));
  let empty_rows: Vec<Row> = Vec::new();
  assert_eq!(buf.decode(&encode(&empty_rows)), Ok(empty_rows));
}

#[test]
fn vec_vec_str_const_to_dict_chunked_capacity() {
  let mut data: Vec<Vec<String>> = vec![vec!["a".to_owned()]; 128];
  data.push((0..193).map(|i| format!("b{i}")).collect());
  let raw = encode(&data);
  assert_eq!(decode::<Vec<Vec<String>>>(&raw), Ok(data));
}

#[test]
fn two_arm_encode_iter_batches_ok_err_and_ip() {
  let all_ok: Vec<Result<String, Vec<u32>>> = (0..200).map(|i| Ok(format!("ok-{i}"))).collect();
  assert_eq!(decode(&encode(&all_ok)), Ok(all_ok));

  let all_err: Vec<Result<String, Vec<u32>>> = (0..200).map(|i| Err(vec![i, i + 1])).collect();
  assert_eq!(decode(&encode(&all_err)), Ok(all_err));

  let mixed: Vec<Result<String, Vec<u32>>> = (0..300)
    .map(|i| {
      if i % 3 == 0 {
        Ok(format!("v-{}", i % 7))
      } else {
        Err(vec![i as u32, (i * 2) as u32])
      }
    })
    .collect();
  assert_eq!(decode(&encode(&mixed)), Ok(mixed));

  let ips: Vec<IpAddr> = (0..260u16)
    .map(|i| {
      if i % 2 == 0 {
        IpAddr::V4(Ipv4Addr::new(10, 0, (i >> 8) as u8, i as u8))
      } else {
        IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, i))
      }
    })
    .collect();
  assert_eq!(decode(&encode(&ips)), Ok(ips));
}
