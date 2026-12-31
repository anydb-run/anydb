use super::{BASE, Error, HEADER, MAX_SCALE, NEG, Numeric, POWER, Special};

enum Value<'a> {
  Special(Special),
  Finite(Decimal<'a>),
}

struct Decimal<'a> {
  group: &'a [[u8; 2]],
  weight: i32,
  scale: u16,
  negative: bool,
  small: Option<i128>,
}

fn parse<const TRY_SMALL: bool>(raw: &[u8]) -> Result<Value<'_>, Error> {
  let Some((head, body)) = raw.split_first_chunk::<HEADER>() else {
    return Err(Error::Length {
      need: HEADER,
      got: raw.len(),
    });
  };
  // PostgreSQL numeric_recv reads an unsigned count but a signed weight.
  let count = u16::from_be_bytes([head[0], head[1]]);
  let mut weight = i32::from(i16::from_be_bytes([head[2], head[3]]));
  let sign = u16::from_be_bytes([head[4], head[5]]);
  let scale = u16::from_be_bytes([head[6], head[7]]);
  let need = HEADER + count as usize * 2;
  if raw.len() != need {
    return Err(Error::Length {
      need,
      got: raw.len(),
    });
  }
  if i64::from(scale) > MAX_SCALE {
    return Err(Error::Scale(scale.into()));
  }
  if !matches!(sign, 0 | NEG) {
    if count != 0 {
      return Err(Error::Sign);
    }
    return Ok(Value::Special(match sign {
      0xc000 => Special::NaN,
      0xd000 => Special::Infinity,
      0xf000 => Special::NegInfinity,
      _ => return Err(Error::Sign),
    }));
  }
  let (mut group, _) = body.as_chunks::<2>();
  while let Some(([0, 0], tail)) = group.split_last() {
    group = tail;
  }
  // Each leading zero group lowers the position of the first significant digit.
  while let Some(([0, 0], tail)) = group.split_first() {
    group = tail;
    weight -= 1;
  }
  let Some((last, prefix)) = group.split_last() else {
    return Ok(Value::Finite(Decimal {
      group,
      weight: 0,
      scale,
      negative: false,
      small: Some(0),
    }));
  };
  // Only the final nonzero group may need decimal places removed.
  let power = 4 * (weight - prefix.len() as i32) + i32::from(scale);
  if power < -3 {
    return Err(Error::Precision);
  }
  let last = u16::from_be_bytes(*last);
  if last >= BASE {
    return Err(Error::Digit);
  }
  let div = POWER[(-power).max(0) as usize];
  if div != 1 && !last.is_multiple_of(div) {
    return Err(Error::Precision);
  }
  // Text clients only need validated digits, so skip coefficient arithmetic entirely.
  let mut acc = TRY_SMALL.then_some(0_u128);
  for &pair in prefix {
    let digit = u16::from_be_bytes(pair);
    if digit >= BASE {
      return Err(Error::Digit);
    }
    acc = acc.and_then(|v| v.checked_mul(BASE.into())?.checked_add(digit.into()));
  }
  let mag = acc.and_then(|v| {
    let coef = v
      .checked_mul((BASE / div).into())?
      .checked_add((last / div).into())?;
    if power > 0 {
      coef.checked_mul(10_u128.checked_pow(power as u32)?)
    } else {
      Some(coef)
    }
  });
  let negative = sign == NEG;
  let small = mag.and_then(|mag| {
    if negative && mag == i128::MIN.unsigned_abs() {
      return Some(i128::MIN);
    }
    let coef = i128::try_from(mag).ok()?;
    Some(if negative { -coef } else { coef })
  });
  Ok(Value::Finite(Decimal {
    group,
    weight,
    scale,
    negative,
    small,
  }))
}

impl Value<'_> {
  fn charge(&self, remaining: &mut usize) -> Result<usize, Error> {
    let len = match self {
      Self::Special(value) => special_text(*value).len(),
      Self::Finite(decimal) => decimal.text_len(),
    };
    *remaining = remaining.checked_sub(len).ok_or(Error::TextLimit(len))?;
    Ok(len)
  }
}

pub(super) fn read(raw: &[u8], remaining: Option<&mut usize>) -> Result<Numeric, Error> {
  let parsed = parse::<true>(raw)?;
  if let Some(bytes) = remaining {
    parsed.charge(bytes)?;
  }
  match parsed {
    Value::Special(value) => Ok(Numeric::Special(value)),
    Value::Finite(decimal) => {
      if let Some(coef) = decimal.small {
        return Ok(Numeric::Small(coef, decimal.scale as i16));
      }
      let mut buf = String::with_capacity(decimal.text_len());
      decimal.write_text(&mut buf);
      Ok(Numeric::Decimal(buf))
    }
  }
}

fn special_text(value: Special) -> &'static str {
  match value {
    Special::NaN => "NaN",
    Special::Infinity => "Infinity",
    Special::NegInfinity => "-Infinity",
  }
}

pub(super) fn read_text(raw: &[u8], buf: &mut String, remaining: &mut usize) -> Result<(), Error> {
  let parsed = parse::<false>(raw)?;
  let len = parsed.charge(remaining)?;
  buf.clear();
  buf.reserve_exact(len);
  match parsed {
    Value::Special(value) => buf.push_str(special_text(value)),
    Value::Finite(decimal) => decimal.write_text(buf),
  }
  debug_assert_eq!(buf.len(), len);
  Ok(())
}

impl Decimal<'_> {
  fn text_len(&self) -> usize {
    let integer = match self.group.first() {
      Some(&first) if self.weight >= 0 => {
        self.weight as usize * 4 + u16::from_be_bytes(first).ilog10() as usize + 1
      }
      _ => 1,
    };
    integer + usize::from(self.negative) + usize::from(self.scale > 0) + usize::from(self.scale)
  }

  fn write_text(&self, buf: &mut String) {
    let Self {
      group,
      weight,
      scale,
      negative,
      ..
    } = *self;
    if negative {
      buf.push('-');
    }
    let mut started = false;
    let end = -(i32::from(scale) + 3) / 4;
    for pos in (end..=weight.max(0)).rev() {
      if pos == -1 {
        buf.push('.');
      }
      let digit = group
        .get((weight - pos) as usize)
        .copied()
        .map_or(0, u16::from_be_bytes);
      for (i, div) in POWER.iter().rev().enumerate() {
        if pos < 0 && (-pos - 1) * 4 + i as i32 >= i32::from(scale) {
          break;
        }
        let byte = (digit / div % 10) as u8;
        started |= byte != 0 || (pos == 0 && i == 3);
        if started {
          buf.push(char::from(b'0' + byte));
        }
      }
    }
  }
}
