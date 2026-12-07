//! Internal runtime values.
//!
//! Host-facing [`crate::LuaValue`] stays a plain owned snapshot. Scripts run on
//! this richer model where tables, functions and upvalues share identity
//! through `Rc`, which also keeps the whole runtime `!Send`.

use core::{
  cell::RefCell,
  fmt::Write,
  hash::{Hash, Hasher},
};
use std::rc::Rc;

use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result,
  builtin::Native,
  proto::{LuaProto, MAX_STACK},
  value::{LuaTable, LuaValue},
};

/// Shared reference to one table.
pub type TableRef = Rc<RefCell<Table>>;
/// Shared reference to one captured local.
pub type UpCell = Rc<RefCell<Value>>;

/// One value held by a script.
#[derive(Debug, Clone, Default)]
pub enum Value {
  /// Lua `nil`.
  #[default]
  Nil,
  /// Lua boolean.
  Bool(bool),
  /// Lua number.
  Number(f64),
  /// Lua string.
  Str(Rc<str>),
  /// Lua table.
  Table(TableRef),
  /// Lua closure.
  Func(Rc<Closure>),
  /// Native builtin.
  Native(Native),
  /// Coroutine handle.
  Thread(Rc<RefCell<Thread>>),
}

impl Value {
  /// Lua truthiness.
  #[inline]
  #[must_use]
  pub fn truthy(&self) -> bool {
    !matches!(self, Self::Nil | Self::Bool(false))
  }

  /// Lua type name.
  #[inline]
  #[must_use]
  pub const fn type_name(&self) -> &'static str {
    match self {
      Self::Nil => "nil",
      Self::Bool(_) => "boolean",
      Self::Number(_) => "number",
      Self::Str(_) => "string",
      Self::Table(_) => "table",
      Self::Func(_) | Self::Native(_) => "function",
      Self::Thread(_) => "thread",
    }
  }

  /// Numeric projection, including numeric strings.
  #[must_use]
  pub fn to_number(&self) -> Option<f64> {
    match self {
      Self::Number(raw) => Some(*raw),
      Self::Str(raw) => {
        let text = raw.trim();
        if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
          return u64::from_str_radix(hex, 16).ok().map(|raw| raw as f64);
        }
        text.parse::<f64>().ok()
      }
      Self::Nil
      | Self::Bool(_)
      | Self::Table(_)
      | Self::Func(_)
      | Self::Native(_)
      | Self::Thread(_) => None,
    }
  }

  /// Text projection used by concatenation and diagnostics.
  #[must_use]
  pub fn to_text(&self) -> Option<String> {
    match self {
      Self::Str(raw) => Some(raw.to_string()),
      Self::Number(raw) => Some(number_text(*raw)),
      Self::Nil
      | Self::Bool(_)
      | Self::Table(_)
      | Self::Func(_)
      | Self::Native(_)
      | Self::Thread(_) => None,
    }
  }

  /// Raw equality without metamethods.
  #[must_use]
  pub fn raw_eq(&self, other: &Self) -> bool {
    match (self, other) {
      (Self::Nil, Self::Nil) => true,
      (Self::Bool(a), Self::Bool(b)) => a == b,
      (Self::Number(a), Self::Number(b)) => a == b,
      (Self::Str(a), Self::Str(b)) => a == b,
      (Self::Table(a), Self::Table(b)) => Rc::ptr_eq(a, b),
      (Self::Func(a), Self::Func(b)) => Rc::ptr_eq(a, b),
      (Self::Native(a), Self::Native(b)) => a == b,
      (Self::Thread(a), Self::Thread(b)) => Rc::ptr_eq(a, b),
      _ => false,
    }
  }

  /// Converts one host value into the runtime model.
  #[must_use]
  pub fn from_public(raw: &LuaValue) -> Self {
    match raw {
      LuaValue::Nil => Self::Nil,
      LuaValue::Bool(item) => Self::Bool(*item),
      LuaValue::Number(item) => Self::Number(*item),
      LuaValue::Str(item) => Self::Str(Rc::from(&**item)),
      LuaValue::Table(table) => {
        let shared = Table::new_shared();
        for (key, value) in table.entry_li() {
          let key = Key::Str(Rc::from(key));
          shared.borrow_mut().raw_set(key, Self::from_public(value));
        }
        Self::Table(shared)
      }
    }
  }

  /// Snapshots one runtime value into the host model.
  #[must_use]
  pub fn to_public(&self) -> LuaValue {
    self.to_public_depth(0)
  }

  fn to_public_depth(&self, depth: u32) -> LuaValue {
    if depth > 64 {
      return LuaValue::Nil;
    }
    match self {
      Self::Nil => LuaValue::Nil,
      Self::Bool(item) => LuaValue::Bool(*item),
      Self::Number(item) => LuaValue::Number(*item),
      Self::Str(item) => LuaValue::Str(Box::from(&**item)),
      Self::Table(table) => {
        let mut host = LuaTable::new();
        let table = table.borrow();
        for (key, value) in table.entry_li() {
          let Some(name) = key.host_name() else {
            continue;
          };
          host.set(&name, value.to_public_depth(depth + 1));
        }
        LuaValue::Table(Box::new(host))
      }
      Self::Func(_) | Self::Native(_) | Self::Thread(_) => LuaValue::Nil,
    }
  }
}

/// Formats a Lua number the way `tostring` does.
#[must_use]
pub fn number_text(raw: f64) -> String {
  if raw.is_nan() {
    return "nan".to_owned();
  }
  if raw.is_infinite() {
    return if raw.is_sign_negative() {
      "-inf".to_owned()
    } else {
      "inf".to_owned()
    };
  }
  if raw.fract() == 0.0 && raw.abs() < 1e15 {
    let mut out = String::new();
    let _ = write!(out, "{}", raw as i64);
    return out;
  }
  let mut out = String::new();
  let _ = write!(out, "{raw}");
  out
}

/// Table keys with Lua equality semantics.
#[derive(Debug, Clone)]
pub enum Key {
  /// Boolean key.
  Bool(bool),
  /// Numeric key in canonical bit form.
  Number(u64),
  /// String key.
  Str(Rc<str>),
  /// Table identity key.
  Table(TableRef),
  /// Closure identity key.
  Func(Rc<Closure>),
  /// Coroutine identity key.
  Thread(Rc<RefCell<Thread>>),
  /// Builtin identity key.
  Native(Native),
}

impl Key {
  /// Builds a key from a value; `nil` and NaN are invalid keys.
  pub fn from_value(value: &Value) -> Option<Self> {
    match value {
      Value::Nil => None,
      Value::Bool(item) => Some(Self::Bool(*item)),
      Value::Number(item) => {
        if item.is_nan() {
          None
        } else if *item == 0.0 {
          Some(Self::Number(0))
        } else {
          Some(Self::Number(item.to_bits()))
        }
      }
      Value::Str(item) => Some(Self::Str(Rc::clone(item))),
      Value::Table(item) => Some(Self::Table(Rc::clone(item))),
      Value::Func(item) => Some(Self::Func(Rc::clone(item))),
      Value::Native(item) => Some(Self::Native(*item)),
      Value::Thread(item) => Some(Self::Thread(Rc::clone(item))),
    }
  }

  /// Name used when a numeric or string key is projected to the host table.
  #[must_use]
  pub fn host_name(&self) -> Option<String> {
    match self {
      Self::Bool(item) => Some(item.to_string()),
      Self::Number(bits) => Some(number_text(f64::from_bits(*bits))),
      Self::Str(item) => Some(item.to_string()),
      Self::Table(_) | Self::Func(_) | Self::Thread(_) | Self::Native(_) => None,
    }
  }

  /// Key back as a runtime value.
  #[must_use]
  pub fn to_value(&self) -> Value {
    match self {
      Self::Bool(item) => Value::Bool(*item),
      Self::Number(bits) => Value::Number(f64::from_bits(*bits)),
      Self::Str(item) => Value::Str(Rc::clone(item)),
      Self::Table(item) => Value::Table(Rc::clone(item)),
      Self::Func(item) => Value::Func(Rc::clone(item)),
      Self::Thread(item) => Value::Thread(Rc::clone(item)),
      Self::Native(item) => Value::Native(*item),
    }
  }
}

impl PartialEq for Key {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      (Self::Bool(a), Self::Bool(b)) => a == b,
      (Self::Number(a), Self::Number(b)) => a == b,
      (Self::Str(a), Self::Str(b)) => a == b,
      (Self::Table(a), Self::Table(b)) => Rc::ptr_eq(a, b),
      (Self::Func(a), Self::Func(b)) => Rc::ptr_eq(a, b),
      (Self::Thread(a), Self::Thread(b)) => Rc::ptr_eq(a, b),
      (Self::Native(a), Self::Native(b)) => a == b,
      _ => false,
    }
  }
}

impl Eq for Key {}

impl Hash for Key {
  fn hash<H: Hasher>(&self, state: &mut H) {
    match self {
      Self::Bool(item) => {
        0u8.hash(state);
        item.hash(state);
      }
      Self::Number(bits) => {
        1u8.hash(state);
        bits.hash(state);
      }
      Self::Str(item) => {
        2u8.hash(state);
        item.hash(state);
      }
      Self::Table(item) => {
        3u8.hash(state);
        (Rc::as_ptr(item) as usize).hash(state);
      }
      Self::Func(item) => {
        4u8.hash(state);
        (Rc::as_ptr(item) as usize).hash(state);
      }
      Self::Thread(item) => {
        5u8.hash(state);
        (Rc::as_ptr(item) as usize).hash(state);
      }
      Self::Native(item) => {
        6u8.hash(state);
        item.hash(state);
      }
    }
  }
}

/// One Lua table.
#[derive(Debug, Default)]
pub struct Table {
  entry: HashMap<Key, Value>,
  meta: Option<TableRef>,
}

impl Table {
  /// Builds a shared empty table.
  #[must_use]
  pub fn new_shared() -> TableRef {
    Rc::new(RefCell::new(Self {
      entry: HashMap::new(),
      meta: None,
    }))
  }

  /// Reads one raw field.
  #[must_use]
  pub fn raw_get(&self, key: &Key) -> Value {
    self.entry.get(key).cloned().unwrap_or_default()
  }

  /// Writes one raw field; a `nil` value removes the key.
  pub fn raw_set(&mut self, key: Key, value: Value) {
    if matches!(value, Value::Nil) {
      self.entry.remove(&key);
    } else {
      self.entry.insert(key, value);
    }
  }

  /// Iterates live entries.
  pub fn entry_li(&self) -> impl Iterator<Item = (&Key, &Value)> {
    self.entry.iter()
  }

  /// Border length of the array part.
  #[must_use]
  pub fn length(&self) -> u32 {
    let mut len = 0u32;
    loop {
      let key = Key::Number((f64::from(len + 1)).to_bits());
      if matches!(self.entry.get(&key), Some(Value::Nil) | None) {
        break;
      }
      len += 1;
      if len > 1_000_000 {
        break;
      }
    }
    len
  }

  /// Metatable attached to this table.
  #[must_use]
  pub fn meta(&self) -> Option<TableRef> {
    self.meta.clone()
  }

  /// Replaces the metatable.
  pub fn set_meta(&mut self, meta: Option<TableRef>) {
    self.meta = meta;
  }

  /// Keys in deterministic order for `next`.
  #[must_use]
  pub fn key_li(&self) -> Vec<Value> {
    let mut key_li: Vec<Key> = self.entry.keys().cloned().collect();
    key_li.sort_by_key(key_rank);
    key_li.iter().map(Key::to_value).collect()
  }
}

fn key_rank(key: &Key) -> (u8, String) {
  match key {
    Key::Bool(item) => (0, item.to_string()),
    Key::Number(bits) => (1, number_text(f64::from_bits(*bits))),
    Key::Str(item) => (2, item.to_string()),
    Key::Table(item) => (3, format!("table:{:x}", Rc::as_ptr(item) as usize)),
    Key::Func(item) => (4, format!("func:{:x}", Rc::as_ptr(item) as usize)),
    Key::Thread(item) => (5, format!("thread:{:x}", Rc::as_ptr(item) as usize)),
    Key::Native(item) => (6, format!("{item:?}")),
  }
}

/// One lexical closure.
#[derive(Debug)]
pub struct Closure {
  /// Function prototype.
  pub proto: Rc<LuaProto>,
  /// Captured upvalues.
  pub up_li: Vec<UpCell>,
}

/// Result routing of one frame return.
#[derive(Debug, Clone, Copy)]
pub enum RetTarget {
  /// Writes results into a caller register window.
  Register {
    /// First destination register.
    dst: u32,
    /// One, none or a dynamic count.
    cnt: u32,
  },
  /// Writes results into a nested synchronous call capture slot.
  Capture(usize),
}

/// One active call frame.
#[derive(Debug)]
pub struct Frame {
  /// Executed prototype.
  pub proto: Rc<LuaProto>,
  /// Register bank.
  pub stack: Vec<Value>,
  /// Program counter.
  pub pc: usize,
  /// Where the results go.
  pub ret: RetTarget,
  /// Captured varargs.
  pub var_arg_li: Vec<Value>,
  /// Closure upvalues.
  pub up_li: Vec<UpCell>,
  /// Open captured registers.
  pub open_up_li: Vec<Option<UpCell>>,
}

impl Frame {
  /// Builds a frame for one call.
  pub fn new(
    proto: Rc<LuaProto>,
    arg_li: Vec<Value>,
    up_li: Vec<UpCell>,
    ret: RetTarget,
  ) -> Result<Self> {
    if proto.max_stack > MAX_STACK {
      return Err(Error::StackOverflow);
    }
    let mut stack = vec![Value::Nil; proto.max_stack];
    let param_cnt = proto.param_cnt;
    let mut source = arg_li.into_iter();
    for slot in stack.iter_mut().take(param_cnt) {
      *slot = source.next().unwrap_or_default();
    }
    let var_arg_li = if proto.is_vararg {
      source.collect()
    } else {
      Vec::new()
    };
    let open_up_li = vec![None; proto.max_stack];
    Ok(Self {
      proto,
      stack,
      pc: 0,
      ret,
      var_arg_li,
      up_li,
      open_up_li,
    })
  }

  /// Reads one register.
  pub fn reg(&self, reg: u32) -> Result<Value> {
    let idx = reg as usize;
    if let Some(Some(cell)) = self.open_up_li.get(idx) {
      return Ok(cell.borrow().clone());
    }
    self.stack.get(idx).cloned().ok_or(Error::Register(idx))
  }

  /// Writes one register.
  pub fn set_reg(&mut self, reg: u32, value: Value) -> Result<()> {
    let idx = reg as usize;
    if let Some(Some(cell)) = self.open_up_li.get(idx) {
      *cell.borrow_mut() = value.clone();
    }
    let slot = self.stack.get_mut(idx).ok_or(Error::Register(idx))?;
    *slot = value;
    Ok(())
  }

  /// Ensures a register exists and writes it.
  pub fn set_reg_grow(&mut self, reg: u32, value: Value) -> Result<()> {
    let idx = reg as usize;
    if idx >= self.stack.len() {
      if idx >= MAX_STACK {
        return Err(Error::StackOverflow);
      }
      self.stack.resize(idx + 1, Value::Nil);
      self.open_up_li.resize(idx + 1, None);
    }
    self.set_reg(reg, value)
  }

  /// Captures one register as an upvalue cell.
  pub fn capture(&mut self, reg: u32) -> Result<UpCell> {
    let idx = reg as usize;
    if let Some(Some(cell)) = self.open_up_li.get(idx) {
      return Ok(Rc::clone(cell));
    }
    if idx >= self.stack.len() {
      return Err(Error::Register(idx));
    }
    let cell = Rc::new(RefCell::new(self.stack[idx].clone()));
    let Some(slot) = self.open_up_li.get_mut(idx) else {
      return Err(Error::Register(idx));
    };
    *slot = Some(Rc::clone(&cell));
    Ok(cell)
  }

  /// Closes every open upvalue at or above a register.
  pub fn close(&mut self, from: u32) {
    let start = from as usize;
    for slot in self.open_up_li.iter_mut().skip(start) {
      *slot = None;
    }
  }
}

/// Coroutine lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadStatus {
  /// Ready or currently driving.
  Suspended,
  /// Running right now.
  Running,
  /// Finished normally or by error.
  Dead,
}

/// Pending resume destination after a yield.
#[derive(Debug, Clone, Copy)]
pub struct ResumeSlot {
  /// Frame index that executed the yield.
  pub frame: usize,
  /// Destination register.
  pub dst: u32,
  /// Result count operand.
  pub cnt: u32,
}

/// One coroutine or the main execution thread.
#[derive(Debug)]
pub struct Thread {
  /// Call frames, outermost first.
  pub frame_li: Vec<Frame>,
  /// Lifecycle state.
  pub status: ThreadStatus,
  /// Values passed to `resume`.
  pub yield_li: Vec<Value>,
  /// Values produced by a finished thread.
  pub ret_li: Vec<Value>,
  /// Pending yield resume slot.
  pub resume: Option<ResumeSlot>,
  /// Dynamic result count of the last multi-producing instruction.
  pub multi_cnt: u32,
  /// Capture slots used by synchronous nested calls.
  pub capture_li: Vec<Vec<Value>>,
  /// Coroutine entry function.
  pub entry: Option<Value>,
}

impl Thread {
  /// Builds the main thread for one chunk.
  #[must_use]
  pub fn main(proto: Rc<LuaProto>) -> Self {
    Self {
      frame_li: Vec::new(),
      status: ThreadStatus::Running,
      yield_li: Vec::new(),
      ret_li: Vec::new(),
      resume: None,
      multi_cnt: 0,
      capture_li: Vec::new(),
      entry: None,
    }
    .with_root(proto)
  }

  /// Builds a suspended coroutine around one entry function.
  #[must_use]
  pub fn suspended(entry: Value) -> Self {
    Self {
      frame_li: Vec::new(),
      status: ThreadStatus::Suspended,
      yield_li: Vec::new(),
      ret_li: Vec::new(),
      resume: None,
      multi_cnt: 0,
      capture_li: Vec::new(),
      entry: Some(entry),
    }
  }

  fn with_root(mut self, proto: Rc<LuaProto>) -> Self {
    if let Ok(frame) = Frame::new(
      proto,
      Vec::new(),
      Vec::new(),
      RetTarget::Register { dst: 0, cnt: 1 },
    ) {
      self.frame_li.push(frame);
    }
    self
  }
}
