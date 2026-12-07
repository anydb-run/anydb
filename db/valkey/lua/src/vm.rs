//! Stack-based Lua 5.1 bytecode interpreter.
//!
//! The interpreter is `!Send`, owns no global state and stops on the caller's
//! `AbortToken` or when the per-call instruction budget runs out. Those two
//! bounds implement the Valkey `statement_timeout` contract for `EVAL`.

use core::marker::PhantomData;

use anydb_base::Error as BaseError;
use hio_sync::AbortToken;

use crate::{
  Error, Result,
  value::{LuaTable, LuaValue},
};

/// Registers one chunk frame may own.
pub const MAX_STACK: usize = 256;
/// Constants one chunk may carry.
pub const MAX_CONST: usize = 1024;
/// Default instruction budget of one `EVAL` call.
pub const DEFAULT_INSTR_BUDGET: u32 = 100_000;

/// One bytecode instruction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Instr {
  /// Loads `nil` into a register.
  LoadNil(u32),
  /// Loads a boolean into a register.
  LoadBool(u32, bool),
  /// Loads an integer number into a register.
  LoadInt(u32, i64),
  /// Loads a constant into a register.
  LoadConst(u32, u32),
  /// Copies one register into another.
  Move(u32, u32),
  /// Adds two registers.
  Add(u32, u32, u32),
  /// Subtracts two registers.
  Sub(u32, u32, u32),
  /// Multiplies two registers.
  Mul(u32, u32, u32),
  /// Divides two registers.
  Div(u32, u32, u32),
  /// Writes register equality into a destination register.
  Eq(u32, u32, u32),
  /// Reads a global table field named by a constant.
  GetGlobal(u32, u32),
  /// Writes a register into a global table field named by a constant.
  SetGlobal(u32, u32),
  /// Jumps when a register is falsy.
  JumpIfFalse(u32, u32),
  /// Unconditional jump.
  Jump(u32),
  /// Returns one register.
  Return(u32),
}

/// Compiled chunk executed by [`LuaVm`].
#[derive(Debug, Clone, PartialEq)]
pub struct LuaProto {
  /// Instruction stream.
  pub code: Vec<Instr>,
  /// Constant table; strings serve as global names.
  pub const_li: Vec<LuaValue>,
  /// Register count of one frame.
  pub max_stack: usize,
}

impl LuaProto {
  /// Builds one compiled chunk.
  #[inline]
  #[must_use]
  pub fn new(code: Vec<Instr>, const_li: Vec<LuaValue>, max_stack: usize) -> Self {
    Self {
      code,
      const_li,
      max_stack,
    }
  }
}

/// Single-threaded Lua interpreter.
///
/// The `PhantomData<*mut ()>` marker keeps the VM `!Send`: one script runs on
/// the worker core that owns its session, never on another thread.
pub struct LuaVm {
  global_map: LuaTable,
  stack: Vec<LuaValue>,
  pc: usize,
  budget: u32,
  _not_send: PhantomData<*mut ()>,
}

impl LuaVm {
  /// Builds a VM with the default instruction budget.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::with_budget(DEFAULT_INSTR_BUDGET)
  }

  /// Builds a VM with an explicit instruction budget.
  #[inline]
  #[must_use]
  pub fn with_budget(budget: u32) -> Self {
    Self {
      global_map: LuaTable::new(),
      stack: Vec::new(),
      pc: 0,
      budget,
      _not_send: PhantomData,
    }
  }

  /// Borrows the global table.
  #[inline]
  #[must_use]
  pub const fn global(&self) -> &LuaTable {
    &self.global_map
  }

  /// Writes one global field.
  #[inline]
  pub fn set_global(&mut self, key: &str, value: LuaValue) {
    self.global_map.set(key, value);
  }

  /// Executes one chunk until it returns.
  pub fn execute(&mut self, proto: &LuaProto, abort: &AbortToken) -> Result<LuaValue> {
    if proto.max_stack > MAX_STACK {
      return Err(Error::StackOverflow);
    }
    if proto.const_li.len() > MAX_CONST {
      return Err(Error::Runtime("lua constant table exceeds the limit"));
    }
    if proto.code.is_empty() {
      return Err(Error::Runtime("lua chunk has no instruction"));
    }
    self.stack.clear();
    self.stack.resize(proto.max_stack, LuaValue::Nil);
    self.pc = 0;
    let mut remaining = self.budget;
    while self.pc < proto.code.len() {
      if remaining == 0 {
        return Err(Error::BudgetExhausted);
      }
      remaining -= 1;
      abort
        .check()
        .map_err(|_| Error::Base(BaseError::Canceled))?;
      let instr = *proto
        .code
        .get(self.pc)
        .ok_or(Error::Runtime("pc out of range"))?;
      self.pc += 1;
      match instr {
        Instr::LoadNil(dst) => self.store(proto, dst, LuaValue::Nil)?,
        Instr::LoadBool(dst, raw) => self.store(proto, dst, LuaValue::Bool(raw))?,
        Instr::LoadInt(dst, raw) => self.store(proto, dst, LuaValue::Number(raw as f64))?,
        Instr::LoadConst(dst, kidx) => {
          let value = proto
            .const_li
            .get(kidx as usize)
            .ok_or(Error::Constant(kidx as usize))?
            .clone();
          self.store(proto, dst, value)?;
        }
        Instr::Move(dst, src) => {
          let value = self.load(proto, src)?.clone();
          self.store(proto, dst, value)?;
        }
        Instr::Add(dst, lhs, rhs) => {
          let raw = self.arith(proto, lhs, rhs, |a, b| a + b)?;
          self.store(proto, dst, LuaValue::Number(raw))?;
        }
        Instr::Sub(dst, lhs, rhs) => {
          let raw = self.arith(proto, lhs, rhs, |a, b| a - b)?;
          self.store(proto, dst, LuaValue::Number(raw))?;
        }
        Instr::Mul(dst, lhs, rhs) => {
          let raw = self.arith(proto, lhs, rhs, |a, b| a * b)?;
          self.store(proto, dst, LuaValue::Number(raw))?;
        }
        Instr::Div(dst, lhs, rhs) => {
          let raw = self.arith(proto, lhs, rhs, |a, b| a / b)?;
          self.store(proto, dst, LuaValue::Number(raw))?;
        }
        Instr::Eq(dst, lhs, rhs) => {
          let equal = self.load(proto, lhs)? == self.load(proto, rhs)?;
          self.store(proto, dst, LuaValue::Bool(equal))?;
        }
        Instr::GetGlobal(dst, kidx) => {
          let key = self.const_str(proto, kidx)?;
          let value = self.global_map.get(key).cloned().unwrap_or_default();
          self.store(proto, dst, value)?;
        }
        Instr::SetGlobal(kidx, src) => {
          let key = self.const_str(proto, kidx)?;
          let value = self.load(proto, src)?.clone();
          self.global_map.set(key, value);
        }
        Instr::JumpIfFalse(cond, target) => {
          if !self.load(proto, cond)?.truthy() {
            self.jump(target, proto)?;
          }
        }
        Instr::Jump(target) => self.jump(target, proto)?,
        Instr::Return(src) => return Ok(self.load(proto, src)?.clone()),
      }
    }
    Ok(LuaValue::Nil)
  }

  fn load(&self, proto: &LuaProto, reg: u32) -> Result<&LuaValue> {
    let idx = reg as usize;
    if idx >= proto.max_stack {
      return Err(Error::Register(idx));
    }
    self.stack.get(idx).ok_or(Error::Register(idx))
  }

  fn store(&mut self, proto: &LuaProto, reg: u32, value: LuaValue) -> Result<()> {
    let idx = reg as usize;
    if idx >= proto.max_stack {
      return Err(Error::Register(idx));
    }
    let slot = self.stack.get_mut(idx).ok_or(Error::Register(idx))?;
    *slot = value;
    Ok(())
  }

  fn const_str<'a>(&self, proto: &'a LuaProto, kidx: u32) -> Result<&'a str> {
    let value = proto
      .const_li
      .get(kidx as usize)
      .ok_or(Error::Constant(kidx as usize))?;
    match value {
      LuaValue::Str(raw) => Ok(raw),
      _ => Err(Error::Runtime("global name must be a string")),
    }
  }

  fn arith(
    &self,
    proto: &LuaProto,
    lhs: u32,
    rhs: u32,
    op: impl Fn(f64, f64) -> f64,
  ) -> Result<f64> {
    let lhs = self.load(proto, lhs)?.as_number();
    let rhs = self.load(proto, rhs)?.as_number();
    match (lhs, rhs) {
      (Some(lhs), Some(rhs)) => Ok(op(lhs, rhs)),
      _ => Err(Error::Runtime("arithmetic on a non-number")),
    }
  }

  fn jump(&mut self, target: u32, proto: &LuaProto) -> Result<()> {
    let target = target as usize;
    if target >= proto.code.len() {
      return Err(Error::Runtime("jump target is out of range"));
    }
    self.pc = target;
    Ok(())
  }
}

impl Default for LuaVm {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
