//! No-IO RFC 7208 SPF step-driven state machine (`verify` feature).

mod parse;

use std::{mem, net::IpAddr};

use parse::{
  Mechanism, Qualifier, SpfRecord, expand_macro, ip_match_addr, ip_match_v4, ip_match_v6,
  is_spf_txt, parse_spf_record,
};

/// Maximum DNS-querying mechanism/modifier evaluations per RFC 7208 §4.6.4.
pub const SPF_MAX_DNS_LOOKUP: u8 = 10;
/// Maximum void DNS lookups (NXDOMAIN / empty answer) per RFC 7208 §4.6.4.
pub const SPF_MAX_VOID_LOOKUP: u8 = 2;
/// Maximum MX exchange host lookups per `mx` mechanism (RFC 7208 §4.6.4).
const SPF_MAX_MX_HOST: usize = 10;

/// Final SPF evaluation outcome (RFC 7208 §2.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpfOutcome {
  Pass,
  Fail,
  SoftFail,
  Neutral,
  None,
  TempError,
  PermError,
}

/// DNS query type requested by the SPF state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpfQueryKind {
  Txt,
  A,
  Aaaa,
  Mx,
}

/// DNS answer fed back into `SpfEval::feed_dns`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpfDnsAnswer {
  Txt(Vec<String>),
  AddrList(Vec<IpAddr>),
  MxList(Vec<String>),
  NotFound,
  TempError,
}

/// Next step returned by `SpfEval::step`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpfStep {
  NeedDns { qtype: SpfQueryKind, name: String },
  Done(SpfOutcome),
}

struct Frame {
  domain: String,
  record: SpfRecord,
  idx: usize,
  /// `Some(qual)` if pushed by `include:`; `None` for root or `redirect=`.
  include_qual: Option<Qualifier>,
}

enum Pending {
  InitialTxt,
  IncludeTxt {
    qual: Qualifier,
    domain: String,
  },
  RedirectTxt {
    domain: String,
  },
  Addr {
    qual: Qualifier,
    v4_prefix: u8,
    v6_prefix: u8,
  },
  MxList {
    qual: Qualifier,
    v4_prefix: u8,
    v6_prefix: u8,
  },
  MxAddr {
    qual: Qualifier,
    v4_prefix: u8,
    v6_prefix: u8,
    host_li: Vec<String>,
    host_idx: usize,
  },
  Exists {
    qual: Qualifier,
  },
}

enum EvalState {
  NeedDns {
    qtype: SpfQueryKind,
    name: String,
    pending: Pending,
  },
  Ready,
  Done(SpfOutcome),
}

/// No-IO step-driven SPF evaluator enforcing RFC 7208 lookup limits.
pub struct SpfEval {
  ip: IpAddr,
  helo: String,
  sender: String,
  dns_lookup_count: u8,
  void_lookup_count: u8,
  stack: Vec<Frame>,
  state: EvalState,
}

impl SpfEval {
  /// Creates a new SPF evaluator for client `ip` and target `domain`.
  pub fn new(ip: IpAddr, domain: impl Into<String>) -> Self {
    let domain = domain.into();
    Self {
      ip,
      helo: domain.clone(),
      sender: String::new(),
      dns_lookup_count: 0,
      void_lookup_count: 0,
      stack: Vec::new(),
      state: EvalState::NeedDns {
        qtype: SpfQueryKind::Txt,
        name: domain,
        pending: Pending::InitialTxt,
      },
    }
  }

  /// Sets optional HELO identity used for `%{h}` macro expansion.
  pub fn with_helo(mut self, helo: impl Into<String>) -> Self {
    self.helo = helo.into();
    self
  }

  /// Sets optional MAIL FROM sender used for `%{s}` and `%{l}` macro expansion.
  pub fn with_sender(mut self, sender: impl Into<String>) -> Self {
    self.sender = sender.into();
    self
  }

  /// Advances the state machine until a DNS lookup is required or evaluation completes.
  pub fn step(&mut self) -> SpfStep {
    loop {
      match &self.state {
        EvalState::NeedDns { qtype, name, .. } => {
          return SpfStep::NeedDns {
            qtype: *qtype,
            name: name.clone(),
          };
        }
        EvalState::Done(outcome) => return SpfStep::Done(*outcome),
        EvalState::Ready => self.advance(),
      }
    }
  }

  /// Supplies the DNS answer corresponding to the latest `SpfStep::NeedDns`.
  pub fn feed_dns(&mut self, answer: SpfDnsAnswer) {
    let prev = mem::replace(&mut self.state, EvalState::Ready);
    let EvalState::NeedDns { name, pending, .. } = prev else {
      self.state = prev;
      return;
    };

    match pending {
      Pending::InitialTxt => self.handle_txt_record(answer, name, None, false),
      Pending::IncludeTxt { qual, domain } => {
        self.handle_txt_record(answer, domain, Some(qual), true);
      }
      Pending::RedirectTxt { domain } => {
        self.handle_txt_record(answer, domain, None, true);
      }
      Pending::Addr {
        qual,
        v4_prefix,
        v6_prefix,
      } => self.handle_addr_answer(answer, qual, v4_prefix, v6_prefix, None),
      Pending::MxList {
        qual,
        v4_prefix,
        v6_prefix,
      } => self.handle_mx_list(answer, qual, v4_prefix, v6_prefix),
      Pending::MxAddr {
        qual,
        v4_prefix,
        v6_prefix,
        host_li,
        host_idx,
      } => {
        let next = if host_idx + 1 < host_li.len() {
          Some((host_li, host_idx + 1))
        } else {
          None
        };
        self.handle_addr_answer(answer, qual, v4_prefix, v6_prefix, next);
      }
      Pending::Exists { qual } => self.handle_exists_answer(answer, qual),
    }
  }

  fn addr_query_kind(&self) -> SpfQueryKind {
    match self.ip {
      IpAddr::V4(_) => SpfQueryKind::A,
      IpAddr::V6(_) => SpfQueryKind::Aaaa,
    }
  }

  fn consume_dns_lookup(&mut self) -> bool {
    if self.dns_lookup_count >= SPF_MAX_DNS_LOOKUP {
      self.state = EvalState::Done(SpfOutcome::PermError);
      return false;
    }
    self.dns_lookup_count += 1;
    true
  }

  fn record_void_lookup(&mut self) -> bool {
    if self.void_lookup_count >= SPF_MAX_VOID_LOOKUP {
      self.state = EvalState::Done(SpfOutcome::PermError);
      return false;
    }
    self.void_lookup_count += 1;
    true
  }

  fn handle_txt_record(
    &mut self,
    answer: SpfDnsAnswer,
    domain: String,
    include_qual: Option<Qualifier>,
    missing_is_perm_err: bool,
  ) {
    let txt_li = match answer {
      SpfDnsAnswer::Txt(list) => list,
      SpfDnsAnswer::NotFound => {
        let outcome = if missing_is_perm_err {
          SpfOutcome::PermError
        } else {
          SpfOutcome::None
        };
        self.state = EvalState::Done(outcome);
        return;
      }
      SpfDnsAnswer::TempError => {
        self.state = EvalState::Done(SpfOutcome::TempError);
        return;
      }
      _ => {
        self.state = EvalState::Done(SpfOutcome::PermError);
        return;
      }
    };

    let mut spf_iter = txt_li.iter().filter(|t| is_spf_txt(t));
    let Some(first) = spf_iter.next() else {
      let outcome = if missing_is_perm_err {
        SpfOutcome::PermError
      } else {
        SpfOutcome::None
      };
      self.state = EvalState::Done(outcome);
      return;
    };
    if spf_iter.next().is_some() {
      self.state = EvalState::Done(SpfOutcome::PermError);
      return;
    }

    match parse_spf_record(first) {
      Ok(record) => {
        self.stack.push(Frame {
          domain,
          record,
          idx: 0,
          include_qual,
        });
        self.state = EvalState::Ready;
      }
      Err(_) => {
        self.state = EvalState::Done(SpfOutcome::PermError);
      }
    }
  }

  fn handle_addr_answer(
    &mut self,
    answer: SpfDnsAnswer,
    qual: Qualifier,
    v4_prefix: u8,
    v6_prefix: u8,
    next_mx: Option<(Vec<String>, usize)>,
  ) {
    match answer {
      SpfDnsAnswer::AddrList(addr_li) => {
        if addr_li.is_empty() && !self.record_void_lookup() {
          return;
        }
        if addr_li
          .iter()
          .any(|&addr| ip_match_addr(self.ip, addr, v4_prefix, v6_prefix))
        {
          self.finish_match(qual);
          return;
        }
      }
      SpfDnsAnswer::NotFound => {
        if !self.record_void_lookup() {
          return;
        }
      }
      SpfDnsAnswer::TempError => {
        self.state = EvalState::Done(SpfOutcome::TempError);
        return;
      }
      _ => {
        self.state = EvalState::Done(SpfOutcome::PermError);
        return;
      }
    }

    if let Some((host_li, host_idx)) = next_mx {
      let next_name = host_li[host_idx].clone();
      self.state = EvalState::NeedDns {
        qtype: self.addr_query_kind(),
        name: next_name,
        pending: Pending::MxAddr {
          qual,
          v4_prefix,
          v6_prefix,
          host_li,
          host_idx,
        },
      };
    } else {
      self.state = EvalState::Ready;
    }
  }

  fn handle_mx_list(
    &mut self,
    answer: SpfDnsAnswer,
    qual: Qualifier,
    v4_prefix: u8,
    v6_prefix: u8,
  ) {
    let host_li = match answer {
      SpfDnsAnswer::MxList(list) => list,
      SpfDnsAnswer::NotFound => {
        if self.record_void_lookup() {
          self.state = EvalState::Ready;
        }
        return;
      }
      SpfDnsAnswer::TempError => {
        self.state = EvalState::Done(SpfOutcome::TempError);
        return;
      }
      _ => {
        self.state = EvalState::Done(SpfOutcome::PermError);
        return;
      }
    };

    if host_li.is_empty() {
      if self.record_void_lookup() {
        self.state = EvalState::Ready;
      }
      return;
    }

    if host_li.len() > SPF_MAX_MX_HOST {
      self.state = EvalState::Done(SpfOutcome::PermError);
      return;
    }
    let first = host_li[0].clone();
    self.state = EvalState::NeedDns {
      qtype: self.addr_query_kind(),
      name: first,
      pending: Pending::MxAddr {
        qual,
        v4_prefix,
        v6_prefix,
        host_li,
        host_idx: 0,
      },
    };
  }

  fn handle_exists_answer(&mut self, answer: SpfDnsAnswer, qual: Qualifier) {
    match answer {
      SpfDnsAnswer::AddrList(addr_li) => {
        if addr_li.is_empty() {
          if self.record_void_lookup() {
            self.state = EvalState::Ready;
          }
        } else {
          self.finish_match(qual);
        }
      }
      SpfDnsAnswer::NotFound => {
        if self.record_void_lookup() {
          self.state = EvalState::Ready;
        }
      }
      SpfDnsAnswer::TempError => {
        self.state = EvalState::Done(SpfOutcome::TempError);
      }
      _ => {
        self.state = EvalState::Done(SpfOutcome::PermError);
      }
    }
  }

  /// Applies a matching mechanism qualifier, unwinding `include:` frames on `Pass`.
  fn finish_match(&mut self, qual: Qualifier) {
    let mut outcome = qual.outcome();
    while let Some(frame) = self.stack.pop() {
      match frame.include_qual {
        Some(parent_qual) => {
          if outcome == SpfOutcome::Pass {
            outcome = parent_qual.outcome();
            if self.stack.is_empty() {
              self.state = EvalState::Done(outcome);
              return;
            }
          } else {
            // Non-Pass inside include means no match in caller; resume caller.
            self.state = EvalState::Ready;
            return;
          }
        }
        None => {
          self.state = EvalState::Done(outcome);
          return;
        }
      }
    }
    self.state = EvalState::Done(outcome);
  }

  fn advance(&mut self) {
    let Some(frame) = self.stack.last_mut() else {
      self.state = EvalState::Done(SpfOutcome::Neutral);
      return;
    };

    if frame.idx >= frame.record.term_li.len() {
      let redirect = frame.record.redirect.clone();
      let current_domain = frame.domain.clone();
      if let Some(target_tpl) = redirect {
        if !self.consume_dns_lookup() {
          return;
        }
        // Pop current frame before following redirect (tail call per RFC 7208 §6.1).
        let inherited = self.stack.pop().and_then(|f| f.include_qual);
        let Ok(target) = expand_macro(
          &target_tpl,
          &current_domain,
          self.ip,
          &self.helo,
          &self.sender,
        ) else {
          self.state = EvalState::Done(SpfOutcome::PermError);
          return;
        };
        let pending = match inherited {
          Some(qual) => Pending::IncludeTxt {
            qual,
            domain: target.clone(),
          },
          None => Pending::RedirectTxt {
            domain: target.clone(),
          },
        };
        self.state = EvalState::NeedDns {
          qtype: SpfQueryKind::Txt,
          name: target,
          pending,
        };
        return;
      }

      let finished = self.stack.pop();
      if let Some(f) = finished
        && f.include_qual.is_some()
      {
        self.state = EvalState::Ready;
      } else {
        self.state = EvalState::Done(SpfOutcome::Neutral);
      }
      return;
    }

    let term = frame.record.term_li[frame.idx].clone();
    let current_domain = frame.domain.clone();
    frame.idx += 1;

    match term.mech {
      Mechanism::All => {
        self.finish_match(term.qual);
      }
      Mechanism::Ip4 { addr, prefix } => {
        if ip_match_v4(self.ip, addr, prefix) {
          self.finish_match(term.qual);
        }
      }
      Mechanism::Ip6 { addr, prefix } => {
        if ip_match_v6(self.ip, addr, prefix) {
          self.finish_match(term.qual);
        }
      }
      Mechanism::A {
        domain,
        v4_prefix,
        v6_prefix,
      } => {
        if !self.consume_dns_lookup() {
          return;
        }
        let target = match domain.as_deref() {
          Some(d) => match expand_macro(d, &current_domain, self.ip, &self.helo, &self.sender) {
            Ok(target) => target,
            Err(_) => {
              self.state = EvalState::Done(SpfOutcome::PermError);
              return;
            }
          },
          None => current_domain.clone(),
        };
        self.state = EvalState::NeedDns {
          qtype: self.addr_query_kind(),
          name: target,
          pending: Pending::Addr {
            qual: term.qual,
            v4_prefix,
            v6_prefix,
          },
        };
      }
      Mechanism::Mx {
        domain,
        v4_prefix,
        v6_prefix,
      } => {
        if !self.consume_dns_lookup() {
          return;
        }
        let target = match domain.as_deref() {
          Some(d) => match expand_macro(d, &current_domain, self.ip, &self.helo, &self.sender) {
            Ok(target) => target,
            Err(_) => {
              self.state = EvalState::Done(SpfOutcome::PermError);
              return;
            }
          },
          None => current_domain.clone(),
        };
        self.state = EvalState::NeedDns {
          qtype: SpfQueryKind::Mx,
          name: target,
          pending: Pending::MxList {
            qual: term.qual,
            v4_prefix,
            v6_prefix,
          },
        };
      }
      Mechanism::Include(raw_dom) => {
        if !self.consume_dns_lookup() {
          return;
        }
        let Ok(target) = expand_macro(&raw_dom, &current_domain, self.ip, &self.helo, &self.sender)
        else {
          self.state = EvalState::Done(SpfOutcome::PermError);
          return;
        };
        self.state = EvalState::NeedDns {
          qtype: SpfQueryKind::Txt,
          name: target.clone(),
          pending: Pending::IncludeTxt {
            qual: term.qual,
            domain: target,
          },
        };
      }
      Mechanism::Exists(raw_dom) => {
        if !self.consume_dns_lookup() {
          return;
        }
        let Ok(target) = expand_macro(&raw_dom, &current_domain, self.ip, &self.helo, &self.sender)
        else {
          self.state = EvalState::Done(SpfOutcome::PermError);
          return;
        };
        // RFC 7208 §5.7: `exists` always queries A record.
        self.state = EvalState::NeedDns {
          qtype: SpfQueryKind::A,
          name: target,
          pending: Pending::Exists { qual: term.qual },
        };
      }
    }
  }
}
