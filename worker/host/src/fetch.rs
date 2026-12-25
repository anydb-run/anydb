//! Outbound HTTP `FetchHost` backed by `hio_req` with shared egress, connection pooling, and strict URL guards.

use std::{net::IpAddr, rc::Rc, time::Duration};

use anydb_spi_worker::{
  FetchHost, HeaderItem, WorkerErr, WorkerMethod, WorkerReq, WorkerRes, WorkerResult,
};
use hio::{
  dns::{AddrList, AddrQType, DnsCache, DnsCfg, QueryKey, Resolver},
  req::{Client, ClientBuilder},
};
use hio_buf::LocalBuf;
use hio_exec::timeout;
use hio_req::{ReqError, SmolAuth, parse_url};

use crate::egress::{EgressDeadline, EgressPolicy, approve_egress_host};

const APPROVED_DNS_TTL_SEC: u32 = 30;
const DNS_CACHE_CAP: usize = 256;

/// Per-core `!Send` HTTP fetcher enforcing egress rules, connection pooling, redirect limits, and body caps.
#[derive(Clone)]
pub struct HioFetchHost {
  client: Client,
  dns_cache: Rc<DnsCache>,
  egress: EgressPolicy,
  max_redirect: u32,
}

impl HioFetchHost {
  /// Constructs a pooled fetcher bound to the active `hio` runtime driver.
  pub fn new(egress: EgressPolicy, max_redirect: u32) -> WorkerResult<Self> {
    let driver = hio::try_current_driver().ok_or_else(|| {
      WorkerErr::InvalidState(Box::from("HioFetchHost requires active hio runtime"))
    })?;
    let dns_cache = DnsCache::new(DNS_CACHE_CAP);
    // Empty DnsCfg prevents unapproved wire DNS lookups inside the pooled Client.
    let resolver = Resolver::with_cache(
      hio::current_net_core(),
      DnsCfg::new(),
      Rc::clone(&dns_cache),
    );
    let client = ClientBuilder::new(Rc::clone(&driver))
      .with_max_redirect(0)
      .with_resolver(resolver)
      .build()
      .map_err(map_req_err)?;
    Ok(Self {
      client,
      dns_cache,
      egress,
      max_redirect,
    })
  }

  fn cache_approved_addrs(&self, host: &str, addr_li: &AddrList) -> WorkerResult<()> {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if bare.parse::<IpAddr>().is_ok() {
      return Ok(());
    }
    let mut v4_li = AddrList::new();
    let mut v6_li = AddrList::new();
    for ip in addr_li.iter().copied() {
      match ip {
        IpAddr::V4(_) => v4_li.push(ip),
        IpAddr::V6(_) => v6_li.push(ip),
      }
    }
    let k4 = QueryKey::new(host, AddrQType::A)
      .map_err(|e| WorkerErr::Io(format!("invalid host `{host}`: {e}").into()))?;
    let k6 = QueryKey::new(host, AddrQType::Aaaa)
      .map_err(|e| WorkerErr::Io(format!("invalid host `{host}`: {e}").into()))?;
    self.dns_cache.insert(k4, v4_li, APPROVED_DNS_TTL_SEC);
    self.dns_cache.insert(k6, v6_li, APPROVED_DNS_TTL_SEC);
    Ok(())
  }
}

impl FetchHost for HioFetchHost {
  async fn fetch(
    &self,
    req: WorkerReq,
    timeout_total: Duration,
    max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    let deadline = EgressDeadline::new(timeout_total);
    let mut url = req.url.into_string();
    let mut method = req.method;
    let mut body = req.body;
    let mut header_li = req.header_li;
    let mut hops = 0_u32;

    loop {
      let (cur_auth, cur_target) = parse_url(&url).map_err(map_req_err)?;
      let host = cur_auth.host().to_owned();
      let addr_li = approve_egress_host(&self.egress, &host, deadline).await?;
      self.cache_approved_addrs(&host, &addr_li)?;

      let mut builder = match method {
        WorkerMethod::Get => self.client.get(url.as_str()),
        WorkerMethod::Head => self.client.head(url.as_str()),
        WorkerMethod::Post => self.client.post(url.as_str()),
        WorkerMethod::Put => self.client.put(url.as_str()),
        WorkerMethod::Patch => self.client.patch(url.as_str()),
        WorkerMethod::Delete => self.client.delete(url.as_str()),
        WorkerMethod::Options => self.client.options(url.as_str()),
      };
      for h in &header_li {
        builder = builder.header(h.name.as_ref(), h.val.as_ref());
      }
      if !body.is_empty() && method != WorkerMethod::Get && method != WorkerMethod::Head {
        builder = builder.body_local(LocalBuf::from_vec(body.clone()));
      }

      let remain = deadline.remaining()?;
      let send_out = timeout(remain, builder.timeout(remain).send())
        .await
        .map_err(|_| WorkerErr::Timeout)?;
      let mut res = send_out.map_err(map_req_err)?;
      let status = res.status().as_u16();
      if is_redirect(status)
        && let Some(loc) = res.header("location")
      {
        if hops >= self.max_redirect {
          return Err(WorkerErr::RedirectLimit);
        }
        let next_url = resolve_redirect(&cur_auth, cur_target, loc)?;
        let (next_auth, _) = parse_url(&next_url).map_err(map_req_err)?;
        if next_auth != cur_auth {
          strip_credential_header(&mut header_li);
        }
        url = next_url;
        if status == 301 || status == 302 || status == 303 {
          method = WorkerMethod::Get;
          body.clear();
        }
        hops += 1;
        continue;
      }

      let out_headers: Vec<HeaderItem> = res
        .header_li()
        .map(|h| HeaderItem::new(h.name, h.val))
        .collect();
      let mut out_body = Vec::new();
      loop {
        let remain = deadline.remaining()?;
        let chunk_out = timeout(remain, res.chunk_managed())
          .await
          .map_err(|_| WorkerErr::Timeout)?;
        let Some(chunk) = chunk_out.map_err(map_req_err)? else {
          break;
        };
        if out_body.len().saturating_add(chunk.len()) > max_res_byte {
          return Err(WorkerErr::BodyTooLarge {
            limit: max_res_byte,
          });
        }
        out_body.extend_from_slice(chunk.as_slice());
      }
      return Ok(WorkerRes {
        status,
        header_li: out_headers,
        body: out_body,
      });
    }
  }
}

fn is_redirect(status: u16) -> bool {
  matches!(status, 301 | 302 | 303 | 307 | 308)
}

fn strip_credential_header(header_li: &mut Vec<HeaderItem>) {
  header_li.retain(|item| {
    let name = item.name.to_ascii_lowercase();
    name != "authorization" && name != "cookie" && name != "proxy-authorization"
  });
}

fn format_origin(auth: &SmolAuth) -> String {
  if auth.port() == auth.scheme().default_port() {
    format!("{}://{}", auth.scheme().as_str(), auth.host())
  } else {
    format!(
      "{}://{}:{}",
      auth.scheme().as_str(),
      auth.host(),
      auth.port()
    )
  }
}

fn has_scheme_prefix(location: &str) -> bool {
  let prefix_end = location.find(['/', '?', '#']).unwrap_or(location.len());
  let head = &location[..prefix_end];
  let Some(colon) = head.find(':') else {
    return false;
  };
  let scheme = &head[..colon];
  let mut bytes = scheme.bytes();
  let Some(first) = bytes.next() else {
    return false;
  };
  first.is_ascii_alphabetic()
    && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

fn normalize_dot_segments(raw_path: &str) -> String {
  let ends_with_slash =
    raw_path.ends_with('/') || raw_path.ends_with("/.") || raw_path.ends_with("/..");
  let mut seg_li: Vec<&str> = Vec::new();
  for seg in raw_path.split('/') {
    match seg {
      "" | "." => {}
      ".." => {
        seg_li.pop();
      }
      other => seg_li.push(other),
    }
  }
  if seg_li.is_empty() {
    return String::from("/");
  }
  let mut out = String::with_capacity(raw_path.len() + 1);
  for seg in seg_li {
    out.push('/');
    out.push_str(seg);
  }
  if ends_with_slash && !out.ends_with('/') {
    out.push('/');
  }
  out
}

fn resolve_redirect(
  base_auth: &SmolAuth,
  base_target: &str,
  location: &str,
) -> WorkerResult<String> {
  let loc = location.trim();
  if has_scheme_prefix(loc) {
    let _ = parse_url(loc).map_err(map_req_err)?;
    return Ok(loc.to_owned());
  }
  if let Some(authority_and_path) = loc.strip_prefix("//") {
    let candidate = format!("{}://{authority_and_path}", base_auth.scheme().as_str());
    let _ = parse_url(&candidate).map_err(map_req_err)?;
    return Ok(candidate);
  }

  let origin = format_origin(base_auth);
  let loc_no_frag = match loc.find('#') {
    Some(idx) => &loc[..idx],
    None => loc,
  };
  if loc_no_frag.is_empty() {
    let target = if base_target.is_empty() {
      "/"
    } else {
      base_target
    };
    return Ok(format!("{origin}{target}"));
  }

  let base_path = base_target.split_once('?').map_or(base_target, |(p, _)| p);
  if loc_no_frag.starts_with('?') {
    let path = if base_path.is_empty() { "/" } else { base_path };
    return Ok(format!("{origin}{path}{loc_no_frag}"));
  }

  let (raw_rel_path, query) = match loc_no_frag.split_once('?') {
    Some((p, q)) => (p, Some(q)),
    None => (loc_no_frag, None),
  };
  let joined_path = if raw_rel_path.starts_with('/') {
    normalize_dot_segments(raw_rel_path)
  } else {
    let dir = match base_path.rfind('/') {
      Some(idx) => &base_path[..=idx],
      None => "/",
    };
    let combined = format!("{dir}{raw_rel_path}");
    normalize_dot_segments(&combined)
  };
  let out = match query {
    Some(q) => format!("{origin}{joined_path}?{q}"),
    None => format!("{origin}{joined_path}"),
  };
  let _ = parse_url(&out).map_err(map_req_err)?;
  Ok(out)
}

fn map_req_err(err: ReqError) -> WorkerErr {
  if matches!(err, ReqError::Timeout) {
    WorkerErr::Timeout
  } else {
    WorkerErr::Io(err.to_string().into())
  }
}
