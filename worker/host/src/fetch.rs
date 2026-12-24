//! Outbound HTTP `FetchHost` backed by `hio_req` with shared egress and deadline guards.

use std::{net::IpAddr, rc::Rc, time::Duration};

use anydb_spi_worker::{
  FetchHost, HeaderItem, WorkerErr, WorkerMethod, WorkerReq, WorkerRes, WorkerResult,
};
use hio::{
  PlatDriver,
  dns::{AddrList, AddrQType, DnsCfg, Resolver},
  req::{Client, ClientBuilder},
};
use hio_buf::LocalBuf;
use hio_exec::timeout;
use hio_req::{ReqError, parse_url};

use crate::egress::{EgressDeadline, EgressPolicy};

/// Per-core `!Send` HTTP fetcher enforcing egress rules, redirect limits, and body caps.
#[derive(Clone)]
pub struct HioFetchHost {
  driver: Rc<PlatDriver>,
  egress: EgressPolicy,
  max_redirect: u32,
}

impl HioFetchHost {
  /// Constructs a fetcher bound to the active `hio` runtime driver.
  pub fn new(egress: EgressPolicy, max_redirect: u32) -> WorkerResult<Self> {
    let driver = hio::try_current_driver().ok_or_else(|| {
      WorkerErr::InvalidState(Box::from("HioFetchHost requires active hio runtime"))
    })?;
    Ok(Self {
      driver,
      egress,
      max_redirect,
    })
  }

  async fn approve_host(&self, host: &str, deadline: EgressDeadline) -> WorkerResult<AddrList> {
    self.egress.check_host(host)?;
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse::<IpAddr>() {
      self.egress.check_ip(ip)?;
      let mut addr_li = AddrList::new();
      addr_li.push(ip);
      return Ok(addr_li);
    }
    let resolver = hio::current_resolver();
    let mut addr_li = AddrList::new();
    let mut last_err = None;
    for qtype in [AddrQType::A, AddrQType::Aaaa] {
      let remain = deadline.remaining()?;
      let out = timeout(remain, resolver.resolve(host, qtype))
        .await
        .map_err(|_| WorkerErr::Timeout)?;
      match out {
        Ok(found) => {
          for ip in found {
            if !addr_li.contains(&ip) {
              addr_li.push(ip);
            }
          }
          if !addr_li.is_empty() {
            break;
          }
        }
        Err(err) => last_err = Some(err),
      }
    }
    if addr_li.is_empty() {
      let msg = last_err
        .map(|err| err.to_string())
        .unwrap_or_else(|| String::from("no resolved address"));
      return Err(WorkerErr::Io(
        format!("resolve `{host}` failed: {msg}").into(),
      ));
    }
    self.egress.check_resolved(host, &addr_li)?;
    Ok(addr_li)
  }

  fn client_for(
    &self,
    host: &str,
    addr_li: &AddrList,
    timeout_remain: Duration,
  ) -> WorkerResult<Client> {
    let cfg = DnsCfg::new().with_host_map([(host.to_owned(), addr_li.clone())]);
    let resolver = Resolver::new(hio::current_net_core(), cfg);
    ClientBuilder::new(Rc::clone(&self.driver))
      .with_max_redirect(0)
      .with_resolver(resolver)
      .with_timeout(timeout_remain)
      .build()
      .map_err(map_req_err)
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
      let (auth, _) = parse_url(&url).map_err(map_req_err)?;
      let host = auth.host().to_owned();
      let addr_li = self.approve_host(&host, deadline).await?;
      let client = self.client_for(&host, &addr_li, deadline.remaining()?)?;

      let mut builder = match method {
        WorkerMethod::Get => client.get(url.as_str()),
        WorkerMethod::Head => client.head(url.as_str()),
        WorkerMethod::Post => client.post(url.as_str()),
        WorkerMethod::Put => client.put(url.as_str()),
        WorkerMethod::Patch => client.patch(url.as_str()),
        WorkerMethod::Delete => client.delete(url.as_str()),
        WorkerMethod::Options => client.options(url.as_str()),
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
        let next_url = resolve_redirect(&url, loc);
        if origin_of(&next_url) != origin_of(&url) {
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

fn origin_of(url: &str) -> &str {
  let scheme_end = url.find("://").map(|i| i + 3).unwrap_or(0);
  let authority_end = url[scheme_end..]
    .find('/')
    .map(|i| scheme_end + i)
    .unwrap_or(url.len());
  &url[..authority_end]
}

fn strip_credential_header(header_li: &mut Vec<HeaderItem>) {
  header_li.retain(|item| {
    let name = item.name.to_ascii_lowercase();
    name != "authorization" && name != "cookie" && name != "proxy-authorization"
  });
}

fn scheme_of(url: &str) -> &str {
  url
    .find("://")
    .map(|i| &url[..i])
    .unwrap_or("https")
}

fn resolve_redirect(base: &str, location: &str) -> String {
  if location.starts_with("http://") || location.starts_with("https://") {
    return location.to_owned();
  }
  if let Some(authority_and_path) = location.strip_prefix("//") {
    return format!("{}://{authority_and_path}", scheme_of(base));
  }
  let origin = origin_of(base);
  if location.starts_with('/') {
    format!("{origin}{location}")
  } else {
    format!("{origin}/{location}")
  }
}

fn map_req_err(err: ReqError) -> WorkerErr {
  if matches!(err, ReqError::Timeout) {
    WorkerErr::Timeout
  } else {
    WorkerErr::Io(err.to_string().into())
  }
}

#[cfg(test)]
mod tests {
  use super::resolve_redirect;

  #[test]
  fn resolve_redirect_preserves_scheme_relative_host_for_egress_check() {
    assert_eq!(
      resolve_redirect("https://example.com/start", "//10.0.0.1/secret"),
      "https://10.0.0.1/secret"
    );
    assert_eq!(
      resolve_redirect("http://127.0.0.1:8080/a", "//evil.test/b"),
      "http://evil.test/b"
    );
    assert_eq!(
      resolve_redirect("https://example.com/a", "/next"),
      "https://example.com/next"
    );
  }
}
