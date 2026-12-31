//! Outbound HTTP `FetchHost` backed by `hio_req` with shared egress, connection pooling, and strict URL guards.

use std::{
  net::{IpAddr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_spi_worker::{
  FetchHost, HeaderItem, WorkerErr, WorkerMethod, WorkerReq, WorkerRes, WorkerResult,
};
use hio_buf::LocalBuf;
use hio_dns::{AddrList, AddrQType, DnsCache, DnsCfg, QueryKey, Resolver};
use hio_exec::timeout;
use hio_req::{
  Client as ReqClient, ClientBuilder, ReqError, SmolAuth, before_hop, hop_keep_body, hop_to_get,
  is_redirect_status, origin_url, parse_url, redirect_target,
};

use crate::{
  egress::{EgressDeadline, EgressPolicy, approve_egress_host},
  rt::{PlatDriver, try_current_driver, try_current_net_core},
};

type Client = ReqClient<PlatDriver>;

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
    let driver = try_current_driver().ok_or_else(|| {
      WorkerErr::InvalidState(Box::from("HioFetchHost requires active hio runtime"))
    })?;
    let dns_cache = DnsCache::new(DNS_CACHE_CAP);
    // Empty DnsCfg prevents unapproved wire DNS lookups inside the pooled Client.
    let resolver = Resolver::with_cache(
      try_current_net_core()?,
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
      let peer = approved_peer(&addr_li, &cur_auth)?;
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
      // The connection reaches the address the egress policy just vetted instead
      // of resolving the authority a second time inside the client.
      let builder = builder.addr(peer);

      let remain = deadline.remaining()?;
      let send_out = timeout(remain, builder.timeout(remain).send())
        .await
        .map_err(|_| WorkerErr::Timeout)?;
      let res = send_out.map_err(map_req_err)?;
      let status = res.status().as_u16();
      if is_redirect_status(status)
        && let Some(loc) = res.header("location")
      {
        if hops >= self.max_redirect {
          return Err(WorkerErr::RedirectLimit);
        }
        let (next_auth, next_target) =
          redirect_target(&cur_auth, cur_target, loc).map_err(map_req_err)?;
        let same_origin = next_auth == cur_auth;
        let keep_body = hop_keep_body(status);
        header_li.retain(|item| !before_hop(item.name.as_ref(), same_origin, keep_body));
        if !keep_body {
          if hop_to_get(
            status,
            method == WorkerMethod::Post,
            method == WorkerMethod::Head,
          ) {
            method = WorkerMethod::Get;
          }
          body.clear();
        }
        url = origin_url(&next_auth, &next_target);
        hops += 1;
        continue;
      }

      let out_headers: Vec<HeaderItem> = res
        .header_li()
        .map(|h| HeaderItem::new(h.name, h.val))
        .collect();
      let remain = deadline.remaining()?;
      let collected = timeout(remain, res.into_buf_limited(max_res_byte))
        .await
        .map_err(|_| WorkerErr::Timeout)?;
      let out_body = match collected {
        Ok(buf) => buf.as_slice().to_vec(),
        Err(ReqError::BodyTooLarge) => {
          return Err(WorkerErr::BodyTooLarge {
            limit: max_res_byte,
          });
        }
        Err(err) => return Err(map_req_err(err)),
      };
      return Ok(WorkerRes {
        status,
        header_li: out_headers,
        body: out_body,
      });
    }
  }
}

/// Address to dial for `auth`, taken from the vetted addresses of the host.
fn approved_peer(addr_li: &AddrList, auth: &SmolAuth) -> WorkerResult<SocketAddr> {
  addr_li
    .first()
    .map(|ip| SocketAddr::new(*ip, auth.port()))
    .ok_or_else(|| {
      WorkerErr::EgressDenied(format!("no approved address for `{}`", auth.host()).into())
    })
}

fn map_req_err(err: ReqError) -> WorkerErr {
  if matches!(err, ReqError::Timeout) {
    WorkerErr::Timeout
  } else {
    WorkerErr::Io(err.to_string().into())
  }
}
