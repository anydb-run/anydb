//! Outbound HTTP `FetchHost` backed by `hio_req` with per-hop SSRF guards.

use std::time::Duration;

use anydb_worker_spi::{
  FetchHost, HeaderItem, WorkerErr, WorkerMethod, WorkerReq, WorkerRes, WorkerResult,
};
use hio::{
  buf::LocalBuf,
  req::{Client, ClientBuilder},
};
use hio_req::{ReqError, parse_url};

use crate::egress::EgressPolicy;

/// Per-core `!Send` HTTP fetcher enforcing egress rules, redirect limits, and body caps.
#[derive(Clone)]
pub struct HioFetchHost {
  client: Client,
  egress: EgressPolicy,
  max_redirect: u32,
}

impl HioFetchHost {
  /// Constructs a fetcher bound to the active `hio` runtime driver.
  pub fn new(egress: EgressPolicy, max_redirect: u32) -> WorkerResult<Self> {
    let driver = hio::try_current_driver().ok_or_else(|| {
      WorkerErr::InvalidState(Box::from("HioFetchHost requires active hio runtime"))
    })?;
    let client = ClientBuilder::new(driver)
      .with_max_redirect(0)
      .build()
      .map_err(map_req_err)?;
    Ok(Self {
      client,
      egress,
      max_redirect,
    })
  }
}

impl FetchHost for HioFetchHost {
  async fn fetch(
    &self,
    req: WorkerReq,
    timeout: Duration,
    max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    let mut url = req.url.into_string();
    let mut method = req.method;
    let mut body = req.body;
    let header_li = req.header_li;
    let mut hops = 0_u32;

    loop {
      let (auth, _) = parse_url(&url).map_err(map_req_err)?;
      self.egress.check_host(auth.host())?;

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

      let mut res = builder.timeout(timeout).send().await.map_err(map_req_err)?;
      let status = res.status().as_u16();
      if is_redirect(status)
        && let Some(loc) = res.header("location")
      {
        if hops >= self.max_redirect {
          return Err(WorkerErr::RedirectLimit);
        }
        url = resolve_redirect(&url, loc);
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
      while let Some(chunk) = res.chunk_managed().await.map_err(map_req_err)? {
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

fn resolve_redirect(base: &str, location: &str) -> String {
  if location.starts_with("http://") || location.starts_with("https://") {
    return location.to_owned();
  }
  let scheme_end = base.find("://").map(|i| i + 3).unwrap_or(0);
  let authority_end = base[scheme_end..]
    .find('/')
    .map(|i| scheme_end + i)
    .unwrap_or(base.len());
  let origin = &base[..authority_end];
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
