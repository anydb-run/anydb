//! Redirect hop policy exported for callers that drive their own hops.

use hio_req::{
  before_hop, hop_keep_body, hop_to_get, is_credential_field, is_redirect_status, origin_url,
  parse_url, redirect_target,
};

#[test]
fn redirect_status_and_method_policy() {
  for status in [301, 302, 303, 307, 308] {
    assert!(is_redirect_status(status), "{status}");
  }
  assert!(!is_redirect_status(200));
  assert!(!is_redirect_status(304));
  assert!(hop_keep_body(307) && hop_keep_body(308));
  assert!(!hop_keep_body(301) && !hop_keep_body(302) && !hop_keep_body(303));
  // `303` becomes `GET` for every method but `HEAD`.
  assert!(hop_to_get(303, false, false));
  assert!(!hop_to_get(303, false, true));
  // `301` and `302` rewrite `POST` only.
  assert!(hop_to_get(301, true, false));
  assert!(hop_to_get(302, true, false));
  assert!(!hop_to_get(301, false, false));
  // A hop that keeps the body never rewrites the method.
  assert!(!hop_to_get(307, true, false));
  assert!(!hop_to_get(308, true, false));
}

#[test]
fn hop_fields_drop_credentials_and_body() {
  // Credentials survive a same-origin hop and leave on a cross-origin one.
  assert!(before_hop("authorization", false, true));
  assert!(!before_hop("authorization", true, true));
  assert!(is_credential_field("cookie"));
  assert!(is_credential_field("proxy-authorization"));
  assert!(is_credential_field("host"));
  assert!(!is_credential_field("accept"));
  // A dropped body also drops the fields that described it.
  assert!(before_hop("content-length", true, false));
  assert!(before_hop("content-type", true, false));
  assert!(!before_hop("content-length", true, true));
  assert!(!before_hop("x-trace", false, false));
}

#[test]
fn redirect_target_resolves_every_location_form() {
  let (auth, target) = parse_url("http://a.example/dir/page?x=1").expect("url");
  assert_eq!(target, "/dir/page?x=1");

  // A root-relative reference is normalized and loses its fragment.
  let (next, path) = redirect_target(&auth, target, "/abs/./p/../q#frag").expect("absolute path");
  assert_eq!(next, auth);
  assert_eq!(path, "/abs/q");

  // A relative reference merges with the directory of the current target.
  let (_, path) = redirect_target(&auth, target, "sibling").expect("relative path");
  assert_eq!(path, "/dir/sibling");

  // A query-only reference keeps the current path.
  let (_, path) = redirect_target(&auth, target, "?y=2").expect("query");
  assert_eq!(path, "/dir/page?y=2");

  // A network-path reference borrows the current scheme.
  let (next, path) = redirect_target(&auth, target, "//b.example:8443/z").expect("network path");
  assert_ne!(next, auth);
  assert_eq!(next.host(), "b.example");
  assert_eq!(next.port(), 8443);
  assert_eq!(path, "/z");

  // An absolute http(s) location replaces the authority.
  let (next, path) = redirect_target(&auth, target, "https://c.example/next").expect("absolute");
  assert_eq!(next.host(), "c.example");
  assert_eq!(next.port(), 443);
  assert_eq!(path, "/next");

  // Schemes this client cannot follow are rejected instead of merged.
  assert!(redirect_target(&auth, target, "ftp://b.example/z").is_err());
  assert!(redirect_target(&auth, target, "javascript:alert(1)").is_err());
  assert!(redirect_target(&auth, target, "http://user:pass@b.example/z").is_err());

  // The pair renders back into the URL of the next request.
  assert_eq!(origin_url(&auth, "/next"), "http://a.example/next");
  assert_eq!(
    origin_url(&next, "/next"),
    "https://c.example/next",
    "a default port stays out of the authority"
  );
  let (default_port, _) = parse_url("http://a.example:80/").expect("url");
  assert_eq!(origin_url(&default_port, "/"), "http://a.example/");
}

#[test]
fn hop_fields_match_header_names_case_insensitively() {
  for name in [
    "Authorization",
    "AUTHORIZATION",
    "Proxy-Authorization",
    "Cookie",
    "Host",
  ] {
    assert!(is_credential_field(name), "{name}");
    assert!(before_hop(name, false, true), "{name}");
    assert!(!before_hop(name, true, true), "{name}");
  }
  for name in [
    "Content-Length",
    "Content-Type",
    "Content-Encoding",
    "Content-Language",
    "Content-Location",
    "Transfer-Encoding",
  ] {
    assert!(before_hop(name, true, false), "{name}");
    assert!(!before_hop(name, true, true), "{name}");
  }
  assert!(!before_hop("Accept", false, false));
}
