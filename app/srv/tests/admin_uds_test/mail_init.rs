//! Root mail CNAME base seeding tests for admin UDS bootstrap initialization.

use super::*;

#[test]
fn admin_uds_init_seeds_root_mail_cname_base_idempotently() -> TestResult {
  use anydb_mail_core::{MailPlane, SCOPE_PLATFORM_DEFAULT};
  use anydb_mock_obj::MemObjStore;
  use anydb_srv::{
    server::admin_uds::{AdminMailInitCfg, spawn_admin_uds_task_with_mail},
    service::init_root_mail_base,
  };

  let dir = temp_dir("mail_init")?;
  let uds_fresh = dir.join("admin_fresh.sock");
  let uds_pre = dir.join("admin_pre.sock");
  let uds_no_obj = dir.join("admin_no_obj.sock");
  let key_path = dir.join("node.key");
  fs::write(&key_path, b"node-secret-for-mail-init-test")?;
  fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Fresh cluster with ObjStore + root_base creates verified root mail_cname_base (`base_id = 1`).
    let cfg1 = config::build_cfg(
      &config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
        "anydbd",
        "--pg-plain-listen",
        &free_addr()?,
        "--admin-listen",
        &free_addr()?,
        "--admin-uds",
        uds_fresh.to_str().ok_or("utf8 sock")?,
        "--node-key",
        key_path.to_str().ok_or("utf8 key")?,
      ])?,
      config::FileCfg::default(),
    )?;
    let (engine1, _cluster1) = support::engine_parts(&cfg1.engine)?;
    let engine1 = Rc::new(engine1);
    let obj1 = MemObjStore::new();
    let stop1 = Shutdown::new();
    let gate1 = BootGate::new(false);
    spawn_admin_uds_task_with_mail(
      Rc::clone(engine1.tenant_plane()),
      uds_fresh.clone(),
      cfg1.node_key.clone(),
      gate1.clone(),
      &stop1,
      AdminMailInitCfg {
        mail_enabled: true,
        obj: Some(obj1.clone()),
        root_base: Some(String::from("mail-base.example")),
      },
    )
    .await?;
    assert!(is_0600_unix_socket(&uds_fresh));

    let init_ok = send_uds_req_async(&uds_fresh, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("init-mail-pass-1"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(init_ok.ok, "init failed: {}", init_ok.message);
    assert!(gate1.is_ready());

    let mail_plane1 = MailPlane::new(engine1.backend.clone(), obj1.clone())?;
    let base1 = mail_plane1
      .cname_base_by_name(TenantId::ROOT, "mail-base.example")
      .await?
      .ok_or("root mail_cname_base missing after anydb init")?;
    assert_eq!(base1.base_id, 1);
    assert_eq!(base1.base_domain_norm, "mail-base.example");
    assert!(base1.is_root_ptr_base);
    assert!(base1.ns_verified);

    let second_init = send_uds_req_async(&uds_fresh, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("init-mail-pass-2"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(!second_init.ok);
    assert!(second_init.message.contains("bootstrap_completed"));

    init_root_mail_base(
      engine1.backend.clone(),
      obj1.clone(),
      "mail-base.example",
      99,
    )
    .await?;
    let base1_again = mail_plane1
      .cname_base_by_name(TenantId::ROOT, "mail-base.example")
      .await?
      .ok_or("root mail_cname_base missing after idempotent call")?;
    assert_eq!(base1_again.base_id, 1);
    assert!(base1_again.ns_verified);
    stop1.trigger();

    // 2. Pre-existing unverified root mail_cname_base is reused idempotently and marked ns_verified.
    let (engine2, _cluster2) = support::engine_parts(&cfg1.engine)?;
    let engine2 = Rc::new(engine2);
    let obj2 = MemObjStore::new();
    let mail_plane2 = MailPlane::new(engine2.backend.clone(), obj2.clone())?;
    let pre = mail_plane2
      .create_cname_base(
        TenantId::ROOT,
        "preseeded.example",
        SCOPE_PLATFORM_DEFAULT,
        true,
        1,
      )
      .await?;
    assert!(!pre.ns_verified);
    let stop2 = Shutdown::new();
    let gate2 = BootGate::new(false);
    spawn_admin_uds_task_with_mail(
      Rc::clone(engine2.tenant_plane()),
      uds_pre.clone(),
      cfg1.node_key.clone(),
      gate2.clone(),
      &stop2,
      AdminMailInitCfg {
        mail_enabled: true,
        obj: Some(obj2),
        root_base: Some(String::from("preseeded.example")),
      },
    )
    .await?;
    assert!(is_0600_unix_socket(&uds_pre));
    let pre_resp = send_uds_req_async(&uds_pre, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("init-mail-pass-3"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(pre_resp.ok, "preseeded init failed: {}", pre_resp.message);
    let verified = mail_plane2
      .cname_base_by_name(TenantId::ROOT, "preseeded.example")
      .await?
      .ok_or("preseeded root mail_cname_base missing")?;
    assert_eq!(verified.base_id, pre.base_id);
    assert!(verified.ns_verified);
    stop2.trigger();

    // 3. mail_enabled + root_base without ObjStore fails explicitly before bootstrapping cluster.
    let (engine3, _cluster3) = support::engine_parts(&cfg1.engine)?;
    let engine3 = Rc::new(engine3);
    let stop3 = Shutdown::new();
    let gate3 = BootGate::new(false);
    spawn_admin_uds_task_with_mail(
      Rc::clone(engine3.tenant_plane()),
      uds_no_obj.clone(),
      cfg1.node_key.clone(),
      gate3.clone(),
      &stop3,
      AdminMailInitCfg {
        mail_enabled: true,
        obj: None::<MemObjStore>,
        root_base: Some(String::from("mail-base.example")),
      },
    )
    .await?;
    assert!(is_0600_unix_socket(&uds_no_obj));
    let err_resp = send_uds_req_async(&uds_no_obj, |_| {
      Ok(AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("init-mail-pass-4"),
        engine_mask: u64::MAX,
      })
    })
    .await?;
    assert!(!err_resp.ok);
    assert!(err_resp.message.contains("ObjStore"));
    assert!(!gate3.is_ready());
    assert!(!engine3.tenant_plane().is_bootstrap_completed().await?);
    stop3.trigger();

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
