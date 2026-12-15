use std::{
  env, fs,
  iter::from_fn,
  path::{Path, PathBuf},
  thread::sleep,
  time::Duration,
};

use anydb_admin::{
  Admin, Org,
  error::Error,
  usage::{BATCH, Database, Publisher, Reader, Scope, Usage},
};
use hio::{
  current_driver,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
};
use hio_trait::PathView;
use hivk::{Cmd, Conf, ErrKind, Error as ValkeyError, Exec, ScanOpt};
use rustix::process::{Pid, WaitOptions, waitpid};
use tempfile::{TempDir, tempdir_in};

struct Server {
  pid: u32,
  dir: TempDir,
}

impl Drop for Server {
  fn drop(&mut self) {
    let _ = current_driver().proc_kill(self.pid, ProcSignal::Kill);
    if let Some(pid) = i32::try_from(self.pid).ok().and_then(Pid::from_raw) {
      let _ = waitpid(Some(pid), WaitOptions::empty());
    }
  }
}

impl Server {
  fn start() -> Self {
    let dir = tempdir_in("/tmp").unwrap();
    fs::write(
      dir.path().join("acl"),
      "user default off\nuser platform on >local-only ~* +@all\nuser publisher on >publish ~usage:* +eval +evalsha +hget +hset +hsetnx\n",
    )
    .unwrap();
    let bin = env::var_os("VALKEY_SERVER").unwrap_or_else(|| "valkey-server".into());
    let arg_li = [
      "--port",
      "0",
      "--unixsocket",
      "vk.sock",
      "--save",
      "",
      "--aclfile",
      "acl",
    ]
    .map(|arg| PathView::from(Path::new(arg)));
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_cwd(Some(PathView::from(dir.path())))
      .with_stdout(StdioMode::Null);
    let child = current_driver()
      .proc_spawn(PathView::from(Path::new(&bin)), &opt, &[])
      .expect("set VALKEY_SERVER to the valkey-server executable");
    let server = Self {
      pid: child.pid,
      dir,
    };
    for _ in 0..200 {
      if server.socket().exists() {
        return server;
      }
      sleep(Duration::from_millis(10));
    }
    assert!(server.socket().exists(), "Valkey startup timed out");
    server
  }

  fn socket(&self) -> PathBuf {
    self.dir.path().join("vk.sock")
  }

  fn conf(&self) -> Conf {
    let mut conf = Conf::new();
    conf.unix(self.socket());
    conf
  }

  async fn admin(&self) -> Admin {
    let admin = Admin::connect(self.conf(), "platform", b"local-only")
      .await
      .unwrap();
    admin.init().await.unwrap();
    admin.set_org_password(42, b"only-42").await.unwrap();
    admin
  }

  async fn org(&self) -> Org {
    Org::connect(self.conf(), 42, b"only-42").await.unwrap()
  }
}

#[hio::test]
async fn group_policy() {
  let server = Server::start();
  let admin = server.admin().await;
  let org = server.org().await;
  assert_eq!(org.user_cpu_ms(7).await.unwrap(), 100);
  assert!(matches!(
    admin.set_group("slow", 0).await,
    Err(Error::Budget)
  ));
  assert!(matches!(
    admin.grant_group(42, "unknown").await,
    Err(Error::Group)
  ));
  assert!(matches!(
    org.add_user_group(7, "paid").await,
    Err(Error::NotGranted)
  ));
  assert!(admin.grant_group(42, "paid").await.unwrap());
  assert_eq!(org.group_li().await.unwrap(), ["paid"]);
  admin.grant_group(42, "free").await.unwrap();
  assert!(org.add_user_group(7, "free").await.unwrap());
  assert!(org.add_user_group(7, "paid").await.unwrap());
  assert!(!org.add_user_group(7, "paid").await.unwrap());
  assert_eq!(org.user_cpu_ms(7).await.unwrap(), 30_000);
  assert_eq!(org.user_cpu_ms(8).await.unwrap(), 100);
  admin.set_group("paid", 500).await.unwrap();
  admin.init().await.unwrap();
  assert_eq!(admin.org(42).user_cpu_ms(7).await.unwrap(), 500);
  assert!(admin.revoke_group(42, "paid").await.unwrap());
  assert_eq!(org.user_cpu_ms(7).await.unwrap(), 100);
  assert!(org.remove_user_group(7, "paid").await.unwrap());
  admin.grant_group(42, "paid").await.unwrap();
  assert_eq!(org.user_group_li(7).await.unwrap(), ["free"]);
}

#[hio::test]
async fn enforce_acl_without_sdk() {
  let server = Server::start();
  let admin = server.admin().await;
  assert!(matches!(
    Org::connect(server.conf(), 42, b"").await,
    Err(Error::Credential)
  ));
  assert!(Org::connect(server.conf(), 42, b"wrong").await.is_err());
  assert!(Org::connect(server.conf(), 420, b"only-42").await.is_err());
  let raw = server
    .conf()
    .user("org-42")
    .passwd(b"only-42")
    .connect()
    .await
    .unwrap();
  for result in [
    raw.hset("cpu:group", "paid", 100).await,
    raw.sadd("cpu:org:42", "paid").await,
    raw.sadd("cpu:user:420:7", "paid").await,
    raw.hset("usage:42:202612", "pg:1", "fake").await,
    raw.sadd("usage:42:202612", "fake").await,
  ] {
    assert!(matches!(result, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm));
  }
  assert!(
    matches!(raw.hget::<String>("usage:420:202612", "pg:1").await,
    Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  assert!(raw.select_db(1).await.is_err());
  assert!(raw.hget::<String>("usage:42:202612", "pg:1").await.is_err());
  raw.sadd("cpu:user:42:7", "paid").await.unwrap();
  assert_eq!(server.org().await.user_cpu_ms(7).await.unwrap(), 100);
  admin.set_org_password(42, b"rotated").await.unwrap();
  assert!(raw.smember_li::<String>("cpu:org:42").await.is_err());
  assert!(Org::connect(server.conf(), 42, b"only-42").await.is_err());
  Org::connect(server.conf(), 42, b"rotated").await.unwrap();
}

#[hio::test]
async fn usage_by_database_and_user() {
  let server = Server::start();
  let setup = Admin::connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  setup.set_reader_password(42, b"read-only").await.unwrap();
  let admin = Publisher::connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let org = Reader::connect(server.conf(), 42, b"read-only")
    .await
    .unwrap();
  let raw = server
    .conf()
    .user("reader-42")
    .passwd(b"read-only")
    .connect()
    .await
    .unwrap();
  assert!(
    matches!(raw.hset("usage:42:202612", "pg:1", "fake").await, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  assert!(
    matches!(raw.hget::<String>("usage:420:202612", "pg:1").await, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  assert!(raw.sadd("cpu:user:42:7", "paid").await.is_err());
  assert!(
    matches!(raw.hscan::<String,String>("usage:420:202612",0,ScanOpt::new()).await, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  assert!(raw.del("usage:42:202612").await.is_err());
  assert!(raw.select_db(1).await.is_err());
  let scope = Scope {
    month: 202612,
    user: None,
  };
  let user = Scope {
    user: Some(7),
    ..scope
  };
  let pg = Usage {
    as_of_ms: 1_797_000_000_000,
    cpu_ns: 12_000_000,
    storage_byte: 1 << 30,
    storage_byte_sec: 1 << 70,
  };
  let vk = Usage {
    cpu_ns: 6_000_000,
    storage_byte: 0,
    ..pg
  };
  let snapshot = |usage| Database {
    name: "shop".into(),
    usage,
  };
  let pending = snapshot(None);
  assert_eq!(org.usage(scope.query("pg", 1)).await.unwrap(), None);
  assert!(
    admin
      .publish(42, scope.query("pg", 1), &pending)
      .await
      .unwrap()
  );
  assert_eq!(
    org.usage(scope.query("pg", 1)).await.unwrap(),
    Some(snapshot(None))
  );
  assert!(
    admin
      .publish(42, scope.query("pg", 1), &snapshot(Some(pg)))
      .await
      .unwrap()
  );
  for next in [
    Usage {
      cpu_ns: pg.cpu_ns - 1,
      ..pg
    },
    Usage {
      storage_byte_sec: pg.storage_byte_sec - 1,
      ..pg
    },
  ] {
    let bad = snapshot(Some(Usage {
      as_of_ms: pg.as_of_ms + 1,
      ..next
    }));
    assert!(matches!(
      admin.publish(42, scope.query("pg", 1), &bad).await,
      Err(Error::Regression)
    ));
  }
  let epoch = Scope {
    month: 197001,
    user: None,
  };
  assert!(matches!(
    admin
      .publish(
        42,
        epoch.query("pg", 1),
        &snapshot(Some(Usage { as_of_ms: 0, ..pg }))
      )
      .await,
    Err(Error::Snapshot)
  ));
  assert!(
    !admin
      .publish(42, scope.query("pg", 1), &pending)
      .await
      .unwrap()
  );
  assert!(matches!(
    admin
      .publish(42, scope.query("pg", 1), &snapshot(Some(vk)))
      .await,
    Err(Error::Conflict)
  ));
  assert!(
    !admin
      .publish(42, scope.query("pg", 1), &snapshot(Some(pg)))
      .await
      .unwrap()
  );
  assert!(
    !admin
      .publish(
        42,
        scope.query("pg", 1),
        &snapshot(Some(Usage {
          as_of_ms: pg.as_of_ms - 1,
          ..vk
        }))
      )
      .await
      .unwrap()
  );
  admin
    .publish(42, scope.query("valkey", 1), &snapshot(Some(vk)))
    .await
    .unwrap();
  admin
    .publish(42, user.query("pg", 1), &snapshot(Some(vk)))
    .await
    .unwrap();
  admin
    .publish(420, scope.query("pg", 1), &snapshot(Some(vk)))
    .await
    .unwrap();
  assert_eq!(
    org.usage(scope.query("pg", 1)).await.unwrap(),
    Some(snapshot(Some(pg)))
  );
  assert_eq!(
    org.usage(user.query("pg", 1)).await.unwrap(),
    Some(snapshot(Some(vk)))
  );
  assert_eq!(
    org.usage(scope.query("valkey", 1)).await.unwrap(),
    Some(snapshot(Some(vk)))
  );
  let idle = Database {
    name: "idle".into(),
    usage: Some(Usage {
      cpu_ns: 0,
      storage_byte: 0,
      storage_byte_sec: 0,
      ..pg
    }),
  };
  admin
    .publish(42, scope.query("pg", 2), &idle)
    .await
    .unwrap();
  let (cursor, row_li) = org.usage_page(scope, 0).await.unwrap();
  assert_eq!(cursor, 0);
  assert_eq!(row_li.len(), 3);
  assert!(row_li.contains(&("pg:2".into(), idle)));
  assert!(
    org
      .usage(
        Scope {
          month: 202613,
          ..scope
        }
        .query("pg", 1)
      )
      .await
      .is_err()
  );
}

#[hio::test]
async fn daemon_can_only_read_granted_cpu_limits() {
  use anydb_admin::PolicyReader;
  let server = Server::start();
  let admin = server.admin().await;
  let org = server.org().await;
  admin.set_policy_password(b"policy-only").await.unwrap();
  let reader = PolicyReader::local(&server.socket(), b"policy-only")
    .await
    .unwrap();
  admin.set_group("free", 11).await.unwrap();
  admin.init().await.unwrap();
  assert_eq!(reader.cpu_ms(None).await.unwrap(), 11);
  let owner = Some((42, 7));
  admin.grant_group(42, "paid").await.unwrap();
  org.add_user_group(7, "paid").await.unwrap();
  assert_eq!(reader.cpu_ms(owner).await.unwrap(), 30_000);
  assert_eq!(reader.cpu_ms(Some((43, 7))).await.unwrap(), 11);
  admin.set_group("custom", 500).await.unwrap();
  admin.grant_group(42, "custom").await.unwrap();
  org.add_user_group(7, "custom").await.unwrap();
  admin.set_group("paid", 100).await.unwrap();
  assert_eq!(reader.cpu_ms(owner).await.unwrap(), 500);
  admin.revoke_group(42, "custom").await.unwrap();
  assert_eq!(reader.cpu_ms(owner).await.unwrap(), 100);
  admin.revoke_group(42, "paid").await.unwrap();
  assert_eq!(reader.cpu_ms(owner).await.unwrap(), 11);

  let raw = server
    .conf()
    .user("policy")
    .passwd(b"policy-only")
    .connect()
    .await
    .unwrap();
  for denied in [
    raw.hset("cpu:group", "paid", 1).await,
    raw.sadd("cpu:org:42", "paid").await,
    raw.sadd("cpu:user:42:7", "paid").await,
  ] {
    assert!(matches!(denied, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm));
  }
  assert!(
    matches!(raw.hget::<String>("usage:42:202612", "pg:1").await, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  for script in [
    "return redis.call('HGET','usage:42:202612','pg:1')",
    "return redis.call('HSET','cpu:group','free',999)",
  ] {
    let cmd = Cmd::new("EVAL_RO").arg(script).arg(0);
    assert!(matches!(
      raw.exec::<Option<u32>>(cmd).await,
      Err(ValkeyError::Server(_))
    ));
  }
  assert_eq!(reader.cpu_ms(None).await.unwrap(), 11);
}

#[hio::test]
async fn usage_batch_is_bounded_and_ordered() {
  let server = Server::start();
  let admin = Admin::connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  admin.set_reader_password(42, b"read-only").await.unwrap();
  let publisher = Publisher::connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let reader = Reader::connect(server.conf(), 42, b"read-only")
    .await
    .unwrap();
  let scope = Scope {
    month: 202612,
    user: None,
  };
  let total = BATCH + 1;
  let count = u64::try_from(total).unwrap();
  for db in 1..=count {
    let usage = Usage {
      as_of_ms: 1_797_000_000_000,
      cpu_ns: u128::from(db),
      storage_byte: db,
      storage_byte_sec: u128::from(db) * 3600,
    };
    publisher
      .publish(
        42,
        scope.query("pg", db),
        &Database {
          name: "orders".into(),
          usage: Some(usage),
        },
      )
      .await
      .unwrap();
  }
  assert!(reader.usage_li([]).await.unwrap().is_empty());
  let query_li = (1..=count)
    .chain([count + 1, 1])
    .map(|db| scope.query("pg", db));
  let row_li = reader.usage_li(query_li).await.unwrap();
  assert_eq!(row_li.len(), total + 2);
  for (db, row) in (1..=count).zip(&row_li) {
    assert_eq!(row.as_ref().unwrap().usage.unwrap().cpu_ns, u128::from(db));
  }
  assert!(row_li[total].is_none());
  assert_eq!(row_li[total + 1], row_li[0]);

  let mut step = [Some(scope.query("pg", 1)), None, Some(scope.query("pg", 2))].into_iter();
  let once = from_fn(|| step.next().flatten());
  assert_eq!(reader.usage_li(once).await.unwrap(), row_li[..1]);
  let invalid = Scope {
    month: 202613,
    ..scope
  };
  for query in [invalid.query("pg", 1), scope.query("pg:1", 1)] {
    assert!(matches!(
      reader.usage_li([query]).await,
      Err(Error::Snapshot)
    ));
  }
}

#[hio::test]
async fn corrupt_snapshot_is_never_overwritten() {
  let server = Server::start();
  let admin = Admin::connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  admin.set_reader_password(42, b"read-only").await.unwrap();
  let client = server
    .conf()
    .user("platform")
    .passwd(b"local-only")
    .connect()
    .await
    .unwrap();
  let reader = Reader::connect(server.conf(), 42, b"read-only")
    .await
    .unwrap();
  let publisher = Publisher::connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let scope = Scope {
    month: 202612,
    user: None,
  };
  let query = scope.query("pg", 1);
  let key = "usage:42:202612";
  client.hset(key, "pg:1", "{").await.unwrap();
  let row = Database {
    name: "orders".into(),
    usage: Some(Usage {
      as_of_ms: 1_797_000_000_000,
      cpu_ns: 1,
      storage_byte: 0,
      storage_byte_sec: 0,
    }),
  };
  for err in [
    reader.usage(query).await.unwrap_err(),
    reader.usage_li([query]).await.unwrap_err(),
    reader.usage_page(scope, 0).await.unwrap_err(),
    publisher.publish(42, query, &row).await.unwrap_err(),
  ] {
    assert!(matches!(err, Error::Valkey(ValkeyError::Json(_))));
  }
  assert_eq!(
    client.hget::<String>(key, "pg:1").await.unwrap().as_deref(),
    Some("{")
  );
}
