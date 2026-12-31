//! Isolated server arms comparing Tokio, `hio` readable, and `hio` idle pools.

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{
  io::{ErrorKind as StdErrorKind, Write, stdout},
  net::Ipv4Addr,
  rc::Rc,
  thread::sleep,
};

use hio::{
  Runtime,
  idle::{IdleEvent, IdleKey, IdleTcpSet, idle_set_on},
  net::NetCore,
  spawn_local,
  tcp::TcpListener as HioListener,
  yield_now,
};
use hio_trait::{ErrorKind as HioErrorKind, IoError, IoResult};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::TcpListener as TokioListener,
  runtime::Builder,
  task::{LocalSet, spawn_local as tokio_spawn, yield_now as tokio_yield},
};

use crate::{
  alloc,
  proto::{
    ECHO_LEN, EVENT_CAP, Gate, SETTLE_MS, ServerReport, Snap, TOKIO_BUF_LEN, emit_server_result,
    fnv1a64, format_ports, hio_read_exact, hio_warm, hio_write_all, record_parity,
    tokio_try_write_all, tokio_warm,
  },
};

pub(crate) fn run_tokio_server(rt_name: &str, buffered: bool, conn_cnt: usize, port_cnt: usize) {
  let rt = Builder::new_current_thread()
    .enable_io()
    .build()
    .expect("tokio current_thread runtime");
  let local = LocalSet::new();
  rt.block_on(local.run_until(async move {
    let mut listener_li = Vec::with_capacity(port_cnt);
    let mut addr_li = Vec::with_capacity(port_cnt);
    for _ in 0..port_cnt {
      let listener = TokioListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("tokio bind");
      addr_li.push(listener.local_addr().expect("tokio local_addr"));
      listener_li.push(listener);
    }
    tokio_warm(&listener_li).await;
    tokio_yield().await;
    alloc::reset_peak();
    let t0 = Snap::take();
    println!("READY {}", format_ports(&addr_li));
    let _ = stdout().flush();

    let done1_gate = Gate::new(conn_cnt);
    let closed_gate = Gate::new(conn_cnt);
    let parity = Rc::new(Cell::new(0u64));

    let base = conn_cnt / port_cnt;
    let rem = conn_cnt % port_cnt;
    for (idx, listener) in listener_li.into_iter().enumerate() {
      let share = base + usize::from(idx < rem);
      let done1 = Rc::clone(&done1_gate);
      let closed = Rc::clone(&closed_gate);
      let parity = Rc::clone(&parity);
      tokio_spawn(async move {
        for _ in 0..share {
          let (mut stream, _) = listener.accept().await.expect("tokio accept");
          let done1 = Rc::clone(&done1);
          let closed = Rc::clone(&closed);
          let parity = Rc::clone(&parity);
          tokio_spawn(async move {
            let mut first = true;
            if buffered {
              let mut buf = vec![0u8; TOKIO_BUF_LEN];
              loop {
                let mut got = 0usize;
                while got < ECHO_LEN {
                  let n = stream.read(&mut buf[got..ECHO_LEN]).await.expect("read");
                  if n == 0 {
                    if got == 0 {
                      closed.bump();
                      return;
                    }
                    panic!("unexpected truncated tokio-buf read");
                  }
                  got += n;
                }
                let frame: [u8; ECHO_LEN] = buf[..ECHO_LEN].try_into().expect("slice");
                record_parity(&parity, &frame);
                stream.write_all(&frame).await.expect("write_all");
                if first {
                  first = false;
                  done1.bump();
                }
              }
            } else {
              loop {
                stream.readable().await.expect("readable");
                let mut frame = [0u8; ECHO_LEN];
                let mut got = 0usize;
                let mut eof = false;
                while got < ECHO_LEN {
                  match stream.try_read(&mut frame[got..]) {
                    Ok(0) => {
                      if got == 0 {
                        eof = true;
                        break;
                      }
                      panic!("unexpected truncated tokio-readable read");
                    }
                    Ok(n) => got += n,
                    Err(err) if err.kind() == StdErrorKind::WouldBlock => {
                      if got == 0 {
                        break;
                      }
                      stream.readable().await.expect("readable wait");
                    }
                    Err(err) => panic!("try_read error: {err}"),
                  }
                }
                if eof {
                  closed.bump();
                  return;
                }
                if got == 0 {
                  continue;
                }
                record_parity(&parity, &frame);
                tokio_try_write_all(&stream, &frame)
                  .await
                  .expect("try_write_all");
                if first {
                  first = false;
                  done1.bump();
                }
              }
            }
          });
        }
      });
    }

    done1_gate.wait().await;
    tokio_yield().await;
    let t1 = Snap::take();
    sleep(Duration::from_millis(SETTLE_MS));
    let t2 = Snap::take();
    println!("DONE_T2");
    let _ = stdout().flush();

    closed_gate.wait().await;
    tokio_yield().await;
    let t4 = Snap::take();
    emit_server_result(ServerReport {
      rt_name,
      conn_cnt,
      t0,
      t1,
      t2,
      t4,
      reclaimed_cnt: 0,
      page_cnt_t2: 0,
      parity: parity.get(),
    });
  }));
}

pub(crate) fn run_hio_readable_server(conn_cnt: usize, port_cnt: usize) {
  let rt = Runtime::new().expect("hio runtime");
  let core = NetCore::new(Rc::clone(rt.driver()));
  rt.block_on(async move {
    let mut listener_li = Vec::with_capacity(port_cnt);
    let mut addr_li = Vec::with_capacity(port_cnt);
    for _ in 0..port_cnt {
      let listener = HioListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0)).expect("hio bind");
      addr_li.push(listener.local_addr().expect("hio local_addr"));
      listener_li.push(listener);
    }
    hio_warm(&core, &listener_li).await;
    yield_now().await;
    alloc::reset_peak();
    let t0 = Snap::take();
    println!("READY {}", format_ports(&addr_li));
    let _ = stdout().flush();

    let done1_gate = Gate::new(conn_cnt);
    let closed_gate = Gate::new(conn_cnt);
    let parity = Rc::new(Cell::new(0u64));

    let base = conn_cnt / port_cnt;
    let rem = conn_cnt % port_cnt;
    for (idx, listener) in listener_li.into_iter().enumerate() {
      let share = base + usize::from(idx < rem);
      let done1 = Rc::clone(&done1_gate);
      let closed = Rc::clone(&closed_gate);
      let parity = Rc::clone(&parity);
      spawn_local(async move {
        for _ in 0..share {
          let (mut stream, _) = listener.accept().await.expect("hio accept");
          let done1 = Rc::clone(&done1);
          let closed = Rc::clone(&closed);
          let parity = Rc::clone(&parity);
          spawn_local(async move {
            let mut first = true;
            loop {
              stream.readable().await.expect("hio readable");
              let (got, frame) = hio_read_exact(&mut stream).await.expect("hio read_exact");
              if got == 0 {
                closed.bump();
                return;
              }
              if got < ECHO_LEN {
                panic!("unexpected short read in hio-readable: {got}");
              }
              record_parity(&parity, &frame);
              hio_write_all(&mut stream, &frame).await.expect("hio write");
              if first {
                first = false;
                done1.bump();
              }
            }
          });
        }
      });
    }

    done1_gate.wait().await;
    yield_now().await;
    yield_now().await;
    let t1 = Snap::take();
    sleep(Duration::from_millis(SETTLE_MS));
    let t2 = Snap::take();
    println!("DONE_T2");
    let _ = stdout().flush();

    closed_gate.wait().await;
    yield_now().await;
    let t4 = Snap::take();
    emit_server_result(ServerReport {
      rt_name: "hio-readable",
      conn_cnt,
      t0,
      t1,
      t2,
      t4,
      reclaimed_cnt: 0,
      page_cnt_t2: 0,
      parity: parity.get(),
    });
  });
}

async fn try_send_all_idle(
  idle: &mut IdleTcpSet<()>,
  key: IdleKey,
  mut data: &[u8],
) -> IoResult<()> {
  while !data.is_empty() {
    match idle.try_send(key, data) {
      Ok(0) => return Err(IoError::new(HioErrorKind::BrokenPipe)),
      Ok(n) => data = &data[n..],
      // Yield to the executor instead of spinning on a full send buffer, so the
      // same core keeps polling the accept, rearm and timer tasks.
      Err(err) if err.kind() == HioErrorKind::WouldBlock => yield_now().await,
      Err(err) => return Err(err),
    }
  }
  Ok(())
}

struct PartialFrame {
  key: u64,
  buf: [u8; ECHO_LEN],
  len: u8,
}

fn partial_remaining(partial_li: &[PartialFrame], key: IdleKey) -> usize {
  let raw = key.to_u64();
  partial_li
    .iter()
    .find(|entry| entry.key == raw)
    .map_or(ECHO_LEN, |entry| ECHO_LEN - usize::from(entry.len))
}

fn store_partial(partial_li: &mut Vec<PartialFrame>, key: IdleKey, data: &[u8]) {
  let raw = key.to_u64();
  if let Some(entry) = partial_li.iter_mut().find(|entry| entry.key == raw) {
    let cur = entry.len as usize;
    entry.buf[cur..cur + data.len()].copy_from_slice(data);
    entry.len = (cur + data.len()) as u8;
    return;
  }
  let mut buf = [0u8; ECHO_LEN];
  buf[..data.len()].copy_from_slice(data);
  partial_li.push(PartialFrame {
    key: raw,
    buf,
    len: data.len() as u8,
  });
}

fn take_ready_partial(partial_li: &mut Vec<PartialFrame>, key: IdleKey) -> Option<[u8; ECHO_LEN]> {
  let raw = key.to_u64();
  let pos = partial_li
    .iter()
    .position(|entry| entry.key == raw && usize::from(entry.len) == ECHO_LEN)?;
  Some(partial_li.swap_remove(pos).buf)
}

pub(crate) fn run_hio_idle_server(conn_cnt: usize, port_cnt: usize) {
  let rt = Runtime::new().expect("hio runtime");
  let core = NetCore::new(Rc::clone(rt.driver()));
  rt.block_on(async move {
    let mut listener_li = Vec::with_capacity(port_cnt);
    let mut addr_li = Vec::with_capacity(port_cnt);
    for _ in 0..port_cnt {
      let listener = HioListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0)).expect("hio bind");
      addr_li.push(listener.local_addr().expect("hio local_addr"));
      listener_li.push(listener);
    }
    hio_warm(&core, &listener_li).await;
    yield_now().await;
    alloc::reset_peak();
    let t0 = Snap::take();
    println!("READY {}", format_ports(&addr_li));
    let _ = stdout().flush();

    let idle_rc = Rc::new(RefCell::new(
      idle_set_on::<()>(core.clone()).expect("idle_set_on"),
    ));
    let done1_gate = Gate::new(conn_cnt);
    let parity = Rc::new(Cell::new(0u64));

    let base = conn_cnt / port_cnt;
    let rem = conn_cnt % port_cnt;
    let mut accept_li = Vec::with_capacity(port_cnt);
    for (idx, listener) in listener_li.into_iter().enumerate() {
      let share = base + usize::from(idx < rem);
      let idle_rc = Rc::clone(&idle_rc);
      let done1 = Rc::clone(&done1_gate);
      let parity = Rc::clone(&parity);
      accept_li.push(spawn_local(async move {
        let mut t1_li = Vec::with_capacity(share);
        for _ in 0..share {
          let (mut stream, _) = listener.accept().await.expect("hio accept");
          let idle_rc = Rc::clone(&idle_rc);
          let done1 = Rc::clone(&done1);
          let parity = Rc::clone(&parity);
          t1_li.push(spawn_local(async move {
            let (got, frame) = hio_read_exact(&mut stream).await.expect("hio idle t1 read");
            assert_eq!(got, ECHO_LEN, "short t1 read");
            record_parity(&parity, &frame);
            hio_write_all(&mut stream, &frame)
              .await
              .expect("hio idle t1 write");
            let _ = idle_rc
              .borrow_mut()
              .park(stream)
              .map_err(|(_, err)| err)
              .expect("park stream");
            done1.bump();
          }));
        }
        for handle in t1_li {
          handle.await.expect("t1 task join");
        }
      }));
    }

    done1_gate.wait().await;
    for handle in accept_li {
      handle.await.expect("accept task join");
    }
    yield_now().await;
    yield_now().await;

    let mut idle = match Rc::try_unwrap(idle_rc) {
      Ok(cell) => cell.into_inner(),
      Err(_) => panic!("dangling idle_rc reference"),
    };
    let t1 = Snap::take();
    let _ = idle.reclaim_idle();
    sleep(Duration::from_millis(SETTLE_MS));
    let page_cnt_t2 = idle.page_cnt();
    let t2 = Snap::take();
    println!("DONE_T2");
    let _ = stdout().flush();

    let mut closed_cnt = 0usize;
    let mut ev_li = [IdleEvent {
      key: IdleKey::from_u64(0),
      hup: false,
    }; EVENT_CAP];
    let mut scratch = [0u8; ECHO_LEN];
    let mut partial_li: Vec<PartialFrame> = Vec::new();
    let mut p = parity.get();

    while closed_cnt < conn_cnt {
      let ev_cnt = idle.wait_ready(&mut ev_li).await.expect("idle wait_ready");
      for ev in &ev_li[..ev_cnt] {
        let mut saw_close = false;
        let mut need_rearm = true;
        loop {
          let want = partial_remaining(&partial_li, ev.key);
          match idle.try_recv(ev.key, &mut scratch[..want]) {
            Ok(0) => {
              let _ = idle.close(ev.key);
              closed_cnt += 1;
              saw_close = true;
              need_rearm = false;
              break;
            }
            Ok(n) if n == ECHO_LEN && want == ECHO_LEN => {
              let frame: [u8; ECHO_LEN] = scratch;
              p ^= fnv1a64(&frame);
              try_send_all_idle(&mut idle, ev.key, &frame)
                .await
                .expect("idle try_send");
            }
            Ok(n) => {
              store_partial(&mut partial_li, ev.key, &scratch[..n]);
              if let Some(frame) = take_ready_partial(&mut partial_li, ev.key) {
                p ^= fnv1a64(&frame);
                try_send_all_idle(&mut idle, ev.key, &frame)
                  .await
                  .expect("idle try_send partial");
              }
            }
            Err(err) if err.kind() == HioErrorKind::WouldBlock => break,
            Err(_) => {
              let _ = idle.close(ev.key);
              closed_cnt += 1;
              saw_close = true;
              need_rearm = false;
              break;
            }
          }
        }
        if !saw_close && need_rearm {
          if ev.hup {
            // Peer closed after data: try one last rearm unless already empty.
            if idle.rearm(ev.key).is_err() {
              let _ = idle.close(ev.key);
              closed_cnt += 1;
            }
          } else {
            idle.rearm(ev.key).expect("idle rearm");
          }
        }
      }
    }

    // The watermark reclaims one step at a time, so drain the pages until the
    // empty live set lets the estimate decay to zero. A page still mapped here
    // means a slot was never closed, which the benchmark must surface.
    let mut reclaimed_cnt = 0usize;
    for _ in 0..usize::BITS * 3 {
      if idle.page_cnt() == 0 {
        break;
      }
      reclaimed_cnt += idle.reclaim_idle();
    }
    assert_eq!(
      idle.page_cnt(),
      0,
      "idle pages still mapped after reclaim: conn_cnt={conn_cnt}"
    );
    drop(idle);
    let t4 = Snap::take();
    emit_server_result(ServerReport {
      rt_name: "hio-idle",
      conn_cnt,
      t0,
      t1,
      t2,
      t4,
      reclaimed_cnt,
      page_cnt_t2,
      parity: p,
    });
  });
}
