// -*- coding: utf-8 -*-
//
// Copyright (C) 2024 - 2026 Michael Büsch <m@bues.ch>
//
// Licensed under the Apache License version 2.0
// or the MIT license, at your option.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use anyhow::{self as ah, Context as _, format_err as err};
use letmein_conf::Config;
use letmein_proto::{Message, MsgNetSocket, MsgUdpDispatcher, ResourceId, UserId};
use letmein_systemd::{SystemdSocket, systemd_notify_ready};
use std::{
    convert::Infallible,
    net::{Ipv6Addr, SocketAddr},
    pin::Pin,
    sync::{
        Arc,
        atomic::{self, AtomicU64},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream, UdpSocket},
    sync::watch,
    task::{self, JoinHandle},
    time,
};

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(0);

async fn sleep_forever() -> Infallible {
    loop {
        time::sleep(Duration::from_secs(31_536_000_000)).await;
    }
}

pub trait ConnectionOps {
    fn id(&self) -> u64;
    fn peer_addr(&self) -> SocketAddr;
    fn l4proto(&self) -> &'static str;
    async fn recv_msg(&self) -> ah::Result<Option<Message>>;
    async fn send_msg(&self, msg: &Message) -> ah::Result<()>;
    async fn close(&self);

    /// Arm the reclamation deadline for an unauthenticated session.
    ///
    /// The deadline is refreshed before every protocol step. A session that
    /// has not reached full authentication and whose deadline has passed is
    /// reclaimed by the session reaper.
    fn arm_reap_deadline(&self, _timeout: Duration) {}

    /// Mark the session as fully challenge-response authenticated.
    ///
    /// Fully authenticated sessions are exempt from timeout reclamation and
    /// from shutdown eviction until their protocol run finishes normally.
    fn mark_fully_authenticated(&self) {}

    /// Propagate the negotiated user/resource identifiers to the session
    /// so lifecycle rejection messages can carry them.
    fn set_session_ids(&self, _user_id: UserId, _resource_id: ResourceId) {}
}

#[derive(Debug)]
pub struct Connection {
    /// Unique identifier for the connection.
    id: u64,
    /// The underlying network socket for the connection.
    socket: MsgNetSocket,
    /// The peer address of the connection.
    peer_addr: SocketAddr,
    /// The layer 4 protocol used by the connection ("TCP" or "UDP").
    l4proto: &'static str,
    /// Signals that the connection has been closed.
    ///
    /// Every receive/send operation subscribes its own receiver, so a
    /// lifecycle rejection sent from another task is never blocked behind
    /// the protocol task's parked receive.
    closed_tx: watch::Sender<bool>,
}

impl Connection {
    fn new(socket: MsgNetSocket, peer_addr: SocketAddr, l4proto: &'static str) -> Self {
        let (closed_tx, _closed_rx) = watch::channel(false);
        Self {
            id: NEXT_CONN_ID.fetch_add(1, atomic::Ordering::Relaxed),
            socket,
            peer_addr,
            l4proto,
            closed_tx,
        }
    }
}

impl ConnectionOps for Connection {
    fn id(&self) -> u64 {
        self.id
    }

    fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    fn l4proto(&self) -> &'static str {
        self.l4proto
    }

    async fn recv_msg(&self) -> ah::Result<Option<Message>> {
        let mut closed = self.closed_tx.subscribe();
        tokio::select! {
            biased;
            _ = closed.wait_for(|&c| c) =>  Ok(None),
            res = Message::recv(&self.socket) => res,
        }
    }

    async fn send_msg(&self, msg: &Message) -> ah::Result<()> {
        let mut closed = self.closed_tx.subscribe();
        tokio::select! {
            biased;
            _ = closed.wait_for(|&c| c) => Err(err!("Connection closed")),
            res = msg.send(&self.socket) => res,
        }
    }

    async fn close(&self) {
        self.socket.close().await;
        let _ = self.closed_tx.send(true);
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // close() must have been called and awaited before dropping the object.
        assert!(self.socket.is_closed());
    }
}

/// Check whether an `accept(2)` error is transient, i.e. caused by a specific
/// (potentially malicious or misbehaving) connection attempt or by temporary
/// resource exhaustion, as opposed to the listening socket itself being broken.
fn is_transient_accept_err(e: &std::io::Error) -> bool {
    [
        Some(libc::ECONNABORTED), // Connection aborted by peer.
        Some(libc::EINTR),        // Interrupted system call.
        Some(libc::EMFILE),       // Too many open files (per-process limit).
        Some(libc::ENFILE),       // Too many open files (system-wide limit).
        Some(libc::ENOBUFS),      // No buffer space available.
        Some(libc::ENOMEM),       // Out of memory.
        Some(libc::EPERM),        // Forbidden by firewall rules.
    ]
    .contains(&e.raw_os_error())
}

fn need_retry_throttling(e: &std::io::Error) -> bool {
    [
        Some(libc::EMFILE),
        Some(libc::ENFILE),
        Some(libc::ENOBUFS),
        Some(libc::ENOMEM),
    ]
    .contains(&e.raw_os_error())
}

type TcpJoinHandle = Pin<Box<JoinHandle<ah::Result<(TcpStream, SocketAddr)>>>>;

#[allow(unreachable_code)]
fn spawn_tcp_accept(tcp: Arc<Option<TcpListener>>) -> TcpJoinHandle {
    Box::pin(task::spawn(async move {
        if let Some(tcp) = tcp.as_ref() {
            loop {
                match tcp.accept().await {
                    Ok(accepted) => return Ok(accepted),
                    Err(e) if is_transient_accept_err(&e) => {
                        eprintln!("TCP accept(): Transient error, retrying: {e}");
                        if need_retry_throttling(&e) {
                            time::sleep(Duration::from_millis(10)).await;
                        }
                    }
                    Err(e) => return Err(e).context("TCP accept() failed"),
                }
            }
        }
        sleep_forever().await;
        unreachable!();
    }))
}

type UdpJoinHandle = Pin<Box<JoinHandle<ah::Result<(Arc<MsgUdpDispatcher>, SocketAddr)>>>>;

#[allow(unreachable_code)]
fn spawn_udp_accept(udp: Arc<Option<Arc<MsgUdpDispatcher>>>) -> UdpJoinHandle {
    Box::pin(task::spawn(async move {
        if let Some(udp) = udp.as_ref() {
            // Transient errors are handled down in the UdpDispatcher,
            // so we don't need to handle them here.
            let peer_addr = udp.accept().await?;
            return Ok((Arc::clone(udp), peer_addr));
        }
        sleep_forever().await;
        unreachable!();
    }))
}

pub struct Server {
    tcp: Arc<Option<TcpListener>>,
    tcp_join: TcpJoinHandle,
    udp: Arc<Option<Arc<MsgUdpDispatcher>>>,
    udp_join: UdpJoinHandle,
}

impl Server {
    pub async fn new(conf: &Config, no_systemd: bool, max_nr_udp_conn: usize) -> ah::Result<Self> {
        let mut tcp = None;
        let mut udp = None;

        // Get socket from systemd?
        if !no_systemd {
            for socket in SystemdSocket::get_all()? {
                match socket {
                    SystemdSocket::Tcp(listener) => {
                        if tcp.is_some() {
                            return Err(err!("Received multiple TCP sockets from systemd."));
                        }
                        if !conf.port().tcp {
                            // Received socket from systemd, but TCP is not configured.
                            drop(listener);
                            continue;
                        }
                        println!("Using TCP socket from systemd.");

                        listener
                            .set_nonblocking(true)
                            .context("Set socket non-blocking")?;
                        tcp = Some(
                            TcpListener::from_std(listener)
                                .context("Convert std TcpListener to tokio TcpListener")?,
                        );
                    }
                    SystemdSocket::Udp(socket) => {
                        if udp.is_some() {
                            return Err(err!("Received multiple UDP sockets from systemd."));
                        }
                        if !conf.port().udp {
                            // Received socket from systemd, but UDP is not configured.
                            drop(socket);
                            continue;
                        }
                        println!("Using UDP socket from systemd.");

                        socket
                            .set_nonblocking(true)
                            .context("Set socket non-blocking")?;
                        udp = Some(Arc::new(MsgUdpDispatcher::new(
                            UdpSocket::from_std(socket)
                                .context("Convert std UdpSocket to tokio UdpSocket")?,
                            max_nr_udp_conn,
                        )));
                    }
                    _ => {
                        return Err(err!("Received an unusable socket from systemd."));
                    }
                }
            }

            if tcp.is_some() || udp.is_some() {
                systemd_notify_ready()?;
            }
        }

        // Without systemd.
        if tcp.is_none() && udp.is_none() {
            // TCP bind.
            if conf.port().tcp {
                tcp = Some(
                    TcpListener::bind((Ipv6Addr::UNSPECIFIED, conf.port().port))
                        .await
                        .context("Bind")?,
                );
            }
            // UDP bind.
            if conf.port().udp {
                udp = Some(Arc::new(MsgUdpDispatcher::new(
                    UdpSocket::bind((Ipv6Addr::UNSPECIFIED, conf.port().port))
                        .await
                        .context("Bind")?,
                    max_nr_udp_conn,
                )));
            }
        }

        let tcp = Arc::new(tcp);
        let tcp_join = spawn_tcp_accept(Arc::clone(&tcp));
        let udp = Arc::new(udp);
        let udp_join = spawn_udp_accept(Arc::clone(&udp));
        Ok(Self {
            tcp,
            tcp_join,
            udp,
            udp_join,
        })
    }

    pub async fn accept(&mut self) -> ah::Result<Connection> {
        loop {
            tokio::select! {
                result = &mut self.tcp_join => {
                    self.tcp_join = spawn_tcp_accept(Arc::clone(&self.tcp));
                    let (stream, peer_addr) = result??;
                    match MsgNetSocket::from_tcp(stream) {
                        Ok(ns) => return Ok(Connection::new(ns, peer_addr, "TCP")),
                        Err(e) => {
                            eprintln!("Client '{peer_addr}/TCP': ERROR: Failed create MsgNetSocket: {e}");
                        }
                    }
                }
                result = &mut self.udp_join => {
                    self.udp_join = spawn_udp_accept(Arc::clone(&self.udp));
                    let (udp_disp, peer_addr) = result??;
                    match MsgNetSocket::from_udp(udp_disp, peer_addr) {
                        Ok(ns) => return Ok(Connection::new(ns, peer_addr, "UDP")),
                        Err(e) => {
                            eprintln!("Client '{peer_addr}/UDP': ERROR: Failed create MsgNetSocket: {e}");
                        }
                    }
                }
            }
        }
    }
}

// vim: ts=4 sw=4 expandtab
