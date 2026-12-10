// -*- coding: utf-8 -*-
//
// Copyright (C) 2024 - 2026 Michael Büsch <m@bues.ch>
//
// Licensed under the Apache License version 2.0
// or the MIT license, at your option.
// SPDX-License-Identifier: Apache-2.0 OR MIT

//! Unified control-session lifecycle management.
//!
//! Every admitted knock session is represented by a [`Session`] that owns
//! its network connection and its two admission permits (per-source-IP and
//! global). The session carries an explicit authentication phase, a
//! reclamation deadline and a send gate that serializes outbound messages
//! with the terminal transition.
//!
//! Lifecycle invariants:
//!
//! * Admission is strictly bounded: both the per-IP and the global limit are
//!   enforced with non-blocking try-acquire. Over-limit connections are
//!   rejected immediately with an explicit best-effort `GoAway` and are never
//!   queued or used to evict another session.
//! * Unauthenticated sessions whose control deadline expires are reclaimed by
//!   the reaper. Reclamation performs the terminal transition (a final
//!   `GoAway`, best effort, followed by closing the connection); the permits
//!   are released as soon as the protocol task winds down, so the slots are
//!   immediately reusable.
//! * The terminal transition and every protocol send are ordered through the
//!   same send gate and the session phase. A send that starts after the
//!   transition observes the terminating phase and is refused; a send already
//!   holding the gate completes before the socket is closed. A reclaimed or
//!   force-closed session therefore cannot emit a later `Challenge` or
//!   `ComeIn`.
//! * Sessions that have completed the full challenge-response
//!   authentication are exempt from timeout reclamation and from shutdown
//!   eviction until their protocol run finishes normally.
//! * On shutdown the manager stops admission and terminates every
//!   still-unauthenticated session with an explicit `GoAway` rejection, then
//!   waits for the protocol tasks to release their slots within a tight
//!   bounded budget.

use crate::{
    limiter::{GlobalLimiterPermit, IpLimiterPermit, Limiter},
    server::{Connection, ConnectionOps},
};
use anyhow::{self as ah, format_err as err};
use letmein_proto::{Message, Operation, ResourceId, UserId};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicU8, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex as AsyncMutex, watch},
    task::JoinSet,
    time::{Interval, timeout},
};

/// Reaper scan interval.
const REAP_TICK: Duration = Duration::from_millis(20);

/// Maximum time spent sending a single lifecycle rejection message.
const REJECT_SEND_TIMEOUT: Duration = Duration::from_millis(300);

/// Budget for the concurrent fan-out termination/rejection of all sessions
/// during shutdown.
const SHUTDOWN_REJECT_BUDGET: Duration = Duration::from_millis(500);

/// Budget for waiting for protocol tasks to finish and release permits.
const SHUTDOWN_TASK_DRAIN_BUDGET: Duration = Duration::from_millis(1100);

/// Total budget handed to the accept handler during signal shutdown.
///
/// This stays below the required two-second shutdown limit with margin for
/// runtime and process teardown.
pub const SHUTDOWN_HANDLER_BUDGET: Duration = Duration::from_millis(1800);

/// Session authentication/lifecycle phase.
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    /// Admitted, but full challenge-response authentication has not
    /// completed. The session is eligible for timeout reclamation.
    Unauthenticated = 0,

    /// Full challenge-response authentication succeeded.
    /// Exempt from reclamation and shutdown eviction until the protocol run
    /// ends.
    Authenticated = 1,

    /// Terminal transition in progress/completed: a rejection may have been
    /// sent and the connection is being closed. No further protocol messages
    /// may be sent.
    Terminating = 2,
}

impl Phase {
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Authenticated,
            2 => Self::Terminating,
            _ => Self::Unauthenticated,
        }
    }
}

/// One admitted control session.
pub struct Session {
    /// Unique session/connection identifier.
    id: u64,

    /// The underlying network connection.
    conn: Arc<Connection>,

    /// Peer socket address.
    peer_addr: SocketAddr,

    /// Current lifecycle phase.
    phase: AtomicU8,

    /// Reclamation deadline for an unauthenticated session.
    deadline: StdMutex<Instant>,

    /// Serializes outbound sends with the terminal transition.
    tx_gate: AsyncMutex<()>,

    /// User identifier learned from the initial message (for rejection
    /// messages that should carry the negotiated ids).
    user_id: StdMutex<Option<UserId>>,

    /// Resource identifier learned from the initial message.
    resource_id: StdMutex<Option<ResourceId>>,

    /// Per-source-IP slot; released on drop.
    _ip_permit: IpLimiterPermit,

    /// Global slot; released on drop.
    _global_permit: GlobalLimiterPermit,

    /// Configured per-step control timeout used for deadline arming.
    control_timeout: Duration,
}

impl Session {
    /// Create a new session owning the two admission permits.
    fn new(
        conn: Arc<Connection>,
        ip_permit: IpLimiterPermit,
        global_permit: GlobalLimiterPermit,
        control_timeout: Duration,
    ) -> Arc<Self> {
        let now = Instant::now();
        Arc::new(Self {
            id: conn.id(),
            peer_addr: conn.peer_addr(),
            conn,
            phase: AtomicU8::new(Phase::Unauthenticated as u8),
            deadline: StdMutex::new(now + control_timeout),
            tx_gate: AsyncMutex::new(()),
            user_id: StdMutex::new(None),
            resource_id: StdMutex::new(None),
            _ip_permit: ip_permit,
            _global_permit: global_permit,
            control_timeout,
        })
    }

    /// Session identifier.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Peer socket address.
    #[must_use]
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    /// Layer 4 protocol used by the session ("TCP" or "UDP").
    #[must_use]
    pub fn l4proto(&self) -> &'static str {
        self.conn.l4proto()
    }

    /// Arm the reclamation deadline `timeout` from now.
    fn arm_deadline(&self, timeout: Duration) {
        *self
            .deadline
            .lock()
            .expect("Session deadline mutex poisoned") = Instant::now() + timeout;
    }

    /// Whether the reclamation deadline has passed.
    fn deadline_expired(&self, now: Instant) -> bool {
        *self
            .deadline
            .lock()
            .expect("Session deadline mutex poisoned")
            <= now
    }

    /// Current phase.
    fn phase(&self) -> Phase {
        Phase::from_u8(self.phase.load(Ordering::SeqCst))
    }

    /// Record the negotiated user/resource ids.
    pub fn set_ids(&self, user_id: UserId, resource_id: ResourceId) {
        *self.user_id.lock().expect("Session id mutex poisoned") = Some(user_id);
        *self.resource_id
            .lock()
            .expect("Session id mutex poisoned") = Some(resource_id);
    }

    /// Mark the session as fully authenticated.
    fn mark_authenticated(&self) {
        self.phase
            .store(Phase::Authenticated as u8, Ordering::SeqCst);
    }

    /// Terminal transition: send the final `GoAway` rejection and close the
    /// connection.
    ///
    /// The whole transition (phase check/CAS, rejection send, close) is
    /// performed while holding the send gate, so it is strictly ordered
    /// against protocol outbound sends.
    ///
    /// Returns `true` if this call performed the terminal transition.
    /// Returns `false` if the session was already terminating or has reached
    /// full authentication (which must not be reaped/force-closed).
    pub async fn terminate_with_goaway(&self, send_timeout: Duration) -> bool {
        // Hold the gate across the terminal decision and the rejection send.
        // A protocol send in flight holds the same gate and therefore
        // completes before the terminal transition; a protocol send that
        // starts afterwards sees the Terminating phase and is refused.
        let _gate = self.tx_gate.lock().await;

        let current = self.phase.load(Ordering::SeqCst);
        if current == Phase::Terminating as u8 {
            return false;
        }
        if current == Phase::Authenticated as u8 {
            // Fully authenticated sessions are never reaped/force-closed.
            return false;
        }
        self.phase
            .store(Phase::Terminating as u8, Ordering::SeqCst);

        let (user_id, resource_id) = {
            let user = self
                .user_id
                .lock()
                .expect("Session id mutex poisoned")
                .unwrap_or_else(|| u32::MAX.into());
            let resource = self
                .resource_id
                .lock()
                .expect("Session id mutex poisoned")
                .unwrap_or_else(|| u32::MAX.into());
            (user, resource)
        };

        let goaway = Message::new(Operation::GoAway, user_id, resource_id);
        // Best effort: a failed rejection send must not delay slot release.
        let _ = timeout(send_timeout, self.conn.send_msg(&goaway)).await;

        self.conn.close().await;
        true
    }
}

/// `ConnectionOps` implementation that routes protocol traffic through the
/// session lifecycle gate.
impl ConnectionOps for Session {
    fn id(&self) -> u64 {
        self.id
    }

    fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    fn l4proto(&self) -> &'static str {
        self.l4proto()
    }

    async fn recv_msg(&self) -> ah::Result<Option<Message>> {
        self.conn.recv_msg().await
    }

    async fn send_msg(&self, msg: &Message) -> ah::Result<()> {
        // Serialize with the terminal transition.
        let _gate = self.tx_gate.lock().await;
        if self.phase.load(Ordering::SeqCst) == Phase::Terminating as u8 {
            return Err(err!("Session terminated"));
        }
        self.conn.send_msg(msg).await
    }

    async fn close(&self) {
        self.conn.close().await;
    }

    fn arm_reap_deadline(&self, _timeout: Duration) {
        // The session stores the configured control timeout itself.
        self.arm_deadline(self.control_timeout);
    }

    fn mark_fully_authenticated(&self) {
        self.mark_authenticated();
    }

    fn set_session_ids(&self, user_id: UserId, resource_id: ResourceId) {
        self.set_ids(user_id, resource_id);
    }
}

/// Reason why a new connection was not admitted.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AdmitError {
    /// Per-source-IP limit reached.
    IpLimit,
    /// Global limit reached.
    GlobalLimit,
    /// Shutdown has started; no new sessions are accepted.
    ShuttingDown,
}

/// Shared session registry and admission control.
pub struct SessionManager {
    /// The two strict admission limiters.
    limiter: Limiter,

    /// All currently registered sessions, keyed by session id.
    sessions: StdMutex<HashMap<u64, Arc<Session>>>,

    /// Set when graceful shutdown starts.
    shutting_down: AtomicBool,

    /// Fired (with `true`) when shutdown starts; wakes accept/reaper loops.
    shutdown_tx: watch::Sender<bool>,

    /// Control timeout used for newly admitted sessions.
    control_timeout: Duration,
}

impl SessionManager {
    /// Create a new session manager.
    #[must_use]
    pub fn new(opts: &crate::Opts, control_timeout: Duration) -> Arc<Self> {
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        Arc::new(Self {
            limiter: Limiter::new(opts),
            sessions: StdMutex::new(HashMap::new()),
            shutting_down: AtomicBool::new(false),
            shutdown_tx,
            control_timeout,
        })
    }

    /// Subscribe to shutdown notifications.
    #[must_use]
    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    /// Whether shutdown has started.
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    /// Begin graceful shutdown: stop admission and wake all loops.
    pub fn begin_shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        let _ = self.shutdown_tx.send(true);
    }

    /// Admit a newly accepted connection.
    ///
    /// On success the returned [`Session`] is registered and owns the
    /// permits. On failure no session is registered and no permits are
    /// held; the caller must reject and close the raw connection.
    pub fn admit(&self, conn: Arc<Connection>) -> Result<Arc<Session>, AdmitError> {
        if self.is_shutting_down() {
            return Err(AdmitError::ShuttingDown);
        }

        let peer_ip = conn.peer_addr().ip();

        // First the per-source-IP limit. Acquisition is non-blocking and the
        // count is released automatically when the permit drops.
        let Some(ip_permit) = self.limiter.ip_lim.acquire_permit(peer_ip) else {
            eprintln!(
                "Client '{peer_ip}': ERROR: \
                 Too many simultaneous connections from this IP (per-IP limit). \
                 Rejecting new session."
            );
            return Err(AdmitError::IpLimit);
        };

        // Then the global limit. Acquisition is non-blocking: at capacity the
        // new session is rejected immediately instead of waiting, queueing or
        // evicting an existing session.
        let Some(global_permit) = self.limiter.global_lim.try_acquire() else {
            // Drop the IP permit again so the per-IP count is released.
            drop(ip_permit);
            eprintln!(
                "Client '{peer_ip}': ERROR: \
                 Too many simultaneous connections (global limit {}). \
                 Rejecting new session.",
                self.limiter.global_lim.max_permits(),
            );
            return Err(AdmitError::GlobalLimit);
        };

        let session = Session::new(conn, ip_permit, global_permit, self.control_timeout);
        self.sessions
            .lock()
            .expect("Session registry mutex poisoned")
            .insert(session.id(), Arc::clone(&session));
        Ok(session)
    }

    /// Remove a session from the registry after its protocol task finished.
    ///
    /// The session's permits are released when the last `Arc<Session>`
    /// (including the one owned by the finishing task) is dropped.
    pub fn unregister(&self, id: u64) {
        self.sessions
            .lock()
            .expect("Session registry mutex poisoned")
            .remove(&id);
    }

    /// Snapshot all registered sessions.
    fn snapshot(&self) -> Vec<Arc<Session>> {
        self.sessions
            .lock()
            .expect("Session registry mutex poisoned")
            .values()
            .cloned()
            .collect()
    }

    /// Scan for expired unauthenticated sessions and reclaim them.
    pub async fn reap_expired(&self) {
        let now = Instant::now();
        let expired: Vec<Arc<Session>> = {
            let sessions = self
                .sessions
                .lock()
                .expect("Session registry mutex poisoned");
            sessions
                .values()
                .filter(|session| {
                    session.phase() == Phase::Unauthenticated && session.deadline_expired(now)
                })
                .cloned()
                .collect()
        };

        for session in expired {
            if session.terminate_with_goaway(REJECT_SEND_TIMEOUT).await {
                eprintln!(
                    "Session {} from '{}' reclaimed after control timeout; slot released.",
                    session.id(),
                    session.peer_addr().ip()
                );
            }
        }
    }

    /// Run the periodic reaper until shutdown.
    pub async fn run_reaper(self: Arc<Self>, mut shutdown_rx: watch::Receiver<bool>) {
        let mut tick: Interval = tokio::time::interval(REAP_TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = tick.tick() => {
                    self.reap_expired().await;
                }
                _ = shutdown_rx.changed() => {
                    break;
                }
            }
        }
    }

    /// Graceful shutdown drain.
    ///
    /// Reject and close every still-unauthenticated session (concurrently),
    /// then wait for the session protocol tasks to finish and release their
    /// slots. All waits are bounded so the whole shutdown stays inside the
    /// two-second budget.
    pub async fn drain_on_shutdown(&self, session_tasks: &mut JoinSet<()>) {
        // Fan out the terminal rejection to all registered sessions.
        let sessions = self.snapshot();
        let mut terminators: JoinSet<bool> = JoinSet::new();
        for session in sessions {
            terminators.spawn(async move {
                session
                    .terminate_with_goaway(REJECT_SEND_TIMEOUT)
                    .await
            });
        }
        let _ = timeout(SHUTDOWN_REJECT_BUDGET, async {
            while terminators.join_next().await.is_some() {}
        })
        .await;
        // Dropping the JoinSet aborts any terminator still stuck.
        drop(terminators);

        // Wait for protocol tasks to observe the closures, return and drop
        // their sessions (and permits).
        let _ = timeout(SHUTDOWN_TASK_DRAIN_BUDGET, async {
            while session_tasks.join_next().await.is_some() {}
        })
        .await;
    }
}

/// Send an explicit rejection to a connection that was never admitted
/// (limit reached or shutdown) and close it.
///
/// The rejection uses wildcard user/resource ids because the initial message
/// has not been parsed yet at the admission layer.
pub async fn reject_unadmitted(conn: &Connection) {
    let goaway = Message::new(Operation::GoAway, u32::MAX.into(), u32::MAX.into());
    let _ = timeout(REJECT_SEND_TIMEOUT, conn.send_msg(&goaway)).await;
    conn.close().await;
}

// vim: ts=4 sw=4 expandtab
