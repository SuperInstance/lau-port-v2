//! # lau-port-v2
//!
//! Async-native message port system that replaces `blocking_lock()` deadlock risks
//! found in hermes-construct's port.rs with proper tokio::mpsc-backed ports.
//!
//! ## Core types
//! - [`AsyncPort`] — async trait for message ports
//! - [`ChannelPort`] — tokio::mpsc paired ports (the fix for `blocking_lock`)
//! - [`BroadcastPort`] — fan-out to multiple subscribers
//! - [`MultiplexPort`] — poll multiple ports from one interface
//! - [`BufferedPort`] — outgoing queue with overflow strategies

use std::cmp::Ordering;
use std::collections::HashMap;
use std::time::Duration;

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

use async_trait::async_trait;
use tokio::sync::mpsc;

// ---------------------------------------------------------------------------
// PortError
// ---------------------------------------------------------------------------

/// Errors that can occur during port operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PortError {
    /// The port has been closed.
    Closed,
    /// The operation timed out.
    Timeout,
    /// An I/O-style error occurred.
    Io(String),
    /// The port's internal buffer/channel is full.
    Full,
    /// The remote end has disconnected.
    Disconnected,
}

impl std::fmt::Display for PortError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PortError::Closed => write!(f, "port is closed"),
            PortError::Timeout => write!(f, "operation timed out"),
            PortError::Io(e) => write!(f, "I/O error: {e}"),
            PortError::Full => write!(f, "port is full"),
            PortError::Disconnected => write!(f, "remote end disconnected"),
        }
    }
}

impl std::error::Error for PortError {}

// ---------------------------------------------------------------------------
// MessagePriority
// ---------------------------------------------------------------------------

/// Message priority level, ordered `Low < Normal < High < Critical`.
/// No port in this crate reorders messages by priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MessagePriority {
    Low = 0,
    Normal = 1,
    High = 2,
    Critical = 3,
}

impl PartialOrd for MessagePriority {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MessagePriority {
    fn cmp(&self, other: &Self) -> Ordering {
        (*self as u8).cmp(&(*other as u8))
    }
}

// ---------------------------------------------------------------------------
// PortMessage
// ---------------------------------------------------------------------------

/// A message travelling through a port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortMessage {
    pub id: String,
    pub source: String,
    pub content: String,
    pub timestamp: u64,
    pub metadata: HashMap<String, String>,
    pub priority: MessagePriority,
}

impl PortMessage {
    /// Convenience constructor.
    pub fn new(source: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            id: uuid_lite(),
            source: source.into(),
            content: content.into(),
            timestamp: now_millis(),
            metadata: HashMap::new(),
            priority: MessagePriority::Normal,
        }
    }

    /// Builder-style: set priority.
    pub fn with_priority(mut self, p: MessagePriority) -> Self {
        self.priority = p;
        self
    }

    /// Builder-style: insert metadata.
    pub fn with_metadata(mut self, key: impl Into<String>, val: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), val.into());
        self
    }
}

/// Cheap unique-ish id without pulling in uuid crate.
fn uuid_lite() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let c = COUNTER.fetch_add(1, Ordering::Relaxed);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{ts:x}-{c:x}")
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// ---------------------------------------------------------------------------
// PortStats
// ---------------------------------------------------------------------------

/// Operational statistics for a port.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PortStats {
    pub sent: u64,
    pub received: u64,
    pub dropped: u64,
    pub errors: u64,
    pub last_activity: Option<u64>,
}

impl PortStats {
    pub fn new() -> Self {
        Self::default()
    }
}

// ---------------------------------------------------------------------------
// AsyncPort trait
// ---------------------------------------------------------------------------

/// Async-native message port. No `blocking_lock()` anywhere.
#[async_trait]
pub trait AsyncPort: Send + Sync {
    /// Hand a message over without waiting. `Ok(Some(message))` gives it
    /// back because there is no room.
    fn try_send(&mut self, message: PortMessage) -> Result<Option<PortMessage>, PortError>;
    /// Send a message through the port.
    async fn send(&mut self, message: PortMessage) -> Result<(), PortError>;
    /// Receive the next message, waiting if necessary.
    async fn receive(&mut self) -> Result<Option<PortMessage>, PortError>;
    /// Poll for a message with a timeout.
    async fn poll(&mut self, timeout: Duration) -> Result<Option<PortMessage>, PortError>;
    /// Whether the port is still active.
    fn is_active(&self) -> bool;
    /// Endpoint identifier (for debugging / multiplexing).
    fn endpoint(&self) -> &str;
    /// Gracefully close the port.
    async fn close(&mut self) -> Result<(), PortError>;
}

// ---------------------------------------------------------------------------
// ChannelPort — the core fix
// ---------------------------------------------------------------------------

/// A tokio::mpsc-backed bidirectional port pair. No `blocking_lock()`.
///
/// Create with [`ChannelPort::pair`].
pub struct ChannelPort {
    tx: Option<mpsc::Sender<PortMessage>>,
    rx: mpsc::Receiver<PortMessage>,
    endpoint_name: String,
    active: bool,
    stats: PortStats,
}

impl ChannelPort {
    /// Create a paired (A→B, B→A) channel port pair with the given per-direction capacity.
    /// A capacity of 0 becomes 1; very large values are capped at tokio's maximum.
    pub fn pair(capacity: usize) -> (Self, Self) {
        let (tx_a, rx_b) = mpsc::channel(clamp_capacity(capacity));
        let (tx_b, rx_a) = mpsc::channel(clamp_capacity(capacity));
        let a = Self {
            tx: Some(tx_a),
            rx: rx_a,
            endpoint_name: "channel-a".into(),
            active: true,
            stats: PortStats::new(),
        };
        let b = Self {
            tx: Some(tx_b),
            rx: rx_b,
            endpoint_name: "channel-b".into(),
            active: true,
            stats: PortStats::new(),
        };
        (a, b)
    }

    /// Create a pair with custom endpoint names.
    pub fn pair_named(capacity: usize, name_a: &str, name_b: &str) -> (Self, Self) {
        let (tx_a, rx_b) = mpsc::channel(clamp_capacity(capacity));
        let (tx_b, rx_a) = mpsc::channel(clamp_capacity(capacity));
        let a = Self {
            tx: Some(tx_a),
            rx: rx_a,
            endpoint_name: name_a.into(),
            active: true,
            stats: PortStats::new(),
        };
        let b = Self {
            tx: Some(tx_b),
            rx: rx_b,
            endpoint_name: name_b.into(),
            active: true,
            stats: PortStats::new(),
        };
        (a, b)
    }

    /// Snapshot stats.
    pub fn stats(&self) -> &PortStats {
        &self.stats
    }
}

fn clamp_capacity(capacity: usize) -> usize {
    capacity.clamp(1, tokio::sync::Semaphore::MAX_PERMITS)
}

#[async_trait]
impl AsyncPort for ChannelPort {
    fn try_send(&mut self, message: PortMessage) -> Result<Option<PortMessage>, PortError> {
        let tx = match (&self.tx, self.active) {
            (Some(tx), true) => tx,
            _ => return Err(PortError::Closed),
        };
        match tx.try_send(message) {
            Ok(()) => {
                self.stats.sent += 1;
                self.stats.last_activity = Some(now_millis());
                Ok(None)
            }
            Err(mpsc::error::TrySendError::Full(m)) => Ok(Some(m)),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.stats.errors += 1;
                Err(PortError::Disconnected)
            }
        }
    }

    async fn send(&mut self, message: PortMessage) -> Result<(), PortError> {
        let tx = match (&self.tx, self.active) {
            (Some(tx), true) => tx,
            _ => return Err(PortError::Closed),
        };
        match tx.send(message).await {
            Ok(()) => {
                self.stats.sent += 1;
                self.stats.last_activity = Some(now_millis());
                Ok(())
            }
            // Messages the peer sent before leaving can still be received.
            Err(_) => {
                self.stats.errors += 1;
                Err(PortError::Disconnected)
            }
        }
    }

    async fn receive(&mut self) -> Result<Option<PortMessage>, PortError> {
        if !self.active {
            return Err(PortError::Closed);
        }
        match self.rx.recv().await {
            Some(msg) => {
                self.stats.received += 1;
                self.stats.last_activity = Some(now_millis());
                Ok(Some(msg))
            }
            None => {
                self.active = false;
                Ok(None)
            }
        }
    }

    async fn poll(&mut self, timeout: Duration) -> Result<Option<PortMessage>, PortError> {
        if !self.active {
            return Err(PortError::Closed);
        }
        match tokio::time::timeout(timeout, self.rx.recv()).await {
            Ok(Some(msg)) => {
                self.stats.received += 1;
                self.stats.last_activity = Some(now_millis());
                Ok(Some(msg))
            }
            Ok(None) => {
                self.active = false;
                Ok(None)
            }
            Err(_) => Ok(None),
        }
    }

    fn is_active(&self) -> bool {
        self.active
    }

    fn endpoint(&self) -> &str {
        &self.endpoint_name
    }

    async fn close(&mut self) -> Result<(), PortError> {
        self.active = false;
        self.tx = None; // the peer sees the end of the stream
        self.rx.close();
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// BroadcastPort
// ---------------------------------------------------------------------------

/// Fan-out port: messages sent here are broadcast to all subscribers.
pub struct BroadcastPort {
    subscribers: Vec<mpsc::Sender<PortMessage>>,
    endpoint_name: String,
    active: bool,
    stats: PortStats,
}

impl BroadcastPort {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            subscribers: Vec::new(),
            endpoint_name: name.into(),
            active: true,
            stats: PortStats::new(),
        }
    }

    /// Subscribe to broadcasts. Returns a receiver that will get every message sent.
    pub fn subscribe(&mut self) -> mpsc::Receiver<PortMessage> {
        const SUB_CAPACITY: usize = 256;
        let (tx, rx) = mpsc::channel(SUB_CAPACITY);
        self.subscribers.push(tx);
        rx
    }

    /// Current subscriber count.
    pub fn subscriber_count(&self) -> usize {
        self.subscribers.len()
    }

    /// Snapshot stats.
    pub fn stats(&self) -> &PortStats {
        &self.stats
    }
}

#[async_trait]
impl AsyncPort for BroadcastPort {
    /// Never waits: a full subscriber misses the message, counted in `dropped`.
    fn try_send(&mut self, message: PortMessage) -> Result<Option<PortMessage>, PortError> {
        if !self.active {
            return Err(PortError::Closed);
        }
        // Retain only live subscribers.
        let (mut sent, mut dropped) = (0u64, 0u64);
        self.subscribers
            .retain(|tx| match tx.try_send(message.clone()) {
                Ok(()) => {
                    sent += 1;
                    true
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    dropped += 1;
                    true
                }
                Err(mpsc::error::TrySendError::Closed(_)) => false,
            });
        self.stats.sent += sent;
        self.stats.dropped += dropped;
        self.stats.last_activity = Some(now_millis());
        Ok(None)
    }

    async fn send(&mut self, message: PortMessage) -> Result<(), PortError> {
        self.try_send(message).map(|_| ())
    }

    async fn receive(&mut self) -> Result<Option<PortMessage>, PortError> {
        // BroadcastPort doesn't receive — it only sends.
        Err(PortError::Io("broadcast port is send-only".into()))
    }

    async fn poll(&mut self, _timeout: Duration) -> Result<Option<PortMessage>, PortError> {
        Err(PortError::Io("broadcast port is send-only".into()))
    }

    fn is_active(&self) -> bool {
        self.active
    }

    fn endpoint(&self) -> &str {
        &self.endpoint_name
    }

    async fn close(&mut self) -> Result<(), PortError> {
        self.active = false;
        self.subscribers.clear();
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// MultiplexPort
// ---------------------------------------------------------------------------

/// Wraps multiple [`AsyncPort`]s and provides unified receive/poll across all of them.
pub struct MultiplexPort {
    ports: Vec<Box<dyn AsyncPort>>,
    endpoint_name: String,
    /// Where the next round of polling starts, so no port is starved.
    next: usize,
}

impl MultiplexPort {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            ports: Vec::new(),
            endpoint_name: name.into(),
            next: 0,
        }
    }

    /// Add a port to the multiplexer.
    pub fn add_port(&mut self, port: Box<dyn AsyncPort>) {
        self.ports.push(port);
    }

    /// Number of managed ports.
    pub fn port_count(&self) -> usize {
        self.ports.len()
    }

    /// Wait for a message from whichever port has one first.
    ///
    /// Ports are checked in turn with a zero timeout, about once a
    /// millisecond, so a custom port must return a ready message on a zero
    /// timeout. Returns `Ok(None)` when no port is active any more. Cancel safe
    /// if the ports' `poll` is.
    pub async fn receive_any(&mut self) -> Result<Option<PortMessage>, PortError> {
        let count = self.ports.len();
        if count == 0 {
            return Err(PortError::Closed);
        }
        loop {
            let (mut live, mut failed) = (false, None);
            for k in 0..count {
                let i = (self.next + k) % count;
                let port = &mut self.ports[i];
                if !port.is_active() {
                    continue;
                }
                match port.poll(Duration::ZERO).await {
                    Ok(Some(msg)) => {
                        self.next = (i + 1) % count;
                        return Ok(Some(msg));
                    }
                    Ok(None) => live |= port.is_active(),
                    Err(e) => failed = Some(e),
                }
            }
            if !live {
                return failed.map_or(Ok(None), Err);
            }
            tokio::time::sleep(RETRY).await;
        }
    }
}

/// How often waiting ports try again.
const RETRY: Duration = Duration::from_millis(1);

#[async_trait]
impl AsyncPort for MultiplexPort {
    fn try_send(&mut self, message: PortMessage) -> Result<Option<PortMessage>, PortError> {
        match self.ports.iter_mut().find(|p| p.is_active()) {
            Some(port) => port.try_send(message),
            None => Err(PortError::Closed),
        }
    }

    async fn send(&mut self, message: PortMessage) -> Result<(), PortError> {
        // Send to the first active port.
        for port in &mut self.ports {
            if port.is_active() {
                return port.send(message).await;
            }
        }
        Err(PortError::Closed)
    }

    async fn receive(&mut self) -> Result<Option<PortMessage>, PortError> {
        self.receive_any().await
    }

    async fn poll(&mut self, timeout: Duration) -> Result<Option<PortMessage>, PortError> {
        tokio::time::timeout(timeout, self.receive_any())
            .await
            .unwrap_or(Ok(None))
    }

    fn is_active(&self) -> bool {
        self.ports.iter().any(|p| p.is_active())
    }

    fn endpoint(&self) -> &str {
        &self.endpoint_name
    }

    async fn close(&mut self) -> Result<(), PortError> {
        for port in &mut self.ports {
            let _ = port.close().await;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// BufferedPort
// ---------------------------------------------------------------------------

/// Overflow strategy for [`BufferedPort`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowStrategy {
    DropOldest,
    DropNewest,
    Refuse,
}

/// An outgoing queue in front of any [`AsyncPort`].
///
/// `send` never waits: what the inner port cannot take yet is queued, and the
/// overflow strategy applies when the queue is full. Queued messages move on
/// during later `send`, `receive`, `poll` or [`BufferedPort::flush`] calls; there is
/// no background task. Incoming messages come straight from the inner port.
pub struct BufferedPort {
    inner: Box<dyn AsyncPort>,
    buffer: std::collections::VecDeque<PortMessage>,
    capacity: usize,
    strategy: OverflowStrategy,
    dropped: u64,
    stats: PortStats,
}

impl BufferedPort {
    pub fn new(inner: Box<dyn AsyncPort>, capacity: usize, strategy: OverflowStrategy) -> Self {
        Self {
            inner,
            buffer: std::collections::VecDeque::new(),
            capacity,
            strategy,
            dropped: 0,
            stats: PortStats::new(),
        }
    }

    /// Hand over as much of the queue as the inner port takes right now.
    fn push_ready(&mut self) -> Result<(), PortError> {
        while let Some(front) = self.buffer.front() {
            if self.inner.try_send(front.clone())?.is_some() {
                break;
            }
            self.buffer.pop_front();
            self.count_sent();
        }
        Ok(())
    }

    fn count_sent(&mut self) {
        self.stats.sent += 1;
        self.stats.last_activity = Some(now_millis());
    }

    fn count_dropped(&mut self, n: u64) {
        self.dropped += n;
        self.stats.dropped += n;
    }

    /// Wait until the whole queue has been handed to the inner port.
    pub async fn flush(&mut self) -> Result<(), PortError> {
        loop {
            self.push_ready()?;
            if self.buffer.is_empty() {
                return Ok(());
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    /// Wait for an incoming message while still moving the queue on.
    async fn next_incoming(&mut self) -> Result<Option<PortMessage>, PortError> {
        loop {
            // A send failure is reported by `send` and `flush`; it must not
            // hide messages that are waiting to be received.
            let failed = self.push_ready().is_err();
            if !self.inner.is_active() {
                return Ok(None);
            }
            let result = if self.buffer.is_empty() || failed {
                self.inner.receive().await
            } else {
                match self.inner.poll(RETRY).await {
                    Ok(None) => continue,
                    other => other,
                }
            };
            if let Ok(Some(_)) = &result {
                self.stats.received += 1;
                self.stats.last_activity = Some(now_millis());
            }
            return result;
        }
    }

    /// Messages currently in the buffer.
    pub fn buffered_count(&self) -> usize {
        self.buffer.len()
    }

    /// Total dropped due to overflow.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    /// Snapshot stats.
    pub fn stats(&self) -> &PortStats {
        &self.stats
    }
}

#[async_trait]
impl AsyncPort for BufferedPort {
    /// Never returns the message: it is sent, queued, dropped or refused.
    fn try_send(&mut self, message: PortMessage) -> Result<Option<PortMessage>, PortError> {
        self.push_ready()?;
        let message = if self.buffer.is_empty() {
            match self.inner.try_send(message)? {
                None => {
                    self.count_sent();
                    return Ok(None);
                }
                Some(m) => m,
            }
        } else {
            message
        };
        if self.buffer.len() < self.capacity {
            self.buffer.push_back(message);
            return Ok(None);
        }
        match self.strategy {
            OverflowStrategy::DropOldest => {
                if self.buffer.pop_front().is_some() {
                    self.buffer.push_back(message);
                }
                self.count_dropped(1);
            }
            OverflowStrategy::DropNewest => self.count_dropped(1),
            OverflowStrategy::Refuse => {
                self.stats.errors += 1;
                return Err(PortError::Full);
            }
        }
        Ok(None)
    }

    async fn send(&mut self, message: PortMessage) -> Result<(), PortError> {
        self.try_send(message).map(|_| ())
    }

    async fn receive(&mut self) -> Result<Option<PortMessage>, PortError> {
        self.next_incoming().await
    }

    async fn poll(&mut self, timeout: Duration) -> Result<Option<PortMessage>, PortError> {
        if timeout.is_zero() {
            // Do not let an expired timer skip a message that is ready.
            let _ = self.push_ready();
            if !self.inner.is_active() {
                return Ok(None);
            }
            let result = self.inner.poll(timeout).await;
            if let Ok(Some(_)) = &result {
                self.stats.received += 1;
                self.stats.last_activity = Some(now_millis());
            }
            return result;
        }
        tokio::time::timeout(timeout, self.next_incoming())
            .await
            .unwrap_or(Ok(None))
    }

    fn is_active(&self) -> bool {
        self.inner.is_active()
    }

    fn endpoint(&self) -> &str {
        self.inner.endpoint()
    }

    async fn close(&mut self) -> Result<(), PortError> {
        // Call `flush` first to wait for delivery; what is left is dropped.
        let _ = self.push_ready();
        self.count_dropped(self.buffer.len() as u64);
        self.buffer.clear();
        self.inner.close().await
    }
}

// ===========================================================================
// TESTS
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;

    // ---- PortError ----

    #[test]
    fn port_error_display() {
        assert_eq!(PortError::Closed.to_string(), "port is closed");
        assert_eq!(PortError::Timeout.to_string(), "operation timed out");
        assert!(PortError::Io("disk".into()).to_string().contains("disk"));
        assert_eq!(PortError::Full.to_string(), "port is full");
        assert_eq!(
            PortError::Disconnected.to_string(),
            "remote end disconnected"
        );
    }

    #[test]
    fn port_error_equality() {
        assert_eq!(PortError::Closed, PortError::Closed);
        assert_ne!(PortError::Closed, PortError::Timeout);
    }

    // ---- MessagePriority ----

    #[test]
    fn priority_ordering() {
        assert!(MessagePriority::Critical > MessagePriority::High);
        assert!(MessagePriority::High > MessagePriority::Normal);
        assert!(MessagePriority::Normal > MessagePriority::Low);
        assert_eq!(MessagePriority::Normal, MessagePriority::Normal);
    }

    #[test]
    fn priority_ord_impl() {
        let mut v = vec![
            MessagePriority::Low,
            MessagePriority::Critical,
            MessagePriority::Normal,
        ];
        v.sort();
        assert_eq!(
            v,
            vec![
                MessagePriority::Low,
                MessagePriority::Normal,
                MessagePriority::Critical,
            ]
        );
    }

    // ---- PortMessage ----

    #[test]
    fn port_message_new() {
        let msg = PortMessage::new("src", "hello");
        assert_eq!(msg.source, "src");
        assert_eq!(msg.content, "hello");
        assert_eq!(msg.priority, MessagePriority::Normal);
        assert!(msg.metadata.is_empty());
        assert!(!msg.id.is_empty());
        assert!(msg.timestamp > 0);
    }

    #[test]
    fn port_message_builder() {
        let msg = PortMessage::new("a", "b")
            .with_priority(MessagePriority::Critical)
            .with_metadata("key", "val");
        assert_eq!(msg.priority, MessagePriority::Critical);
        assert_eq!(msg.metadata.get("key").unwrap(), "val");
    }

    #[test]
    fn port_message_unique_ids() {
        let a = PortMessage::new("x", "y");
        let b = PortMessage::new("x", "y");
        assert_ne!(a.id, b.id);
    }

    // ---- PortStats ----

    #[test]
    fn port_stats_default() {
        let s = PortStats::default();
        assert_eq!(s.sent, 0);
        assert_eq!(s.received, 0);
        assert_eq!(s.dropped, 0);
        assert_eq!(s.errors, 0);
        assert_eq!(s.last_activity, None);
    }

    // ---- ChannelPort ----

    #[tokio::test]
    async fn channel_port_pair_send_receive() {
        let (mut a, mut b) = ChannelPort::pair(16);
        let msg = PortMessage::new("a", "hello b");
        a.send(msg.clone()).await.unwrap();
        let received = b.receive().await.unwrap().unwrap();
        assert_eq!(received.content, "hello b");
        assert_eq!(received.source, "a");
    }

    #[tokio::test]
    async fn channel_port_bidirectional() {
        let (mut a, mut b) = ChannelPort::pair(8);
        a.send(PortMessage::new("a", "to b")).await.unwrap();
        b.send(PortMessage::new("b", "to a")).await.unwrap();
        assert_eq!(b.receive().await.unwrap().unwrap().content, "to b");
        assert_eq!(a.receive().await.unwrap().unwrap().content, "to a");
    }

    #[tokio::test]
    async fn channel_port_is_active() {
        let (a, _b) = ChannelPort::pair(4);
        assert!(a.is_active());
    }

    #[tokio::test]
    async fn channel_port_close() {
        let (mut a, mut _b) = ChannelPort::pair(4);
        assert!(a.is_active());
        a.close().await.unwrap();
        assert!(!a.is_active());
        let err = a.send(PortMessage::new("x", "y")).await.unwrap_err();
        assert_eq!(err, PortError::Closed);
    }

    #[tokio::test]
    async fn channel_port_receive_none_when_closed() {
        let (mut a, b) = ChannelPort::pair(4);
        drop(b); // Close the other end
                 // Send will fail because receiver is gone
                 // But the channel may still have capacity—send succeeds until the sender detects closure.
                 // Actually, with mpsc, send succeeds as long as the channel has capacity even if receiver is dropped.
                 // Let's drain and then try to receive.
        let result = a.receive().await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn channel_port_poll_timeout() {
        let (mut a, _b) = ChannelPort::pair(4);
        let start = tokio::time::Instant::now();
        let result = a.poll(Duration::from_millis(50)).await.unwrap();
        assert!(result.is_none());
        assert!(start.elapsed() >= Duration::from_millis(40));
    }

    #[tokio::test]
    async fn channel_port_poll_gets_message() {
        let (mut a, mut b) = ChannelPort::pair(4);
        a.send(PortMessage::new("a", "hi")).await.unwrap();
        let result = b.poll(Duration::from_secs(1)).await.unwrap().unwrap();
        assert_eq!(result.content, "hi");
    }

    #[tokio::test]
    async fn channel_port_endpoint() {
        let (a, b) = ChannelPort::pair(4);
        assert_eq!(a.endpoint(), "channel-a");
        assert_eq!(b.endpoint(), "channel-b");
    }

    #[tokio::test]
    async fn channel_port_named() {
        let (a, b) = ChannelPort::pair_named(4, "client", "server");
        assert_eq!(a.endpoint(), "client");
        assert_eq!(b.endpoint(), "server");
    }

    #[tokio::test]
    async fn channel_port_stats() {
        let (mut a, mut b) = ChannelPort::pair(16);
        a.send(PortMessage::new("a", "1")).await.unwrap();
        a.send(PortMessage::new("a", "2")).await.unwrap();
        assert_eq!(a.stats().sent, 2);
        b.receive().await.unwrap().unwrap();
        b.receive().await.unwrap().unwrap();
        assert_eq!(b.stats().received, 2);
        assert!(a.stats().last_activity.is_some());
    }

    #[tokio::test]
    async fn channel_port_multiple_messages() {
        let (mut a, mut b) = ChannelPort::pair(32);
        for i in 0..10 {
            a.send(PortMessage::new("a", format!("msg-{i}")))
                .await
                .unwrap();
        }
        for i in 0..10 {
            let msg = b.receive().await.unwrap().unwrap();
            assert_eq!(msg.content, format!("msg-{i}"));
        }
    }

    #[tokio::test]
    async fn channel_port_poll_when_closed() {
        let (mut a, _b) = ChannelPort::pair(4);
        a.close().await.unwrap();
        let err = a.poll(Duration::from_millis(10)).await.unwrap_err();
        assert_eq!(err, PortError::Closed);
    }

    #[tokio::test]
    async fn channel_port_receive_after_close() {
        let (mut a, _b) = ChannelPort::pair(4);
        a.close().await.unwrap();
        let err = a.receive().await.unwrap_err();
        assert_eq!(err, PortError::Closed);
    }

    // ---- BroadcastPort ----

    #[tokio::test]
    async fn broadcast_single_subscriber() {
        let mut bp = BroadcastPort::new("events");
        let mut rx = bp.subscribe();
        bp.send(PortMessage::new("sys", "alert")).await.unwrap();
        let msg = rx.recv().await.unwrap();
        assert_eq!(msg.content, "alert");
    }

    #[tokio::test]
    async fn broadcast_multiple_subscribers() {
        let mut bp = BroadcastPort::new("events");
        let mut rx1 = bp.subscribe();
        let mut rx2 = bp.subscribe();
        let mut rx3 = bp.subscribe();
        bp.send(PortMessage::new("sys", "broadcast!"))
            .await
            .unwrap();
        assert_eq!(rx1.recv().await.unwrap().content, "broadcast!");
        assert_eq!(rx2.recv().await.unwrap().content, "broadcast!");
        assert_eq!(rx3.recv().await.unwrap().content, "broadcast!");
        assert_eq!(bp.subscriber_count(), 3);
    }

    #[tokio::test]
    async fn broadcast_receive_error() {
        let mut bp = BroadcastPort::new("ev");
        let err = bp.receive().await.unwrap_err();
        assert!(matches!(err, PortError::Io(_)));
    }

    #[tokio::test]
    async fn broadcast_poll_error() {
        let mut bp = BroadcastPort::new("ev");
        let err = bp.poll(Duration::from_millis(10)).await.unwrap_err();
        assert!(matches!(err, PortError::Io(_)));
    }

    #[tokio::test]
    async fn broadcast_close() {
        let mut bp = BroadcastPort::new("ev");
        assert!(bp.is_active());
        bp.close().await.unwrap();
        assert!(!bp.is_active());
        assert_eq!(bp.subscriber_count(), 0);
    }

    #[tokio::test]
    async fn broadcast_send_after_close() {
        let mut bp = BroadcastPort::new("ev");
        bp.close().await.unwrap();
        let err = bp.send(PortMessage::new("x", "y")).await.unwrap_err();
        assert_eq!(err, PortError::Closed);
    }

    #[tokio::test]
    async fn broadcast_stats() {
        let mut bp = BroadcastPort::new("ev");
        let _rx = bp.subscribe();
        bp.send(PortMessage::new("s", "m1")).await.unwrap();
        bp.send(PortMessage::new("s", "m2")).await.unwrap();
        assert_eq!(bp.stats().sent, 2);
    }

    #[tokio::test]
    async fn broadcast_dead_subscriber_pruned() {
        let mut bp = BroadcastPort::new("ev");
        {
            let rx = bp.subscribe();
            drop(rx);
            // Give it a moment to close.
        }
        // send should still work and prune the dead subscriber.
        bp.send(PortMessage::new("s", "ping")).await.unwrap();
        // After send, dead subscriber should have been removed.
        assert_eq!(bp.subscriber_count(), 0);
    }

    #[tokio::test]
    async fn broadcast_endpoint() {
        let bp = BroadcastPort::new("my-bus");
        assert_eq!(bp.endpoint(), "my-bus");
    }

    // ---- MultiplexPort ----

    #[tokio::test]
    async fn multiplex_receive_from_first() {
        let (ma, mut mb) = ChannelPort::pair(8);
        let (mut _ca, cb) = ChannelPort::pair(8);
        let mut mx = MultiplexPort::new("mx");
        mx.add_port(Box::new(ma));
        mx.add_port(Box::new(cb));
        mb.send(PortMessage::new("b", "from-b")).await.unwrap();
        let msg = mx.receive().await.unwrap().unwrap();
        assert_eq!(msg.content, "from-b");
    }

    #[tokio::test]
    async fn multiplex_receive_any() {
        let (a1, _b1) = ChannelPort::pair(8);
        let (a2, mut b2) = ChannelPort::pair(8);
        let mut mx = MultiplexPort::new("mx");
        mx.add_port(Box::new(a1));
        mx.add_port(Box::new(a2));
        b2.send(PortMessage::new("b2", "second")).await.unwrap();
        let msg = mx.receive_any().await.unwrap().unwrap();
        assert_eq!(msg.content, "second");
    }

    #[tokio::test]
    async fn multiplex_poll() {
        let (a, mut b) = ChannelPort::pair(8);
        let mut mx = MultiplexPort::new("mx");
        mx.add_port(Box::new(a));
        b.send(PortMessage::new("b", "polled")).await.unwrap();
        let msg = mx.poll(Duration::from_secs(1)).await.unwrap().unwrap();
        assert_eq!(msg.content, "polled");
    }

    #[tokio::test]
    async fn multiplex_close_all() {
        let (a, _b) = ChannelPort::pair(4);
        let (c, _d) = ChannelPort::pair(4);
        let mut mx = MultiplexPort::new("mx");
        mx.add_port(Box::new(a));
        mx.add_port(Box::new(c));
        mx.close().await.unwrap();
        assert!(!mx.is_active());
    }

    #[tokio::test]
    async fn multiplex_empty_receive() {
        let mut mx = MultiplexPort::new("mx");
        let err = mx.receive().await.unwrap_err();
        assert_eq!(err, PortError::Closed);
    }

    #[tokio::test]
    async fn multiplex_endpoint() {
        let mx = MultiplexPort::new("test-mx");
        assert_eq!(mx.endpoint(), "test-mx");
    }

    #[tokio::test]
    async fn multiplex_port_count() {
        let (a, _b) = ChannelPort::pair(4);
        let mut mx = MultiplexPort::new("mx");
        assert_eq!(mx.port_count(), 0);
        mx.add_port(Box::new(a));
        assert_eq!(mx.port_count(), 1);
    }

    #[tokio::test]
    async fn multiplex_send_to_first_active() {
        let (a, mut b) = ChannelPort::pair(8);
        let (c, _d) = ChannelPort::pair(8);
        let mut mx = MultiplexPort::new("mx");
        mx.add_port(Box::new(a));
        mx.add_port(Box::new(c));
        mx.send(PortMessage::new("mx", "out")).await.unwrap();
        let msg = b.receive().await.unwrap().unwrap();
        assert_eq!(msg.content, "out");
    }

    #[tokio::test]
    async fn multiplex_poll_timeout_empty() {
        let (a, _b) = ChannelPort::pair(4);
        let mut mx = MultiplexPort::new("mx");
        mx.add_port(Box::new(a));
        let result = mx.poll(Duration::from_millis(30)).await.unwrap();
        assert!(result.is_none());
    }

    // ---- BufferedPort ----

    #[tokio::test]
    async fn buffered_send_and_receive() {
        let (ch, mut other) = ChannelPort::pair(8);
        let mut bp = BufferedPort::new(Box::new(ch), 16, OverflowStrategy::Refuse);
        bp.send(PortMessage::new("s", "buf-msg")).await.unwrap();
        assert_eq!(bp.buffered_count(), 0);
        let msg = other.receive().await.unwrap().unwrap();
        assert_eq!(msg.content, "buf-msg");
    }

    #[tokio::test]
    async fn buffered_multiple_messages() {
        let (ch, mut other) = ChannelPort::pair(2);
        let mut bp = BufferedPort::new(Box::new(ch), 32, OverflowStrategy::Refuse);
        for i in 0..5 {
            bp.send(PortMessage::new("s", format!("m{i}")))
                .await
                .unwrap();
        }
        assert_eq!(bp.buffered_count(), 3);
        for i in 0..5 {
            let msg = tokio::join!(
                other.receive(),
                tokio::time::timeout(Duration::from_millis(5), bp.flush())
            )
            .0;
            assert_eq!(msg.unwrap().unwrap().content, format!("m{i}"));
        }
    }

    #[tokio::test]
    async fn buffered_overflow_drop_oldest() {
        let (ch, mut other) = ChannelPort::pair(1);
        let mut bp = BufferedPort::new(Box::new(ch), 2, OverflowStrategy::DropOldest);
        bp.send(PortMessage::new("s", "in-flight")).await.unwrap();
        bp.send(PortMessage::new("s", "first")).await.unwrap();
        bp.send(PortMessage::new("s", "second")).await.unwrap();
        bp.send(PortMessage::new("s", "third")).await.unwrap();
        assert_eq!(bp.buffered_count(), 2);
        assert_eq!(bp.dropped(), 1);
        let mut seen = Vec::new();
        for _ in 0..3 {
            let msg = tokio::join!(
                other.receive(),
                tokio::time::timeout(Duration::from_millis(5), bp.flush())
            )
            .0;
            seen.push(msg.unwrap().unwrap().content);
        }
        assert_eq!(seen, ["in-flight", "second", "third"]);
    }

    #[tokio::test]
    async fn buffered_overflow_drop_newest() {
        let (ch, mut other) = ChannelPort::pair(1);
        let mut bp = BufferedPort::new(Box::new(ch), 2, OverflowStrategy::DropNewest);
        bp.send(PortMessage::new("s", "in-flight")).await.unwrap();
        bp.send(PortMessage::new("s", "first")).await.unwrap();
        bp.send(PortMessage::new("s", "second")).await.unwrap();
        bp.send(PortMessage::new("s", "third")).await.unwrap();
        assert_eq!(bp.buffered_count(), 2);
        assert_eq!(bp.dropped(), 1);
        let mut seen = Vec::new();
        for _ in 0..3 {
            let msg = tokio::join!(
                other.receive(),
                tokio::time::timeout(Duration::from_millis(5), bp.flush())
            )
            .0;
            seen.push(msg.unwrap().unwrap().content);
        }
        assert_eq!(seen, ["in-flight", "first", "second"]);
    }

    #[tokio::test]
    async fn buffered_overflow_refuse() {
        let (ch, _other) = ChannelPort::pair(1);
        let mut bp = BufferedPort::new(Box::new(ch), 2, OverflowStrategy::Refuse);
        bp.send(PortMessage::new("s", "in-flight")).await.unwrap();
        bp.send(PortMessage::new("s", "a")).await.unwrap();
        bp.send(PortMessage::new("s", "b")).await.unwrap();
        let err = bp.send(PortMessage::new("s", "c")).await.unwrap_err();
        assert_eq!(err, PortError::Full);
        assert_eq!(bp.buffered_count(), 2);
        assert_eq!(bp.stats().errors, 1);
    }

    #[tokio::test]
    async fn buffered_poll_from_inner() {
        let (ch, mut other) = ChannelPort::pair(8);
        let mut bp = BufferedPort::new(Box::new(ch), 16, OverflowStrategy::Refuse);
        other.send(PortMessage::new("s", "polled")).await.unwrap();
        let msg = bp.poll(Duration::from_millis(10)).await.unwrap().unwrap();
        assert_eq!(msg.content, "polled");
    }

    #[tokio::test]
    async fn buffered_close_clears_buffer() {
        let (ch, _other) = ChannelPort::pair(1);
        let mut bp = BufferedPort::new(Box::new(ch), 16, OverflowStrategy::Refuse);
        bp.send(PortMessage::new("s", "in-flight")).await.unwrap();
        bp.send(PortMessage::new("s", "x")).await.unwrap();
        assert_eq!(bp.buffered_count(), 1);
        bp.close().await.unwrap();
        assert_eq!(bp.buffered_count(), 0);
        assert_eq!(bp.dropped(), 1);
    }

    #[tokio::test]
    async fn buffered_endpoint_delegates() {
        let (ch, _other) = ChannelPort::pair_named(8, "inner", "remote");
        let bp = BufferedPort::new(Box::new(ch), 16, OverflowStrategy::Refuse);
        assert_eq!(bp.endpoint(), "inner");
    }

    #[tokio::test]
    async fn buffered_is_active_with_buffered() {
        let (ch, _other) = ChannelPort::pair(8);
        let mut bp = BufferedPort::new(Box::new(ch), 16, OverflowStrategy::Refuse);
        bp.send(PortMessage::new("s", "x")).await.unwrap();
        assert!(bp.is_active());
    }

    #[tokio::test]
    async fn buffered_stats() {
        let (ch, mut other) = ChannelPort::pair(8);
        let mut bp = BufferedPort::new(Box::new(ch), 16, OverflowStrategy::Refuse);
        bp.send(PortMessage::new("s", "a")).await.unwrap();
        bp.send(PortMessage::new("s", "b")).await.unwrap();
        assert_eq!(bp.stats().sent, 2);
        other.send(PortMessage::new("o", "c")).await.unwrap();
        bp.receive().await.unwrap();
        assert_eq!(bp.stats().received, 1);
    }

    #[tokio::test]
    async fn buffered_poll_timeout_empty() {
        let (ch, _other) = ChannelPort::pair(8);
        let mut bp = BufferedPort::new(Box::new(ch), 16, OverflowStrategy::Refuse);
        let result = bp.poll(Duration::from_millis(20)).await.unwrap();
        assert!(result.is_none());
    }

    // ---- Integration-style tests ----

    #[tokio::test]
    async fn full_pipeline_channel_broadcast() {
        let (mut sender, mut receiver) = ChannelPort::pair(32);
        let mut broadcaster = BroadcastPort::new("hub");
        let mut sub_rx = broadcaster.subscribe();

        sender
            .send(PortMessage::new("client", "hello"))
            .await
            .unwrap();
        let msg = receiver.receive().await.unwrap().unwrap();
        broadcaster.send(msg).await.unwrap();
        let broadcast_msg = sub_rx.recv().await.unwrap();
        assert_eq!(broadcast_msg.content, "hello");
    }

    #[tokio::test]
    async fn multiplex_with_buffered_ports() {
        let (a1, mut b1) = ChannelPort::pair(8);
        let (a2, mut b2) = ChannelPort::pair(8);
        let mut mx = MultiplexPort::new("mx");
        mx.add_port(Box::new(BufferedPort::new(
            Box::new(a1),
            16,
            OverflowStrategy::DropOldest,
        )));
        mx.add_port(Box::new(BufferedPort::new(
            Box::new(a2),
            16,
            OverflowStrategy::DropOldest,
        )));
        b1.send(PortMessage::new("b1", "from-1")).await.unwrap();
        b2.send(PortMessage::new("b2", "from-2")).await.unwrap();
        let msg = mx.receive().await.unwrap().unwrap();
        assert!((msg.content == "from-1") || (msg.content == "from-2"));
    }

    #[tokio::test]
    async fn stress_channel_port() {
        let (mut a, mut b) = ChannelPort::pair(256);
        let count = 100u64;
        for i in 0..count {
            a.send(PortMessage::new("a", format!("stress-{i}")))
                .await
                .unwrap();
        }
        for i in 0..count {
            let msg = b.receive().await.unwrap().unwrap();
            assert_eq!(msg.content, format!("stress-{i}"));
        }
        assert_eq!(a.stats().sent, count);
        assert_eq!(b.stats().received, count);
    }

    #[tokio::test]
    async fn broadcast_many_messages() {
        let mut bp = BroadcastPort::new("stress");
        let mut subs: Vec<mpsc::Receiver<PortMessage>> = (0..5).map(|_| bp.subscribe()).collect();
        for i in 0..20 {
            bp.send(PortMessage::new("src", format!("msg-{i}")))
                .await
                .unwrap();
        }
        for sub in &mut subs {
            for i in 0..20 {
                let msg = sub.recv().await.unwrap();
                assert_eq!(msg.content, format!("msg-{i}"));
            }
        }
    }

    #[tokio::test]
    async fn channel_port_disconnected_on_drop() {
        let (mut a, b) = ChannelPort::pair(4);
        drop(b);
        let mut got_error = false;
        for _ in 0..100 {
            if a.send(PortMessage::new("a", "x")).await.is_err() {
                got_error = true;
                break;
            }
        }
        assert!(got_error || !a.is_active());
    }

    // ---- Additional tests for 60+ ----

    #[test]
    fn port_error_is_std_error() {
        let err: Box<dyn std::error::Error> = Box::new(PortError::Closed);
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn priority_copy_clone() {
        let p = MessagePriority::High;
        let q = p;
        assert_eq!(p, q);
    }

    #[test]
    fn port_message_equality() {
        let mut a = PortMessage::new("s", "c");
        let mut b = a.clone();
        a.metadata.insert("k".into(), "v".into());
        assert_ne!(a, b);
        b.metadata.insert("k".into(), "v".into());
        assert_eq!(a, b);
    }

    #[test]
    fn port_stats_new() {
        let s = PortStats::new();
        assert_eq!(s.sent, 0);
    }

    #[test]
    fn overflow_strategy_copy() {
        let s = OverflowStrategy::DropOldest;
        let _t = s; // Copy
        assert_eq!(s, OverflowStrategy::DropOldest);
    }

    #[tokio::test]
    async fn channel_port_capacity_one() {
        let (mut a, mut b) = ChannelPort::pair(1);
        a.send(PortMessage::new("a", "only")).await.unwrap();
        let msg = b.receive().await.unwrap().unwrap();
        assert_eq!(msg.content, "only");
    }

    #[tokio::test]
    async fn buffered_fallthrough_to_inner() {
        let (inner_a, mut inner_b) = ChannelPort::pair(8);
        let mut bp = BufferedPort::new(Box::new(inner_a), 4, OverflowStrategy::Refuse);
        // Buffer is empty, so receive should delegate to inner port.
        inner_b
            .send(PortMessage::new("ib", "inner-msg"))
            .await
            .unwrap();
        let msg = bp.receive().await.unwrap().unwrap();
        assert_eq!(msg.content, "inner-msg");
    }

    #[tokio::test]
    async fn broadcast_zero_subscribers() {
        let mut bp = BroadcastPort::new("empty");
        // Should succeed even with no subscribers.
        bp.send(PortMessage::new("s", "void")).await.unwrap();
    }

    #[tokio::test]
    async fn multiplex_is_active_with_one_active() {
        let (a, _b) = ChannelPort::pair(4);
        let (mut c, _d) = ChannelPort::pair(4);
        let mut mx = MultiplexPort::new("mx");
        mx.add_port(Box::new(a));
        c.close().await.unwrap();
        mx.add_port(Box::new(c));
        assert!(mx.is_active());
    }
}
