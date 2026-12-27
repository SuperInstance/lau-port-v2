//! Regression tests for faults in 0.1.0.
use lau_port_v2::*;
use std::time::Duration;

const T: Duration = Duration::from_millis(500);

fn msg(s: &str) -> PortMessage {
    PortMessage::new("t", s)
}

async fn got(p: &mut dyn AsyncPort) -> Option<String> {
    p.poll(T).await.unwrap().map(|m| m.content)
}

#[tokio::test]
async fn buffered_send_reaches_the_peer() {
    let (a, mut b) = ChannelPort::pair(1);
    let mut p = BufferedPort::new(Box::new(a), 8, OverflowStrategy::Refuse);
    p.send(msg("one")).await.unwrap();
    p.send(msg("two")).await.unwrap(); // peer is full, so this one waits
    assert_eq!(got(&mut b).await.as_deref(), Some("one"));
    p.poll(Duration::from_millis(5)).await.unwrap(); // any call moves it on
    assert_eq!(got(&mut b).await.as_deref(), Some("two"));
}

#[tokio::test]
async fn multiplex_hears_the_second_port_late() {
    let (a, _a2) = ChannelPort::pair(4);
    let (b, mut b2) = ChannelPort::pair(4);
    let mut m = MultiplexPort::new("m");
    m.add_port(Box::new(a));
    m.add_port(Box::new(b));
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        b2.send(msg("late")).await.unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
    });
    let r = tokio::time::timeout(Duration::from_secs(2), m.receive_any()).await;
    assert_eq!(r.expect("hung").unwrap().unwrap().content, "late");
}

#[tokio::test]
async fn close_is_seen_by_the_peer() {
    let (mut a, mut b) = ChannelPort::pair(4);
    a.close().await.unwrap();
    let r = tokio::time::timeout(T, b.receive()).await;
    assert_eq!(r.expect("hung").unwrap(), None);
}

#[tokio::test]
async fn failed_send_does_not_lose_queued_messages() {
    let (mut a, mut b) = ChannelPort::pair(4);
    b.send(msg("waiting")).await.unwrap();
    drop(b);
    assert!(a.send(msg("x")).await.is_err());
    assert_eq!(a.receive().await.unwrap().unwrap().content, "waiting");
}

#[tokio::test]
async fn full_broadcast_subscriber_is_counted() {
    let mut p = BroadcastPort::new("b");
    let _rx = p.subscribe();
    for _ in 0..257 {
        p.send(msg("x")).await.unwrap();
    }
    assert_eq!(p.stats().dropped, 1);
}

#[tokio::test]
async fn zero_capacity_does_not_panic() {
    let _ = ChannelPort::pair(0);
    let (a, _b) = ChannelPort::pair(usize::MAX);
    let _ = BufferedPort::new(Box::new(a), usize::MAX, OverflowStrategy::Refuse);
}

/// Random sends and reads against a plain model of "peer channel + queue".
#[tokio::test]
async fn buffered_matches_a_plain_model() {
    use OverflowStrategy::*;
    let mut seed = 7u64;
    let mut rand = move |n: u64| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 33) % n
    };
    for _ in 0..300 {
        let (room, cap) = (1 + rand(3) as usize, rand(4) as usize);
        let strategy = [DropOldest, DropNewest, Refuse][rand(3) as usize];
        let (a, mut b) = ChannelPort::pair(room);
        let mut p = BufferedPort::new(Box::new(a), cap, strategy);
        let (mut peer, mut queue) = (Vec::<String>::new(), Vec::<String>::new());
        for step in 0..30 {
            // The queue moves on at the start of every call.
            while peer.len() < room && !queue.is_empty() {
                peer.push(queue.remove(0));
            }
            if rand(2) == 0 {
                let m = step.to_string();
                let r = p.send(msg(&m)).await;
                let mut refused = false;
                if queue.is_empty() && peer.len() < room {
                    peer.push(m);
                } else if queue.len() < cap {
                    queue.push(m);
                } else if strategy == Refuse {
                    refused = true;
                } else if strategy == DropOldest && cap > 0 {
                    queue.remove(0);
                    queue.push(m);
                }
                assert_eq!(r.is_err(), refused);
            } else if !peer.is_empty() {
                p.poll(Duration::ZERO).await.unwrap();
                assert_eq!(got(&mut b).await, Some(peer.remove(0)));
                // The poll above ran before the read, so nothing moved yet.
            }
            assert_eq!(p.buffered_count(), queue.len());
        }
    }
}
