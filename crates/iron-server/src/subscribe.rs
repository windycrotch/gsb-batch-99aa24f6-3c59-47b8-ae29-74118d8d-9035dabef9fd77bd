use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use iron_domain::alarm::AlarmKey;
use iron_domain::path::{AreaName, TagPath};
use tokio::sync::Notify;

use crate::engine::TagState;
use crate::journal::AlarmView;

#[derive(Debug, Clone, PartialEq)]
pub enum Update {
    Tag { tag: TagPath, state: TagState },
    Unknown { tag: TagPath },
    Alarm(AlarmView),
    Flood { area: AreaName, in_flood: bool },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Key {
    Tag(TagPath),
    Alarm(AlarmKey),
    Flood(AreaName),
}

impl Update {
    fn key(&self) -> Key {
        match self {
            Update::Tag { tag, .. } | Update::Unknown { tag } => Key::Tag(tag.clone()),
            Update::Alarm(view) => Key::Alarm(AlarmKey { tag: view.tag.clone(), alarm: view.alarm.clone() }),
            Update::Flood { area, .. } => Key::Flood(area.clone()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Delivered {
    pub update: Update,
    pub coalesced: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Interest {
    pub tags: BTreeSet<TagPath>,
    pub alarms: bool,
}

impl Interest {
    fn wants(&self, update: &Update) -> bool {
        match update {
            Update::Tag { tag, .. } | Update::Unknown { tag } => self.tags.contains(tag),
            Update::Alarm(_) | Update::Flood { .. } => self.alarms,
        }
    }
}

#[derive(Default)]
struct Queue {
    order: VecDeque<Key>,
    pending: HashMap<Key, Delivered>,
}

#[derive(Default)]
struct Shared {
    queue: Mutex<Queue>,
    ready: Notify,
}

impl Shared {
    fn offer(&self, update: Update) {
        let key = update.key();
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        match queue.pending.get_mut(&key) {
            Some(waiting) => {
                waiting.update = update;
                waiting.coalesced += 1;
            }
            None => {
                queue.pending.insert(key.clone(), Delivered { update, coalesced: 0 });
                queue.order.push_back(key);
            }
        }
        drop(queue);
        self.ready.notify_one();
    }
}

pub struct Subscription {
    shared: Arc<Shared>,
}

impl Subscription {
    #[must_use]
    pub fn try_next(&self) -> Option<Delivered> {
        let mut queue = self.shared.queue.lock().unwrap_or_else(PoisonError::into_inner);
        let key = queue.order.pop_front()?;
        queue.pending.remove(&key)
    }

    pub async fn next(&self) -> Delivered {
        loop {
            if let Some(d) = self.try_next() {
                return d;
            }
            self.shared.ready.notified().await;
        }
    }

    #[must_use]
    pub fn pending(&self) -> usize {
        self.shared.queue.lock().unwrap_or_else(PoisonError::into_inner).order.len()
    }
}

#[derive(Default)]
pub struct Subscribers {
    subscribers: Vec<(Interest, Arc<Shared>)>,
}

impl Subscribers {
    pub fn subscribe(&mut self, interest: Interest, snapshot: Vec<Update>) -> Subscription {
        let shared = Arc::new(Shared::default());
        for update in snapshot.into_iter().filter(|u| interest.wants(u)) {
            shared.offer(update);
        }
        self.subscribers.push((interest, shared.clone()));
        Subscription { shared }
    }

    pub fn publish(&mut self, update: &Update) {
        self.subscribers.retain(|(_, shared)| Arc::strong_count(shared) > 1);
        for (interest, shared) in &self.subscribers {
            if interest.wants(update) {
                shared.offer(update.clone());
            }
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.subscribers.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use iron_domain::path::TagPath;
    use iron_domain::time::Timestamp;
    use iron_domain::{Quality, Value};

    use super::{Interest, Shared, Subscribers, Subscription, Update};
    use crate::engine::TagState;

    fn state(value: f64, ts: i64) -> TagState {
        TagState { value: Some(Value::Number(value)), quality: Quality::Good, ts: Timestamp::from_epoch_ms(ts), clock_suspect: false }
    }

    fn tag_update(name: &str, value: f64, ts: i64) -> Update {
        Update::Tag { tag: TagPath::parse(name).unwrap(), state: state(value, ts) }
    }

    fn subscription_of(shared: Arc<Shared>) -> Subscription {
        Subscription { shared }
    }

    #[test]
    fn req_eng_012_a_pending_key_is_replaced_in_place_and_counts_coalesced() {
        let shared = Arc::new(Shared::default());
        shared.offer(tag_update("zone_1.temp", 1.0, 1));
        shared.offer(tag_update("zone_1.temp", 2.0, 2));
        shared.offer(tag_update("zone_1.temp", 3.0, 3));
        let subscription = subscription_of(shared);
        let delivered = subscription.try_next().expect("one merged delivery");
        assert_eq!(delivered.coalesced, 2);
        match delivered.update {
            Update::Tag { state, .. } => assert_eq!(state.value, Some(Value::Number(3.0))),
            other => panic!("expected a tag update, got {other:?}"),
        }
        assert!(subscription.try_next().is_none());
    }

    #[test]
    fn req_eng_012_pending_keys_leave_in_first_pending_order_with_latest_state() {
        let shared = Arc::new(Shared::default());
        shared.offer(tag_update("zone_1.a", 1.0, 1));
        shared.offer(tag_update("zone_1.b", 2.0, 2));
        shared.offer(tag_update("zone_1.a", 10.0, 3));
        let subscription = subscription_of(shared);

        let first = subscription.try_next().expect("first key");
        match first.update {
            Update::Tag { tag, state } => {
                assert_eq!(tag.as_str(), "zone_1.a");
                assert_eq!(state.value, Some(Value::Number(10.0)));
                assert_eq!(first.coalesced, 1);
            }
            other => panic!("expected zone_1.a, got {other:?}"),
        }

        let second = subscription.try_next().expect("second key");
        match second.update {
            Update::Tag { tag, state } => {
                assert_eq!(tag.as_str(), "zone_1.b");
                assert_eq!(state.value, Some(Value::Number(2.0)));
            }
            other => panic!("expected zone_1.b, got {other:?}"),
        }
        assert!(subscription.try_next().is_none());
    }

    #[test]
    fn req_eng_011_subscribe_delivers_snapshot_then_fanout_and_reaps_gone_subscribers() {
        let mut subscribers = Subscribers::default();
        let interest = Interest { tags: BTreeSet::from([TagPath::parse("zone_1.a").unwrap()]), alarms: false };
        let subscription = subscribers.subscribe(interest, vec![tag_update("zone_1.a", 5.0, 5)]);

        let snapshot = subscription.try_next().expect("snapshot update");
        match snapshot.update {
            Update::Tag { state, .. } => assert_eq!(state.value, Some(Value::Number(5.0))),
            other => panic!("expected snapshot tag, got {other:?}"),
        }
        assert!(subscription.try_next().is_none());

        subscribers.publish(&tag_update("zone_1.a", 6.0, 6));
        let live = subscription.try_next().expect("fanout update");
        match live.update {
            Update::Tag { state, .. } => assert_eq!(state.value, Some(Value::Number(6.0))),
            other => panic!("expected fanout tag, got {other:?}"),
        }

        drop(subscription);
        subscribers.publish(&tag_update("zone_1.a", 7.0, 7));
        assert_eq!(subscribers.len(), 0, "a dropped subscription is reaped on the next publish");
    }
}
