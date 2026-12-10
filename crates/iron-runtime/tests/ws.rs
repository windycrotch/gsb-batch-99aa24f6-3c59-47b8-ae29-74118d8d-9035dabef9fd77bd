mod common;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{eventually, fixture, get, known, plant, post, start};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpSocket, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

type Socket = WebSocketStream<TcpStream>;

async fn connect(address: SocketAddr, receive_buffer: Option<u32>) -> Socket {
    let socket = TcpSocket::new_v4().unwrap();
    if let Some(size) = receive_buffer {
        socket.set_recv_buffer_size(size).unwrap();
    }
    let stream = socket.connect(address).await.unwrap();
    let (ws, _) = tokio_tungstenite::client_async(format!("ws://{address}/api/v1/ws"), stream).await.unwrap();
    ws
}

async fn receive(ws: &mut Socket) -> Message {
    tokio::time::timeout(Duration::from_secs(10), ws.next()).await.expect("a message within 10 s").expect("the socket is open").unwrap()
}

async fn json_message(ws: &mut Socket) -> Value {
    loop {
        match receive(ws).await {
            Message::Text(text) => return serde_json::from_str(text.as_str()).unwrap(),
            Message::Ping(_) | Message::Pong(_) => {}
            other => panic!("expected a JSON message, got {other:?}"),
        }
    }
}

async fn closed_with(ws: &mut Socket) -> u16 {
    loop {
        match tokio::time::timeout(Duration::from_secs(10), ws.next()).await.expect("closed within 10 s") {
            Some(Ok(Message::Close(Some(frame)))) => return u16::from(frame.code),
            Some(Ok(Message::Close(None))) | None | Some(Err(_)) => return 0,
            Some(Ok(_)) => {}
        }
    }
}

async fn subscribe(ws: &mut Socket, tags: &[&str], alarms: bool) {
    let message = json!({ "type": "subscribe", "tags": tags, "alarms": alarms }).to_string();
    ws.send(Message::text(message)).await.unwrap();
}

async fn unacknowledged(address: SocketAddr) {
    eventually("the level alarm", || async {
        let listed = get(address, "/api/v1/alarms").await.json();
        (listed["alarms"][0]["state"] == "UNACK_ACTIVE").then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn req_api_010_req_rws_007_the_websocket_accepts_nothing_but_subscribe() {
    let f = plant("ws-readonly");
    let site = start(&f).await;
    let a = site.address;
    unacknowledged(a).await;
    let attempts = [
        Message::text(json!({ "type": "acknowledge", "tag": "plant.level", "alarm": "high" }).to_string()),
        Message::text(json!({ "type": "command", "command": "plant.pump_start" }).to_string()),
        Message::text(json!({ "type": "subscribe", "tags": "plant.level" }).to_string()),
        Message::text("not json"),
        Message::binary(vec![1, 2, 3]),
    ];
    for attempt in attempts {
        let mut ws = connect(a, None).await;
        assert_eq!(json_message(&mut ws).await["type"], "hello");
        ws.send(attempt.clone()).await.unwrap();
        assert_eq!(closed_with(&mut ws).await, 1008, "{attempt:?}");
    }
    let listed = get(a, "/api/v1/alarms").await.json();
    assert_eq!(listed["alarms"][0]["state"], "UNACK_ACTIVE", "nothing sent on the socket changed alarm state");
    site.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn req_api_011_a_subscription_gets_a_snapshot_then_every_change() {
    let f = plant("ws-snapshot");
    let site = start(&f).await;
    let a = site.address;
    known(a, "plant.temperature").await;
    unacknowledged(a).await;
    let mut ws = connect(a, None).await;
    let hello = json_message(&mut ws).await;
    assert_eq!((hello["type"].clone(), hello["protocol"].clone()), (json!("hello"), json!(1)));
    subscribe(&mut ws, &["plant.temperature", "plant.pump"], true).await;
    let snapshot = json_message(&mut ws).await;
    assert_eq!(snapshot["type"], "snapshot");
    assert!(snapshot["tags"].as_object().unwrap().contains_key("plant.pump"));
    assert_eq!(snapshot["tags"]["plant.pump"], Value::Null, "an unknown tag is null in the snapshot");
    let first = snapshot["tags"]["plant.temperature"]["ts"].as_i64().expect("the temperature has a state");
    assert_eq!(snapshot["alarms"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["alarms"][0]["state"], "UNACK_ACTIVE");
    assert_eq!(snapshot["flood"], json!([]));
    let mut seen = vec![first];
    for _ in 0..10 {
        let update = json_message(&mut ws).await;
        assert_eq!(update["type"], "tag", "{update}");
        assert_eq!(update["tag"], "plant.temperature");
        assert_eq!(update["coalesced"], 0);
        seen.push(update["state"]["ts"].as_i64().unwrap());
    }
    let last = *seen.last().unwrap();
    let history = get(a, &format!("/api/v1/history?tag=plant.temperature&from={first}&to={}", last + 1)).await.json();
    let stored: Vec<i64> = history["items"].as_array().unwrap().iter().map(|i| i["ts"].as_i64().unwrap()).collect();
    assert!(seen.windows(2).all(|w| w[0] < w[1]), "each change is newer than the one before: {seen:?}");
    assert!(seen.iter().all(|ts| stored.contains(ts)), "every change is a committed sample: {seen:?} vs {stored:?}");
    assert_eq!(stored.last(), seen.last(), "the latest committed state was delivered");
    subscribe(&mut ws, &["plant.temperature", "plant.nothing"], false).await;
    let mut refused = None;
    for _ in 0..20 {
        let message = json_message(&mut ws).await;
        if message["type"] == "error" {
            refused = Some(message);
            break;
        }
        assert_eq!(message["type"], "tag", "the old subscription keeps flowing: {message}");
    }
    let refused = refused.expect("an error for the unknown tag");
    assert_eq!((refused["code"].clone(), refused["tags"].clone()), (json!("unknown_tag"), json!(["plant.nothing"])));
    assert_eq!(json_message(&mut ws).await["tag"], "plant.temperature", "the current subscription stays as it was");
    subscribe(&mut ws, &["plant.doubled"], false).await;
    let replaced = loop {
        let message = json_message(&mut ws).await;
        if message["type"] == "snapshot" {
            break message;
        }
    };
    assert_eq!(replaced["tags"].as_object().unwrap().keys().collect::<Vec<_>>(), ["plant.doubled"]);
    assert!(replaced.get("alarms").is_none());
    for _ in 0..5 {
        let message = json_message(&mut ws).await;
        assert_eq!(message["tag"], "plant.doubled", "a later subscribe replaces the earlier one: {message}");
    }
    site.shutdown().await.unwrap();
}

const FAST: &str = r#"
fast:
  a:
    source: sim://sine:0:100:1s
    type: float64
    unit: "1"
    scan_rate: 2ms
    range: [0, 100]
  b:
    source: sim://sine:0:100:2s
    type: float64
    unit: "1"
    scan_rate: 2ms
    range: [0, 100]
  c:
    source: sim://sine:0:100:3s
    type: float64
    unit: "1"
    scan_rate: 2ms
    range: [0, 100]
  d:
    source: sim://sine:0:100:5s
    type: float64
    unit: "1"
    scan_rate: 2ms
    range: [0, 100]
"#;

#[tokio::test(flavor = "multi_thread")]
async fn req_api_012_a_slow_client_gets_the_latest_state_coalesced() {
    let f = fixture("ws-slow", &[("config/tags/fast.yaml", FAST)]);
    let site = start(&f).await;
    let a = site.address;
    let tags = ["fast.a", "fast.b", "fast.c", "fast.d"];
    for tag in tags {
        known(a, tag).await;
    }
    let mut ws = connect(a, Some(1024)).await;
    json_message(&mut ws).await;
    subscribe(&mut ws, &tags, false).await;
    json_message(&mut ws).await;
    let paused = common::now_ms();
    eventually("enough updates to overflow every buffer between server and client", || async {
        let mut produced = 0;
        for tag in tags {
            let history = get(a, &format!("/api/v1/history?tag={tag}&from={paused}&to={}", common::now_ms())).await.json();
            produced += history["items"].as_array().map_or(0, Vec::len);
        }
        (produced >= 6000).then_some(())
    })
    .await;
    let mut coalesced = 0;
    let mut last = std::collections::HashMap::new();
    for _ in 0..4000 {
        let update = json_message(&mut ws).await;
        let tag = update["tag"].as_str().unwrap().to_string();
        let ts = update["state"]["ts"].as_i64().unwrap();
        if let Some(previous) = last.insert(tag.clone(), ts) {
            assert!(ts > previous, "{tag}: an update is never older than the one before it");
        }
        coalesced += update["coalesced"].as_u64().unwrap();
    }
    assert!(coalesced > 0, "a client that did not read while 6000 updates were produced missed updates, counted in coalesced");
    site.shutdown().await.unwrap();
}

const CHAOS: &str = r#"
bench:
  flow:
    source: sim://sine:0:100:2s
    type: float64
    unit: "%"
    scan_rate: 20ms
    range: [0, 100]
  temp:
    source: sim://cycle:500ms:95:20
    type: float64
    unit: "%"
    scan_rate: 50ms
    range: [0, 100]
    alarms:
      high: { limit: 80, priority: 2, message: "Bench temp high" }
  shelf:
    source: sim://cycle:60s:95:95
    type: float64
    unit: "%"
    scan_rate: 100ms
    range: [0, 100]
    alarms:
      high: { limit: 80, priority: 2, message: "Bench shelf high" }
  crit:
    source: sim://cycle:60s:95:95
    type: float64
    unit: "%"
    scan_rate: 100ms
    range: [0, 100]
    alarms:
      high_high: { limit: 80, priority: 1, message: "Bench critical" }
"#;

struct Recorded {
    log: Arc<Mutex<Vec<(Instant, Value)>>>,
    close: Arc<Mutex<Option<u16>>>,
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Recorded {
    async fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = tokio::time::timeout(Duration::from_secs(2), self.task).await;
    }

    fn shelf_events_since(&self, t0: Instant, shelved: bool) -> Vec<Instant> {
        let log = self.log.lock().unwrap();
        log.iter()
            .filter(|(t, msg)| {
                *t >= t0
                    && msg.get("type").and_then(Value::as_str) == Some("alarm")
                    && msg["alarm"]["tag"].as_str() == Some("bench.shelf")
                    && msg["alarm"]["alarm"].as_str() == Some("high")
                    && (!msg["alarm"]["shelved_until"].is_null()) == shelved
            })
            .map(|(t, _)| *t)
            .collect()
    }
}

async fn record(a: SocketAddr, tags: &[&str], alarms: bool) -> Recorded {
    let mut ws = connect(a, None).await;
    json_message(&mut ws).await;
    subscribe(&mut ws, tags, alarms).await;
    let snapshot = json_message(&mut ws).await;
    assert_eq!(snapshot["type"], "snapshot");
    let log = Arc::new(Mutex::new(Vec::new()));
    let close = Arc::new(Mutex::new(None));
    let stop = Arc::new(AtomicBool::new(false));
    let log_task = log.clone();
    let close_task = close.clone();
    let stop_task = stop.clone();
    let task = tokio::spawn(async move {
        while !stop_task.load(Ordering::Relaxed) {
            let next = tokio::time::timeout(Duration::from_millis(100), ws.next()).await;
            match next {
                Ok(Some(Ok(Message::Text(text)))) => {
                    if let Ok(value) = serde_json::from_str::<Value>(&text) {
                        log_task.lock().unwrap().push((Instant::now(), value));
                    }
                }
                Ok(Some(Ok(Message::Close(frame)))) => {
                    *close_task.lock().unwrap() = frame.map(|f| u16::from(f.code));
                    break;
                }
                Ok(Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Binary(_) | Message::Frame(_)))) => {}
                Ok(Some(Err(_))) | Ok(None) => break,
                Err(_) => {}
            }
        }
    });
    Recorded { log, close, stop, task }
}

async fn shelf_active(a: SocketAddr) {
    eventually("the bench.shelf alarm is active", || async {
        let listed = get(a, "/api/v1/alarms").await.json();
        listed["alarms"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["tag"] == "bench.shelf" && x["alarm"] == "high" && x["active"] == true)
            .map(|_| ())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn req_api_011_req_eng_009_repeated_reconnects_never_apply_an_older_state() {
    let f = fixture("ws-reconnect-converge", &[("config/tags/bench.yaml", CHAOS)]);
    let site = start(&f).await;
    let a = site.address;
    known(a, "bench.flow").await;
    known(a, "bench.temp").await;
    shelf_active(a).await;
    for round in 0..24 {
        let mut ws = connect(a, None).await;
        json_message(&mut ws).await;
        subscribe(&mut ws, &["bench.flow", "bench.temp"], true).await;
        let snapshot = json_message(&mut ws).await;
        assert_eq!(snapshot["type"], "snapshot", "round {round}");
        let mut last: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
        for (tag, state) in snapshot["tags"].as_object().unwrap() {
            if let Some(ts) = state.get("ts").and_then(Value::as_i64) {
                last.insert(tag.clone(), ts);
            }
        }
        let drain_deadline = Instant::now() + Duration::from_millis(250);
        while Instant::now() < drain_deadline {
            let msg = match tokio::time::timeout(Duration::from_millis(50), ws.next()).await {
                Ok(Some(Ok(Message::Text(text)))) => serde_json::from_str::<Value>(&text).ok(),
                _ => None,
            };
            if let Some(msg) = msg {
                if msg.get("type").and_then(Value::as_str) == Some("tag") {
                    let tag = msg["tag"].as_str().unwrap().to_string();
                    let ts = msg["state"]["ts"].as_i64().unwrap();
                    if let Some(previous) = last.get(&tag) {
                        assert!(ts >= *previous, "round {round} {tag}: older ts {ts} after {previous}");
                    }
                    last.insert(tag, ts);
                }
            }
        }
        drop(ws);
    }
    site.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn req_api_012_action_fanout_p95_is_within_200ms_for_every_subscriber() {
    let f = fixture("ws-action-p95", &[("config/tags/bench.yaml", CHAOS)]);
    let site = start(&f).await;
    let a = site.address;
    shelf_active(a).await;
    let clients = 12;
    let mut recorded = Vec::new();
    for _ in 0..clients {
        recorded.push(record(a, &["bench.shelf"], true).await);
    }
    tokio::time::sleep(Duration::from_millis(1200)).await;

    async fn run_round(a: SocketAddr, round: usize, t0: Instant, clients: &[Recorded]) -> Vec<u64> {
        let shelve = round % 2 == 0;
        let (action, body) = if shelve { ("shelve", r#"{"duration_ms":30000,"reason":"p95"}"#) } else { ("unshelve", "{}") };
        let url = format!("/api/v1/alarms/bench.shelf/high/{action}");
        let answer = post(a, &url, body).await;
        assert_eq!(answer.status, 200, "round {round}: {}", answer.body);
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut samples = Vec::new();
        for client in clients {
            let arrived = loop {
                if let Some(t) = client.shelf_events_since(t0, shelve).into_iter().next() {
                    break t;
                }
                assert!(Instant::now() < deadline, "round {round}: a subscriber missed the {action} state");
                tokio::time::sleep(Duration::from_millis(2)).await;
            };
            samples.push(arrived.duration_since(t0).as_millis() as u64);
        }
        samples
    }

    let warm_t0 = Instant::now();
    run_round(a, 0, warm_t0, &recorded).await;
    let warm_t0 = Instant::now();
    run_round(a, 1, warm_t0, &recorded).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut samples = Vec::new();
    let rounds = 24;
    for round in 0..rounds {
        let t0 = Instant::now();
        samples.extend(run_round(a, round, t0, &recorded).await);
    }
    samples.sort_unstable();
    let p95_index = (samples.len() as f64 * 0.95).ceil() as usize - 1;
    let p95 = samples[p95_index.min(samples.len() - 1)];
    assert!(p95 <= 200, "action fan-out P95 {p95}ms over 200ms across {} samples", samples.len());
    for client in recorded {
        client.stop().await;
    }
    site.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn req_api_013_shutdown_sends_1001_to_every_subscriber_and_drains_within_2s() {
    let f = fixture("ws-shutdown-drain", &[("config/tags/bench.yaml", CHAOS)]);
    let site = start(&f).await;
    let a = site.address;
    known(a, "bench.flow").await;
    shelf_active(a).await;
    let mut clients = Vec::new();
    for _ in 0..16 {
        clients.push(record(a, &["bench.flow", "bench.shelf"], true).await);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let began = Instant::now();
    site.shutdown().await.unwrap();
    let drain = began.elapsed();
    assert!(drain < Duration::from_secs(2), "graceful drain took {drain:?}");
    for client in clients {
        let code = *client.close.lock().unwrap();
        assert_eq!(code, Some(1001), "a subscriber closed with {code:?} instead of 1001");
        client.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn req_api_011_a_refused_action_pushes_no_alarm_update() {
    let f = fixture("ws-refused-action", &[("config/tags/bench.yaml", CHAOS)]);
    let site = start(&f).await;
    let a = site.address;
    eventually("the priority-one alarm is active", || async {
        let listed = get(a, "/api/v1/alarms").await.json();
        listed["alarms"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["tag"] == "bench.crit" && x["alarm"] == "high_high" && x["active"] == true)
            .map(|_| ())
    })
    .await;
    let client = record(a, &["bench.crit"], true).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let t0 = Instant::now();
    let answer = post(a, "/api/v1/alarms/bench.crit/high_high/shelve", r#"{"duration_ms":30000,"reason":"refused"}"#).await;
    assert_eq!(answer.status, 409, "{}", answer.body);
    assert_eq!(answer.json()["error"]["code"], json!("priority_one"));
    tokio::time::sleep(Duration::from_millis(700)).await;
    {
        let log = client.log.lock().unwrap();
        let leaked: Vec<_> = log
            .iter()
            .filter(|(t, msg)| {
                *t >= t0 && msg.get("type").and_then(Value::as_str) == Some("alarm") && msg["alarm"]["tag"].as_str() == Some("bench.crit")
            })
            .collect();
        assert!(leaked.is_empty(), "a refused action pushed alarm frames: {leaked:?}");
    }
    client.stop().await;
    site.shutdown().await.unwrap();
}
