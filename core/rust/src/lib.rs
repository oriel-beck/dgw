//! Async Rust protocol core for connecting to a `dgw` server (protocol v1).

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_lite::StreamExt;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicPublishOptions, BasicQosOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{BasicProperties, Connection, ConnectionProperties};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;
use tokio::sync::{oneshot, Mutex, RwLock};
use tokio::task::JoinHandle;
use url::Url;

pub const PROTOCOL_VERSION: u32 = 1;

#[derive(Debug, Clone)]
pub struct Options {
    pub amqp_url: String,
    pub namespace: String,
    pub service: String,
    pub instance_id: String,
    pub intents: Vec<String>,
    pub events: Vec<String>,
    pub partitions: u32,
    /// With join_key: register with the Discord token on every connect.
    pub token: String,
    pub join_key: String,
    /// Or register with the bot key, without the token.
    pub bot_key: String,
    pub connect_timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            amqp_url: String::new(),
            namespace: "dgw".to_string(),
            service: String::new(),
            instance_id: String::new(),
            intents: Vec::new(),
            events: Vec::new(),
            partitions: 1,
            token: String::new(),
            join_key: String::new(),
            bot_key: String::new(),
            connect_timeout: Duration::from_secs(20),
        }
    }
}

#[derive(Debug, Clone)]
pub struct EventMeta {
    pub name: String,
    pub message_id: String,
    pub routing_key: String,
    pub shard: String,
    pub position: String,
    pub received_ms: i64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ReadyLine {
    pub t: String,
    pub d: Value,
    #[serde(rename = "asOf", default)]
    pub as_of: String,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("dgw: {code}: {message}")]
    Rejected {
        code: String,
        message: String,
        retry_after_ms: u64,
        supported_versions: Vec<u32>,
    },
    #[error("amqp: {0}")]
    Amqp(#[from] lapin::Error),
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("url: {0}")]
    Url(#[from] url::ParseError),
    #[error("timeout waiting for control reply")]
    Timeout,
    #[error("{0}")]
    Other(String),
}

#[derive(Debug, Clone, Deserialize)]
struct BrokerReply {
    #[serde(default)]
    vhost: String,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
}

#[derive(Debug, Clone, Deserialize)]
struct ControlReply {
    #[serde(default)]
    status: String,
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    queues: Vec<String>,
    #[serde(rename = "interactionsQueue", default)]
    interactions_queue: String,
    #[serde(rename = "heartbeatSeconds", default)]
    heartbeat_seconds: u64,
    #[serde(rename = "restUrl", default)]
    rest_url: String,
    #[serde(rename = "restSecret", default)]
    rest_secret: String,
    #[serde(rename = "retryAfterMs", default)]
    retry_after_ms: u64,
    #[serde(rename = "supportedVersions", default)]
    supported_versions: Vec<u32>,
    #[serde(rename = "applicationId", default)]
    application_id: String,
    broker: Option<BrokerReply>,
    #[serde(rename = "botKey", default)]
    bot_key: String,
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type Handler = Arc<dyn Fn(Value, EventMeta) -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

struct DedupeSet {
    limit: usize,
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl DedupeSet {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            order: VecDeque::with_capacity(limit),
            set: HashSet::with_capacity(limit),
        }
    }

    fn seen(&mut self, id: &str) -> bool {
        if self.set.contains(id) {
            return true;
        }
        if self.order.len() >= self.limit {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        self.order.push_back(id.to_string());
        self.set.insert(id.to_string());
        false
    }
}

struct Inner {
    opts: Options,
    bot_key: String,
    application_id: String,
    status: String,
    rest_url: String,
    rest_secret: String,
    queues: RwLock<Vec<String>>,
    handlers: RwLock<HashMap<String, Vec<Handler>>>,
    dedupe: Mutex<DedupeSet>,
    _ctrl_conn: Connection,
    event_conn: Arc<Connection>,
    consumers: Mutex<HashMap<String, JoinHandle<()>>>,
    http: reqwest::Client,
    corr_seq: AtomicU64,
}

pub struct Client {
    inner: Arc<Inner>,
    hb_task: Mutex<Option<JoinHandle<()>>>,
    rpc_task: Mutex<Option<JoinHandle<()>>>,
}

impl Client {
    pub async fn connect(mut opts: Options) -> Result<Self, Error> {
        if opts.amqp_url.is_empty() {
            return Err(Error::Other("amqp_url is required".into()));
        }
        if opts.service.is_empty() {
            return Err(Error::Other("service is required".into()));
        }
        if opts.namespace.is_empty() {
            opts.namespace = "dgw".to_string();
        }
        if opts.instance_id.is_empty() {
            opts.instance_id = format!("rs-{:x}", std::process::id());
        }
        if opts.partitions == 0 {
            opts.partitions = 1;
        }

        let ctrl_conn =
            Connection::connect(&opts.amqp_url, ConnectionProperties::default()).await?;
        let rpc_ch = ctrl_conn.create_channel().await?;
        let mut rpc_consumer = rpc_ch
            .basic_consume(
                "amq.rabbitmq.reply-to",
                "dgw-rpc",
                BasicConsumeOptions {
                    no_ack: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await?;

        let rpc_wait: Arc<Mutex<HashMap<String, oneshot::Sender<ControlReply>>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let mut req = json!({
            "v": PROTOCOL_VERSION,
            "type": "register",
            "service": opts.service,
            "instanceId": opts.instance_id,
            "intents": opts.intents,
            "partitions": opts.partitions,
        });
        if !opts.events.is_empty() {
            req["events"] = json!(opts.events);
        }
        if !opts.bot_key.is_empty() {
            req["bot"] = json!({"key": opts.bot_key});
        } else {
            req["joinKey"] = json!(opts.join_key);
            req["bot"] = json!({"token": opts.token});
        }

        let wait_clone = rpc_wait.clone();
        let rpc_task = tokio::spawn(async move {
            while let Some(delivery) = rpc_consumer.next().await {
                if let Ok(d) = delivery {
                    if let Some(corr) = d.properties.correlation_id() {
                        if let Ok(rep) = serde_json::from_slice::<ControlReply>(&d.data) {
                            if let Some(tx) = wait_clone.lock().await.remove(corr.as_str()) {
                                let _ = tx.send(rep);
                            }
                        }
                    }
                }
            }
        });

        let corr = format!("reg-{}", std::process::id());
        let (tx, rx) = oneshot::channel();
        rpc_wait.lock().await.insert(corr.clone(), tx);
        let body = serde_json::to_vec(&req)?;
        rpc_ch
            .basic_publish(
                &format!("{}.control", opts.namespace),
                "request",
                BasicPublishOptions::default(),
                &body,
                BasicProperties::default()
                    .with_content_type("application/json".into())
                    .with_correlation_id(corr.clone().into())
                    .with_reply_to("amq.rabbitmq.reply-to".into())
                    .with_kind("register".into()),
            )
            .await?
            .await?;

        let rep = match tokio::time::timeout(opts.connect_timeout, rx).await {
            Ok(Ok(r)) => r,
            _ => {
                rpc_task.abort();
                return Err(Error::Timeout);
            }
        };
        if rep.status == "rejected" {
            rpc_task.abort();
            return Err(Error::Rejected {
                code: rep.code,
                message: rep.message,
                retry_after_ms: rep.retry_after_ms,
                supported_versions: rep.supported_versions,
            });
        }

        let bot_key = if !rep.bot_key.is_empty() {
            rep.bot_key.clone()
        } else {
            opts.bot_key.clone()
        };

        let event_conn = if let Some(b) = &rep.broker {
            if !b.vhost.is_empty() {
                let bot_url = with_credentials(&opts.amqp_url, &b.username, &b.password, &b.vhost)?;
                Arc::new(Connection::connect(&bot_url, ConnectionProperties::default()).await?)
            } else {
                Arc::new(Connection::connect(&opts.amqp_url, ConnectionProperties::default()).await?)
            }
        } else {
            Arc::new(Connection::connect(&opts.amqp_url, ConnectionProperties::default()).await?)
        };

        // Transfer pending waiters map into Inner.
        let inner = Arc::new(Inner {
            opts,
            bot_key,
            application_id: rep.application_id.clone(),
            status: rep.status.clone(),
            rest_url: rep.rest_url.clone(),
            rest_secret: rep.rest_secret.clone(),
            queues: RwLock::new(rep.queues.clone()),
            handlers: RwLock::new(HashMap::new()),
            dedupe: Mutex::new(DedupeSet::new(10_000)),
            _ctrl_conn: ctrl_conn,
            event_conn,
            consumers: Mutex::new(HashMap::new()),
            http: reqwest::Client::new(),
            corr_seq: AtomicU64::new(1),
        });

        rpc_task.abort();
        let _ = rpc_ch.close(200, "done").await;

        // Start consumers for initial queues.
        sync_consumers(&inner, &rep.queues, &rep.interactions_queue).await?;

        let hb_secs = if rep.heartbeat_seconds > 0 {
            rep.heartbeat_seconds
        } else {
            10
        };
        let inner_hb = inner.clone();
        let hb_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(hb_secs));
            interval.tick().await;
            loop {
                interval.tick().await;
                let req = json!({
                    "v": PROTOCOL_VERSION,
                    "type": "heartbeat",
                    "service": inner_hb.opts.service,
                    "instanceId": inner_hb.opts.instance_id,
                    "bot": {"key": inner_hb.bot_key},
                });
                if let Ok(rep) = rpc_call(&inner_hb, req, Duration::from_secs(10)).await {
                    if rep.status != "rejected" {
                        *inner_hb.queues.write().await = rep.queues.clone();
                        let _ = sync_consumers(&inner_hb, &rep.queues, &rep.interactions_queue).await;
                    }
                }
            }
        });

        Ok(Self {
            inner,
            hb_task: Mutex::new(Some(hb_task)),
            rpc_task: Mutex::new(None),
        })
    }

    pub async fn on<F, Fut>(&self, event: &str, f: F)
    where
        F: Fn(Value, EventMeta) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        let h: Handler = Arc::new(move |v, m| Box::pin(f(v, m)));
        self.inner
            .handlers
            .write()
            .await
            .entry(event.to_string())
            .or_default()
            .push(h);
    }

    pub fn bot_key(&self) -> &str {
        &self.inner.bot_key
    }

    pub fn application_id(&self) -> &str {
        &self.inner.application_id
    }

    pub fn status(&self) -> &str {
        &self.inner.status
    }

    pub async fn queues(&self) -> Vec<String> {
        self.inner.queues.read().await.clone()
    }

    pub async fn set_presence(&self, presence: Value) -> Result<(), Error> {
        self.send_command(3, presence).await
    }

    pub async fn request_members(&self, req: Value) -> Result<(), Error> {
        self.send_command(8, req).await
    }

    async fn send_command(&self, op: u32, data: Value) -> Result<(), Error> {
        let req = json!({
            "v": PROTOCOL_VERSION,
            "type": "command",
            "service": self.inner.opts.service,
            "instanceId": self.inner.opts.instance_id,
            "bot": {"key": self.inner.bot_key},
            "op": op,
            "d": data,
        });
        let rep = rpc_call(&self.inner, req, Duration::from_secs(15)).await?;
        if rep.status == "rejected" {
            return Err(Error::Rejected {
                code: rep.code,
                message: rep.message,
                retry_after_ms: rep.retry_after_ms,
                supported_versions: rep.supported_versions,
            });
        }
        Ok(())
    }

    pub async fn rest(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<(u16, Vec<u8>), Error> {
        let url = format!("{}{}", self.inner.rest_url.trim_end_matches('/'), path);
        let mut req = self
            .inner
            .http
            .request(method, url)
            .header("Authorization", format!("Bot {}", self.inner.rest_secret));
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        let bytes = resp.bytes().await?.to_vec();
        Ok((status, bytes))
    }

    pub async fn ready(&self, shard: u32, shards: u32) -> Result<Vec<ReadyLine>, Error> {
        let base = self.inner.rest_url.trim_end_matches("/api/v10");
        let url = format!("{base}/dgw/v1/ready?shard={shard}&shards={shards}");
        let resp = self
            .inner
            .http
            .get(url)
            .header("Authorization", format!("Bot {}", self.inner.rest_secret))
            .send()
            .await?;
        let status = resp.status().as_u16();
        let text = resp.text().await?;
        if status != 200 {
            return Err(Error::Other(format!("dgw ready: HTTP {status}: {text}")));
        }
        let mut out = Vec::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            out.push(serde_json::from_str::<ReadyLine>(line)?);
        }
        Ok(out)
    }

    pub async fn close(&self) {
        if let Some(t) = self.hb_task.lock().await.take() {
            t.abort();
        }
        let req = json!({
            "v": PROTOCOL_VERSION,
            "type": "unregister",
            "service": self.inner.opts.service,
            "instanceId": self.inner.opts.instance_id,
            "bot": {"key": self.inner.bot_key},
        });
        let _ = rpc_call(&self.inner, req, Duration::from_secs(5)).await;
        for (_, h) in self.inner.consumers.lock().await.drain() {
            h.abort();
        }
        if let Some(t) = self.rpc_task.lock().await.take() {
            t.abort();
        }
    }
}

async fn rpc_call(inner: &Inner, req: Value, timeout: Duration) -> Result<ControlReply, Error> {
    let ch = inner._ctrl_conn.create_channel().await?;
    let mut consumer = ch
        .basic_consume(
            "amq.rabbitmq.reply-to",
            "",
            BasicConsumeOptions {
                no_ack: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    let corr = format!("c-{}", inner.corr_seq.fetch_add(1, Ordering::Relaxed));
    let kind = req["type"].as_str().unwrap_or("request").to_string();
    let body = serde_json::to_vec(&req)?;
    ch.basic_publish(
        &format!("{}.control", inner.opts.namespace),
        "request",
        BasicPublishOptions::default(),
        &body,
        BasicProperties::default()
            .with_content_type("application/json".into())
            .with_correlation_id(corr.clone().into())
            .with_reply_to("amq.rabbitmq.reply-to".into())
            .with_kind(kind.into()),
    )
    .await?
    .await?;

    let fut = async {
        while let Some(delivery) = consumer.next().await {
            if let Ok(d) = delivery {
                if d.properties.correlation_id().as_ref().map(|s| s.as_str()) == Some(corr.as_str())
                {
                    return serde_json::from_slice::<ControlReply>(&d.data).map_err(Error::Json);
                }
            }
        }
        Err(Error::Timeout)
    };
    let res = match tokio::time::timeout(timeout, fut).await {
        Ok(r) => r,
        Err(_) => Err(Error::Timeout),
    };
    let _ = ch.close(200, "done").await;
    res
}

async fn sync_consumers(
    inner: &Arc<Inner>,
    queues: &[String],
    interactions_queue: &str,
) -> Result<(), Error> {
    let mut want: HashSet<String> = queues.iter().cloned().collect();
    if !interactions_queue.is_empty() {
        want.insert(interactions_queue.to_string());
    }
    let mut map = inner.consumers.lock().await;
    let to_remove: Vec<String> = map
        .keys()
        .filter(|q| !want.contains(*q))
        .cloned()
        .collect();
    for q in to_remove {
        if let Some(h) = map.remove(&q) {
            h.abort();
        }
    }
    for q in want {
        if map.contains_key(&q) {
            continue;
        }
        let ch = inner.event_conn.create_channel().await?;
        ch.basic_qos(32, BasicQosOptions::default()).await?;
        let mut consumer = ch
            .basic_consume(&q, "", BasicConsumeOptions::default(), FieldTable::default())
            .await?;
        let inner_c = inner.clone();
        let handle = tokio::spawn(async move {
            while let Some(delivery) = consumer.next().await {
                if let Ok(d) = delivery {
                    handle_delivery(&inner_c, d).await;
                }
            }
        });
        map.insert(q, handle);
    }
    Ok(())
}

async fn handle_delivery(inner: &Inner, d: lapin::message::Delivery) {
    let mid = d
        .properties
        .message_id()
        .as_ref()
        .map(|s| s.to_string())
        .unwrap_or_default();
    if !mid.is_empty() && inner.dedupe.lock().await.seen(&mid) {
        let _ = d.ack(BasicAckOptions::default()).await;
        return;
    }
    let rk = d.routing_key.to_string();
    let name = rk.split('.').next().unwrap_or(&rk).to_string();
    let headers = d.properties.headers().as_ref();
    let meta = EventMeta {
        name: name.clone(),
        message_id: mid,
        routing_key: rk,
        shard: header_str(headers, "x-dgw-shard"),
        position: header_str(headers, "x-dgw-pos"),
        received_ms: header_i64(headers, "x-dgw-received-ms"),
    };
    let data: Value = match serde_json::from_slice(&d.data) {
        Ok(v) => v,
        Err(_) => {
            let _ = d.nack(BasicNackOptions::default()).await;
            return;
        }
    };
    let hs: Vec<Handler> = {
        let map = inner.handlers.read().await;
        let mut list = map.get(&name).cloned().unwrap_or_default();
        if let Some(star) = map.get("*") {
            list.extend(star.iter().cloned());
        }
        list
    };
    for h in hs {
        if h(data.clone(), meta.clone()).await.is_err() {
            let _ = d.nack(BasicNackOptions::default()).await;
            return;
        }
    }
    let _ = d.ack(BasicAckOptions::default()).await;
}

fn header_str(headers: Option<&FieldTable>, key: &str) -> String {
    let Some(h) = headers else {
        return String::new();
    };
    let Some(v) = h.inner().get(key) else {
        return String::new();
    };
    match v {
        AMQPValue::LongString(s) => s.to_string(),
        AMQPValue::ShortString(s) => s.to_string(),
        AMQPValue::LongInt(n) => n.to_string(),
        AMQPValue::LongLongInt(n) => n.to_string(),
        AMQPValue::ShortInt(n) => n.to_string(),
        _ => format!("{v:?}"),
    }
}

fn header_i64(headers: Option<&FieldTable>, key: &str) -> i64 {
    let Some(h) = headers else {
        return 0;
    };
    let Some(v) = h.inner().get(key) else {
        return 0;
    };
    match v {
        AMQPValue::LongLongInt(n) => *n,
        AMQPValue::LongInt(n) => *n as i64,
        AMQPValue::ShortInt(n) => *n as i64,
        _ => 0,
    }
}

fn with_credentials(raw_url: &str, user: &str, pass: &str, vhost: &str) -> Result<String, Error> {
    let mut u = Url::parse(raw_url)?;
    u.set_username(user)
        .map_err(|_| Error::Other("invalid username".into()))?;
    u.set_password(Some(pass))
        .map_err(|_| Error::Other("invalid password".into()))?;
    u.set_path(&format!("/{vhost}"));
    Ok(u.to_string())
}
