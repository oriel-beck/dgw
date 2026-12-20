//! Conformance adapter for dgw-client (Rust), driven by cmd/dgw-conformance.

use std::env;
use std::sync::Arc;
use std::time::Duration;

use dgw_client::{Client, Error, Options};
use serde_json::json;

fn env_or(k: &str, def: &str) -> String {
    env::var(k).ok().filter(|s| !s.is_empty()).unwrap_or_else(|| def.to_string())
}

#[tokio::main]
async fn main() {
    let scenario = env_or("DGW_SCENARIO", "listen");
    let label = env_or("LABEL", "conf");
    let service = env_or("SERVICE", "conf");
    let partitions: u32 = env_or("PARTITIONS", "1").parse().unwrap_or(1);
    let intents: Vec<String> = env::var("INTENTS")
        .unwrap_or_default()
        .split(',')
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();

    let opts = Options {
        amqp_url: env::var("AMQP_URL").unwrap_or_default(),
        namespace: env_or("NAMESPACE", "dgw"),
        service: service.clone(),
        intents,
        partitions,
        token: env::var("BOT_TOKEN").unwrap_or_default(),
        join_key: env::var("JOIN_KEY").unwrap_or_default(),
        bot_key: env::var("BOT_KEY").unwrap_or_default(),
        connect_timeout: Duration::from_secs(20),
        ..Default::default()
    };

    if scenario == "join-expect-error" {
        match Client::connect(opts).await {
            Ok(c) => {
                c.close().await;
                eprintln!("expected rejection, but connected");
                std::process::exit(1);
            }
            Err(Error::Rejected { code, .. }) => {
                println!("rejected {code}");
                return;
            }
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
    }

    let client = match Client::connect(opts).await {
        Ok(c) => Arc::new(c),
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    };

    if scenario == "commands" {
        if let Err(e) = client
            .set_presence(json!({"status": "online", "activities": [], "since": null, "afk": false}))
            .await
        {
            eprintln!("{e}");
            client.close().await;
            std::process::exit(1);
        }
        client.close().await;
        return;
    }

    if scenario == "rest-ratelimit" {
        let mut tasks = Vec::new();
        for i in 0..8 {
            let c = client.clone();
            tasks.push(tokio::spawn(async move {
                let (status, _) = c
                    .rest(
                        reqwest::Method::POST,
                        "/channels/12345/messages",
                        Some(json!({"content": format!("burst-{i}")})),
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if status / 100 != 2 {
                    return Err(format!("HTTP {status}"));
                }
                Ok::<(), String>(())
            }));
        }
        for t in tasks {
            if let Err(e) = t.await.unwrap_or_else(|e| Err(e.to_string())) {
                eprintln!("{e}");
                client.close().await;
                std::process::exit(1);
            }
        }
        client.close().await;
        return;
    }

    let sink_url = env::var("SINK_URL").unwrap_or_default();
    let http = reqwest::Client::new();
    let label_c = label.clone();
    let service_c = service.clone();
    client
        .on("*", move |data, meta| {
            let http = http.clone();
            let sink_url = sink_url.clone();
            let label = label_c.clone();
            let service = service_c.clone();
            async move {
                let _ = http
                    .post(&sink_url)
                    .json(&json!({
                        "instance": label,
                        "service": service,
                        "name": meta.name,
                        "messageId": meta.message_id,
                        "shard": meta.shard,
                        "pos": meta.position,
                        "data": data,
                    }))
                    .send()
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(())
            }
        })
        .await;

    let qs = serde_json::to_string(&client.queues().await).unwrap_or_else(|_| "[]".into());
    println!("ready {} {}", qs, client.status());
    if env::var("PRINT_BOT_KEY").map(|v| !v.is_empty()).unwrap_or(false) {
        println!("botkey {}", client.bot_key());
    }

    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
    }
    client.close().await;
}
