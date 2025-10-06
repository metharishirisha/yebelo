mod rsi;

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::message::Message;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;
use log::{info, error, warn};

#[derive(Debug, Deserialize)]
struct TradeData {
    token_address: String,
    price_in_sol: f64,
    amount_in_sol: f64,
    block_time: u64,
    transaction_type: String,
    trader_address: String,
    timestamp: u64,
}

#[derive(Debug, Serialize)]
struct RsiData {
    token_address: String,
    rsi_value: f64,
    current_price: f64,
    signal: String,
    timestamp: u64,
}

struct TokenState {
    prices: Vec<f64>,
    max_window: usize,
}

impl TokenState {
    fn new() -> Self {
        Self {
            prices: Vec::new(),
            max_window: 14,
        }
    }

    fn add_price(&mut self, price: f64) {
        self.prices.push(price);
        if self.prices.len() > self.max_window + 1 {
            self.prices.remove(0);
        }
    }

    fn calculate_rsi(&self) -> Option<f64> {
        if self.prices.len() < self.max_window + 1 {
            return None;
        }
        rsi::calculate_rsi(&self.prices, self.max_window)
    }
}

fn get_signal(rsi: f64) -> String {
    match rsi {
        r if r > 70.0 => "OVERBOUGHT".to_string(),
        r if r < 30.0 => "OVERSOLD".to_string(),
        _ => "NEUTRAL".to_string(),
    }
}

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    env_logger::init();

    let brokers = "localhost:9092";
    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", "rsi-processor")
        .set("bootstrap.servers", brokers)
        .set("enable.auto.commit", "true")
        .set("auto.offset.reset", "earliest")
        .create()?;

    consumer.subscribe(&["trade-data"])?;
    info!("✅ Subscribed to trade-data");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "5000")
        .create()?;

    let mut token_states: HashMap<String, TokenState> = HashMap::new();
    let mut count = 0u64;

    info!("🎯 Processing messages...");

    loop {
        match consumer.recv().await {
            Err(e) => warn!("Error: {}", e),
            Ok(msg) => {
                if let Some(Ok(payload)) = msg.payload_view::<str>() {
                    if let Ok(trade) = serde_json::from_str::<TradeData>(payload) {
                        count += 1;

                        let state = token_states
                            .entry(trade.token_address.clone())
                            .or_insert_with(TokenState::new);

                        state.add_price(trade.price_in_sol);

                        if let Some(rsi) = state.calculate_rsi() {
                            let rsi_data = RsiData {
                                token_address: trade.token_address.clone(),
                                rsi_value: rsi,
                                current_price: trade.price_in_sol,
                                signal: get_signal(rsi),
                                timestamp: trade.timestamp,
                            };

                            let payload = serde_json::to_string(&rsi_data)?;
                            let record = FutureRecord::to("rsi-data")
                                .payload(&payload)
                                .key(&trade.token_address);

                            let _ = producer.send(record, Duration::from_secs(0)).await;

                            if count % 50 == 0 {
                                info!(
                                    "📊 {} messages | Token: {}... | RSI: {:.2} | {}",
                                    count,
                                    &trade.token_address[..8],
                                    rsi,
                                    rsi_data.signal
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

