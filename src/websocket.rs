use super::{Kiwoom, from_kst, kst_day};
use anyhow::{Result, bail, ensure};
use serde_json::{Value, json};
use tokio::time::{Duration, Instant, sleep_until, timeout};
use trading_runtime::{
    adapters::{
        live::{decimal, rows, string},
        websocket::{Socket, reconnect},
    },
    application::realtime::Realtime,
    domain::{LastTrade, Quote},
};

const URL: &str = "wss://api.kiwoom.com:10000/api/websocket";

fn subscription(symbols: &[String]) -> Value {
    // The account session supports real-time market data for up to 200 symbols.
    let symbols = &symbols[..symbols.len().min(200)];
    let mut channels = vec![json!({"item":[""],"type":["00"]})];
    if !symbols.is_empty() {
        channels.push(json!({"item":symbols,"type":["0B","0D"]}));
    }
    json!({"trnm":"REG","grp_no":"1","refresh":"0","data":channels})
}

fn realtime(broker: &Kiwoom, feed: &Realtime, value: &Value) -> Result<()> {
    for row in rows(value, "data")? {
        let values = &row["values"];
        match row["type"].as_str() {
            Some("00") => {
                broker.account.verify(string(values, "9201")?)?;
                feed.account_changed();
            }
            Some("0B") => {
                let symbol = string(row, "item")?;
                feed.trade(
                    symbol,
                    LastTrade {
                        price: decimal(values, "10")?.abs(),
                        traded_at: from_kst(&format!("{}{}", kst_day(), string(values, "20")?))?,
                    },
                );
            }
            Some("0D") => {
                let symbol = string(row, "item")?;
                feed.quote(Quote {
                    symbol: symbol.into(),
                    observed_at: from_kst(&format!("{}{}", kst_day(), string(values, "21")?))?,
                    bid: decimal(values, "51")?.abs(),
                    ask: decimal(values, "41")?.abs(),
                });
            }
            _ => (),
        }
    }
    Ok(())
}

async fn session(broker: &Kiwoom, feed: &Realtime, url: &str) -> Result<()> {
    let token = broker.bearer().await?;
    let mut socket = Socket::open(url, None).await?;
    socket.json(&json!({"trnm":"LOGIN", "token":token})).await?;
    timeout(Duration::from_secs(10), async {
        loop {
            let frame = socket.read().await?;
            if frame["trnm"] == "PING" {
                socket.json(&frame).await?;
                continue;
            }
            ensure!(frame["trnm"] == "LOGIN", "키움 WebSocket 로그인 응답 오류");
            if frame["return_code"] != 0 {
                broker.token.invalidate(&token).await;
            }
            ensure!(frame["return_code"] == 0, "키움 WebSocket 로그인 거절");
            return Ok::<_, anyhow::Error>(());
        }
    })
    .await??;
    let mut symbols = feed.subscriptions();
    let mut first_ack = true;
    loop {
        let request = subscription(&symbols.borrow_and_update());
        socket.json(&request).await?;
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut awaiting_ack = true;
        loop {
            tokio::select! {
                _ = sleep_until(deadline), if awaiting_ack => bail!("키움 WebSocket 구독 확인 시간 초과"),
                changed = symbols.changed(), if !awaiting_ack => {changed?; break;}
                value = socket.read() => {
                    let value = value?;
                    match value["trnm"].as_str() {
                        Some("PING") => socket.json(&value).await?,
                        Some("REG") => {
                            ensure!(value["return_code"] == 0, "키움 WebSocket 구독 거절");
                            awaiting_ack = false;
                            if first_ack {
                                log::info!("키움 WebSocket 구독 완료");
                                feed.account_changed();
                                first_ack = false;
                            }
                        }
                        Some("REAL") => realtime(broker, feed, &value)?,
                        Some("SYSTEM") => bail!("키움 WebSocket 연결 종료 통보"),
                        _ => (),
                    }
                }
            }
        }
    }
}

pub(super) async fn run(broker: &Kiwoom, feed: &Realtime) -> Result<()> {
    reconnect(
        "키움",
        async || session(broker, feed, URL).await,
        || feed.clear_market(),
    )
    .await
}

#[cfg(test)]
#[path = "../tests/support/ws_peer.rs"]
mod peer;

#[cfg(test)]
mod tests {
    use super::{peer::Peer, *};
    use crate::broker::tests::adapter;
    use chrono::Utc;
    use tokio::net::TcpListener;
    use trading_runtime::adapters::live::Token;

    #[test]
    fn large_watchlists_preserve_the_account_subscription() {
        let symbols = (0..250).map(|n| format!("{n:06}")).collect::<Vec<_>>();
        let request = subscription(&symbols);
        assert!(request["data"][0]["type"] == json!(["00"]));
        assert_eq!(request["data"][1]["item"].as_array().unwrap().len(), 200);
    }

    #[tokio::test]
    async fn logs_in_before_registering_and_decodes_trade_book_and_account_events() -> Result<()> {
        let broker = adapter(String::new())?;
        broker
            .token
            .get(async || {
                Ok(Token {
                    bearer: "local".into(),
                    expires: Utc::now() + chrono::Duration::hours(1),
                })
            })
            .await?;
        let feed = Realtime::default();
        feed.set_symbols(vec!["005930".into()]);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let peer = async {
            let mut peer = Peer::accept(&listener).await?;
            assert!(peer.authorization.is_none());
            assert_eq!(peer.read().await?, json!({"trnm":"LOGIN","token":"local"}));
            peer.send(json!({"trnm":"PING"})).await?;
            assert_eq!(peer.read().await?, json!({"trnm":"PING"}));
            peer.send(json!({"trnm":"LOGIN","return_code":0})).await?;
            assert_eq!(
                peer.read().await?,
                json!({"trnm":"REG","grp_no":"1","refresh":"0",
                "data":[{"item":[""],"type":["00"]},{"item":["005930"],"type":["0B","0D"]}]})
            );
            peer.send(json!({"trnm":"REG","return_code":0})).await?;
            feed.order_notification().await;
            let now = Utc::now()
                .with_timezone(&chrono_tz::Asia::Seoul)
                .format("%H%M%S")
                .to_string();
            peer.send(json!({"trnm":"REAL","data":[
                {"type":"0B","item":"005930","values":{"10":"-99","20":now}},
                {"type":"0D","item":"005930","values":{"51":"-98","41":"+100","21":now}},
                {"type":"00","values":{"9201":"0012345678"}}]}))
                .await?;
            feed.order_notification().await;
            assert_eq!(feed.last_trade("005930").unwrap().price, 99);
            assert_eq!(feed.last_quote("005930").unwrap().bid, 98);
            feed.set_symbols(vec![]);
            assert_eq!(
                peer.read().await?["data"],
                json!([{"item":[""],"type":["00"]}])
            );
            Ok::<(), anyhow::Error>(())
        };
        timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = peer => result,
                result = session(&broker, &feed, &url) => result.and(Err(anyhow::anyhow!("client exited"))),
            }
        }).await??;
        Ok(())
    }
}
