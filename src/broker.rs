use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{FixedOffset, NaiveDateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Duration};
use trading_runtime::{
    adapters::live::*,
    application::{
        Broker, FatalBrokerError, Identity, SubmitOutcome,
        reconcile::{AccountSnapshot, OpenOrder},
        reports::AccountValuation,
    },
    config::Config,
    domain::{
        BrokerAmount, Kind, MarketQuote, OrderIntent, OrderTerms, OrderUpdate, Quote, Side, Status,
    },
};

const BASE: &str = "https://api.kiwoom.com";
const ACCOUNT: &str = "/api/dostk/acnt";

#[derive(Deserialize)]
struct Credentials {
    appkey: String,
    secretkey: String,
}
pub struct Kiwoom {
    base: String,
    http: Http,
    credentials: Credentials,
    account: String,
    token: TokenCache,
    names: DailyStockNames,
}

pub async fn connect(cfg: &Config) -> Result<Kiwoom> {
    Ok(Kiwoom {
        base: BASE.into(),
        http: Http::new(Duration::from_millis(215))?,
        token: TokenCache::default(),
        names: DailyStockNames::default(),
        account: cfg.broker.account_key.clone(),
        credentials: serde_json::from_str(&cfg.credentials)
            .map_err(|_| anyhow::anyhow!("invalid Kiwoom credentials JSON"))?,
    })
}
fn check(v: &Value) -> Result<()> {
    let code = v["return_code"]
        .as_i64()
        .context("missing Kiwoom return code")?;
    ensure!(
        !matches!(code.unsigned_abs(), 8005 | 8006 | 8040 | 8050 | 8103),
        FatalBrokerError::Authentication
    );
    ensure!(code == 0, "Kiwoom returned code {code}");
    Ok(())
}
fn from_kst(stamp: &str) -> Result<chrono::DateTime<Utc>> {
    let offset = FixedOffset::east_opt(9 * 3600).unwrap();
    Ok(NaiveDateTime::parse_from_str(stamp, "%Y%m%d%H%M%S")?
        .and_local_timezone(offset)
        .single()
        .context("invalid KST timestamp")?
        .to_utc())
}
impl Kiwoom {
    async fn stock_names(&self) -> Result<SymbolNames> {
        let mut names = SymbolNames::default();
        // ka10099 splits KRX listings across market and security-type lists.
        // K-OTC (30) and physical gold (80) use different trading venues.
        for market in [
            "0", "10", "50", "2", "3", "4", "5", "6", "7", "8", "9", "60", "70", "90",
        ] {
            let pages = self
                .pages("ka10099", "/api/dostk/stkinfo", &json!({"mrkt_tp": market}))
                .await?;
            for page in pages {
                for stock in rows(&page, "list")? {
                    if let Ok(code) = stock_code(string(stock, "code")?) {
                        names.insert(string(stock, "name")?, code);
                    }
                }
            }
        }
        Ok(names)
    }

    async fn page(
        &self,
        bearer: &str,
        tr: &str,
        path: &str,
        body: &Value,
        cursor: Option<&str>,
    ) -> Result<(Value, Option<String>)> {
        let mut req = self
            .http
            .client
            .post(format!("{}{path}", self.base))
            .json(body)
            .bearer_auth(bearer)
            .header("api-id", tr);
        if let Some(k) = cursor {
            req = req.header("cont-yn", "Y").header("next-key", k);
        }
        let resp = self.http.send(req).await?;
        let headers = resp.headers().clone();
        let data = success(resp).await?;
        check(&data)?;
        let next = match headers.get("cont-yn").map(|h| h.to_str()).transpose()? {
            Some("Y") => Some(
                headers
                    .get("next-key")
                    .context("missing Kiwoom cursor")?
                    .to_str()?
                    .to_owned(),
            ),
            Some("N" | "") | None => None,
            _ => anyhow::bail!("invalid Kiwoom continuation"),
        };
        Ok((data, next))
    }
    async fn bearer(&self) -> Result<String> {
        self.token.get(|| self.issue_token()).await
    }
    async fn issue_token(&self) -> Result<Token> {
        let body = json!({"grant_type":"client_credentials", "appkey": self.credentials.appkey, "secretkey": self.credentials.secretkey});
        let request = self
            .http
            .client
            .post(format!("{}/oauth2/token", self.base))
            .json(&body);
        let v = success(self.http.send(request).await?).await?;
        check(&v)?;
        let bearer = string(&v, "token")?.to_owned();
        let (id, _) = self
            .page(&bearer, "ka00001", ACCOUNT, &json!({}), None)
            .await?;
        ensure!(
            account_key(string(&id, "acctNo")?) == self.account,
            FatalBrokerError::AccountMismatch
        );
        Ok(Token {
            bearer,
            expires: from_kst(string(&v, "expires_dt")?)?,
        })
    }
    async fn positions(&self) -> Result<(BigDecimal, Vec<Value>)> {
        let pages = self
            .pages(
                "kt00018",
                ACCOUNT,
                &json!({"qry_tp":"1","dmst_stex_tp":"KRX"}),
            )
            .await?;
        let equity = decimal(&pages[0], "prsm_dpst_aset_amt")?;
        let mut positions = Vec::new();
        for page in pages {
            positions.extend(rows(&page, "acnt_evlt_remn_indv_tot")?.iter().cloned());
        }
        Ok((equity, positions))
    }
    async fn pages(&self, tr: &str, path: &str, body: &Value) -> Result<Vec<Value>> {
        let bearer = self.bearer().await?;
        let mut next = None;
        let mut seen = BTreeSet::new();
        let mut pages = Vec::new();
        loop {
            let (v, cursor) = self.page(&bearer, tr, path, body, next.as_deref()).await?;
            pages.push(v);
            let Some(key) = cursor else { return Ok(pages) };
            ensure!(
                !key.is_empty() && seen.insert(key.clone()),
                "invalid repeated Kiwoom cursor"
            );
            next = Some(key);
        }
    }
}
fn stock_code(s: &str) -> Result<&str> {
    let code = if s.len() == 7 {
        s.strip_prefix('A').unwrap_or(s)
    } else {
        s
    };
    domestic(code)?;
    Ok(code)
}
fn kst_day() -> String {
    Utc::now()
        .with_timezone(&FixedOffset::east_opt(9 * 3600).unwrap())
        .format("%Y%m%d")
        .to_string()
}
fn order_parts(id: &str) -> Result<(&str, &str, &str)> {
    let mut parts = id.split('-');
    let (Some(day), Some(symbol), Some(number), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        anyhow::bail!("invalid dated Kiwoom order ID")
    };
    chrono::NaiveDate::parse_from_str(day, "%Y%m%d")?;
    domestic(symbol)?;
    ensure!(
        number.bytes().all(|b| b.is_ascii_digit()) && number.parse::<u64>()? > 0,
        "invalid order number"
    );
    Ok((day, symbol, number))
}
fn parse_book(v: &Value, symbol: &str) -> Result<MarketQuote> {
    ensure!(v["stk_cd"] == symbol, "unexpected Kiwoom quote symbol");
    let time = format!("{}{}", string(v, "date")?, string(v, "tm")?);
    Ok(MarketQuote::Open(Some(Quote {
        symbol: symbol.into(),
        observed_at: from_kst(&time)?,
        bid: decimal(v, "buy_1bid")?.abs(),
        ask: decimal(v, "sel_1bid")?.abs(),
    })))
}
impl Broker for Kiwoom {
    async fn resolve_symbol(&self, input: &str) -> Result<String> {
        if domestic(input).is_ok() {
            return Ok(input.into());
        }
        self.names.resolve(input, || self.stock_names()).await
    }

    fn portfolio_buy_kind(&self) -> Option<Kind> {
        Some(Kind::Market)
    }
    async fn inventory(&self) -> Result<std::collections::BTreeMap<String, BigDecimal>> {
        let filters = json!({"all_stk_tp":"0","trde_tp":"0","stk_cd":"","stex_tp":"0"});
        for page in self.pages("ka10075", ACCOUNT, &filters).await? {
            ensure!(
                rows(&page, "oso")?.is_empty(),
                "키움 계좌에 미체결 주문이 있습니다"
            );
        }
        self.held_positions().await
    }

    async fn held_positions(&self) -> Result<std::collections::BTreeMap<String, BigDecimal>> {
        let mut held = std::collections::BTreeMap::new();
        for p in self.positions().await?.1 {
            let code = stock_code(string(&p, "stk_cd")?)?;
            let qty = decimal(&p, "rmnd_qty")?;
            ensure!(qty >= 0, "negative stock position");
            if qty > 0 {
                *held.entry(code.into()).or_default() += qty;
            }
        }
        Ok(held)
    }
    async fn terms(&self, i: &OrderIntent, original: Option<&str>) -> Result<OrderTerms> {
        stock_market(i)?;
        ensure!(original.is_none(), "market orders cannot be amended");
        let bearer = self.bearer().await?;
        if i.side == Side::Buy {
            let (info, _) = self
                .page(
                    &bearer,
                    "ka10100",
                    "/api/dostk/stkinfo",
                    &json!({"stk_cd":i.symbol}),
                    None,
                )
                .await?;
            let state = string(&info, "state")?;
            ensure!(
                info["code"] == i.symbol
                    && !state.contains("거래정지")
                    && !state.contains("매매정지"),
                "키움에서 거래 가능한 종목으로 확인되지 않았습니다"
            );
        }
        let (book, _) = self
            .page(
                &bearer,
                "ka10007",
                "/api/dostk/mrkcond",
                &json!({"stk_cd":i.symbol}),
                None,
            )
            .await?;
        let quote = parse_book(&book, &i.symbol)?;
        let (qty, cash) = if i.side == Side::Buy {
            let upper = decimal(&book, "upl_pric")?.abs();
            ensure!(upper > 0, "missing daily market order ceiling");
            let body = json!({"stk_cd":i.symbol,"uv":upper.to_plain_string()});
            let (v, _) = self.page(&bearer, "kt00011", ACCOUNT, &body, None).await?;
            let cash = decimal(&v, "profa_100ord_alow_amt")?;
            let qty = decimal(&v, "profa_100ord_alowq")?;
            ensure!(qty >= 0 && cash >= 0, "invalid Kiwoom cash buying power");
            (qty.min((&cash / upper).with_scale(0)), Some(cash))
        } else {
            let available = self
                .snapshot(&i.symbol)
                .await?
                .available
                .context("unknown sellable stock quantity")?;
            (available, None)
        };
        stock_terms(&self.account, i, quote, qty, cash)
    }
    async fn submit(&self, i: &OrderIntent) -> Result<SubmitOutcome> {
        if let Err(e) = stock_market(i) {
            return Ok(SubmitOutcome::Blocked(e.to_string()));
        }
        let api = if i.side == Side::Buy {
            "kt10000"
        } else {
            "kt10001"
        };
        let body = json!({"dmst_stex_tp":"KRX","stk_cd":i.symbol,"ord_qty":i.quantity.normalized().to_plain_string(),"ord_uv":"","trde_tp":"3","cond_uv":""});
        let date = kst_day();
        let (v, _) = self
            .page(&self.bearer().await?, api, "/api/dostk/ordr", &body, None)
            .await?;
        let number = string(&v, "ord_no")?;
        ensure!(
            number.bytes().all(|c| c.is_ascii_digit()) && number.parse::<u64>()? > 0,
            "invalid Kiwoom order number"
        );
        Ok(SubmitOutcome::Accepted(format!(
            "{date}-{}-{number}",
            i.symbol
        )))
    }
    async fn lookup(&self, _: &str) -> Result<Option<String>> {
        anyhow::bail!("Kiwoom does not expose client order lookup")
    }
    async fn fetch(&self, id: &str) -> Result<OrderUpdate> {
        let (day, symbol, number) = order_parts(id)?;
        let body = json!({"ord_dt":day,"stk_bond_tp":"1","mrkt_tp":"0","sell_tp":"0","qry_tp":"0","stk_cd":symbol,"fr_ord_no":"","dmst_stex_tp":"KRX"});
        let mut qty = None;
        let mut filled = BigDecimal::from(0);
        let mut gross = BigDecimal::from(0);
        let mut cancelled = BigDecimal::from(0);
        let mut trades = BTreeSet::new();
        let mut cancellations = BTreeSet::new();
        let mut rejected = false;
        for page in self.pages("kt00009", ACCOUNT, &body).await? {
            for row in rows(&page, "acnt_ord_cntr_prst_array")? {
                let n = string(row, "ord_no")?.parse::<u64>()?;
                if stock_code(string(row, "stk_cd")?)? != symbol {
                    continue;
                }
                if n != number.parse::<u64>()? {
                    if row["orig_ord_no"]
                        .as_str()
                        .and_then(|s| s.parse::<u64>().ok())
                        == Some(number.parse()?)
                        && string(row, "io_tp_nm")?.contains("취소")
                        && cancellations.insert(n)
                    {
                        cancelled += decimal(row, "cnfm_qty")?;
                    }
                    continue;
                }
                ensure!(
                    row["trde_tp"] == "시장가" && row["dmst_stex_tp"] == "KRX",
                    "unexpected Kiwoom order type"
                );
                let order_qty = decimal(row, "ord_qty")?;
                ensure!(
                    qty.as_ref().is_none_or(|q| q == &order_qty),
                    "conflicting order quantity"
                );
                qty = Some(order_qty);
                rejected |= row["acpt_tp"] == "거부";
                let size = decimal(row, "cntr_qty")?;
                if size > 0 {
                    let trade = string(row, "cntr_no")?;
                    ensure!(
                        trades.insert(trade.to_owned()),
                        "duplicate Kiwoom execution"
                    );
                    let price = decimal(row, "cntr_uv")?;
                    ensure!(price > 0, "invalid execution price");
                    gross += price * &size;
                    filled += size;
                }
            }
        }
        let qty = qty.context("Kiwoom order not present in dated order history")?;
        let left = &qty - &filled - &cancelled;
        let status = if filled == qty {
            Status::Filled
        } else if rejected {
            Status::Rejected
        } else if left == 0 && cancelled > 0 {
            Status::Cancelled
        } else if filled > 0 {
            Status::PartiallyFilled
        } else {
            Status::Open
        };
        let update = OrderUpdate {
            broker_order_id: id.into(),
            status,
            fill_id: None,
            average_price: (filled > 0).then(|| &gross / &filled),
            filled,
            remaining: if rejected { 0.into() } else { left },
            cancelled_quantity: (cancelled > 0).then_some(cancelled),
            turnover: Some(BrokerAmount {
                amount: gross,
                currency: "KRW".into(),
                source: "Kiwoom kt00009 executions".into(),
            }),
            fees: None,
        };
        update.validate(id, &qty)?;
        Ok(update)
    }
    async fn cancel(&self, id: &str) -> Result<()> {
        let (day, symbol, number) = order_parts(id)?;
        ensure!(
            day == kst_day(),
            "cannot cancel a different business day's order"
        );
        let body =
            json!({"dmst_stex_tp":"KRX","orig_ord_no":number,"stk_cd":symbol,"cncl_qty":"0"});
        let (v, _) = self
            .page(
                &self.bearer().await?,
                "kt10003",
                "/api/dostk/ordr",
                &body,
                None,
            )
            .await?;
        string(&v, "ord_no")?;
        Ok(())
    }

    async fn account_identity(&self) -> Result<Identity> {
        self.bearer().await?;
        Ok(Identity::new(
            "kiwoom",
            "production",
            &self.account,
            &self.account,
        ))
    }
    async fn valuation(&self) -> Result<AccountValuation> {
        let (equity, _) = self.positions().await?;
        Ok(AccountValuation {
            canonical_account: self.account.clone(),
            currency: "KRW".into(),
            observed_at: Utc::now(),
            equity,
            source: "kt00018.prsm_dpst_aset_amt".into(),
        })
    }
    async fn snapshot(&self, symbol: &str) -> Result<AccountSnapshot> {
        domestic(symbol)?;
        let (_, positions) = self.positions().await?;
        let mut holding = BigDecimal::from(0);
        let mut acquisition_cost = Some(BigDecimal::from(0));
        let mut available = BigDecimal::from(0);
        for p in positions {
            let code = string(&p, "stk_cd")?;
            if code == symbol || code.strip_prefix('A') == Some(symbol) {
                let quantity = decimal(&p, "rmnd_qty")?;
                add_lot_cost(&mut acquisition_cost, &quantity, &p, "pur_pric");
                holding += quantity;
                available += decimal(&p, "trde_able_qty")?;
            }
        }
        let body = json!({"all_stk_tp":"1","trde_tp":"0","stk_cd":symbol,"stex_tp":"0"});
        let mut open_orders = Vec::new();
        for page in self.pages("ka10075", ACCOUNT, &body).await? {
            for order in rows(&page, "oso")? {
                ensure!(
                    account_key(string(order, "acnt_no")?) == self.account,
                    FatalBrokerError::AccountMismatch
                );
                ensure!(order["stk_cd"] == symbol, "unexpected Kiwoom order symbol");
                open_orders.push(OpenOrder {
                    broker_order_id: format!("{}-{symbol}-{}", kst_day(), string(order, "ord_no")?),
                    remaining: decimal(order, "oso_qty")?,
                });
            }
        }
        Ok(AccountSnapshot {
            canonical_account: self.account.clone(),
            symbol: symbol.into(),
            observed_at: Utc::now(),
            holding,
            acquisition_cost,
            available: Some(available),
            open_orders,
        })
    }
    async fn last_trade(&self, symbol: &str) -> Result<trading_runtime::domain::LastTrade> {
        domestic(symbol)?;
        let bearer = self.bearer().await?;
        let (data, _) = self
            .page(
                &bearer,
                "ka10079",
                "/api/dostk/chart",
                &json!({"stk_cd":symbol,"tic_scope":"1","upd_stkpc_tp":"0"}),
                None,
            )
            .await?;
        ensure!(data["stk_cd"] == symbol, "unexpected Kiwoom tick symbol");
        let tick = rows(&data, "stk_tic_chart_qry")?
            .first()
            .context("missing Kiwoom trade")?;
        Ok(trading_runtime::domain::LastTrade {
            price: decimal(tick, "cur_prc")?.abs(),
            traded_at: from_kst(string(tick, "cntr_tm")?)?,
        })
    }
    async fn market_quote(&self, symbol: &str) -> Result<MarketQuote> {
        domestic(symbol)?;
        let bearer = self.bearer().await?;
        let (v, _) = self
            .page(
                &bearer,
                "ka10007",
                "/api/dostk/mrkcond",
                &json!({"stk_cd":symbol}),
                None,
            )
            .await?;
        parse_book(&v, symbol)
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
