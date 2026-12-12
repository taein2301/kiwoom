#[path = "websocket.rs"]
mod websocket;

use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{FixedOffset, NaiveDateTime, Timelike, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Duration};
use trading_runtime::{
    adapters::live::*,
    application::{
        Broker, FatalBrokerError, Identity, SubmitOutcome,
        reconcile::{AccountSnapshot, OpenOrder},
        reports::{AccountValuation, StartupAssets, startup_component},
    },
    config::Config,
    domain::{
        BrokerAmount, Kind, MarketQuote, OrderIntent, OrderTerms, OrderUpdate, Quote, Side, Status,
    },
};

const BASE: &str = "https://api.kiwoom.com";
const ACCOUNT: &str = "/api/dostk/acnt";

const TOKEN: ApiOperation = ApiOperation::new("키움 TR", "au10001", "접근 토큰 발급");
const DEPOSIT: ApiOperation = ApiOperation::new("키움 TR", "kt00001", "예수금·주문 가능 금액 조회");
const ACCOUNT_NUMBER: ApiOperation = ApiOperation::new("키움 TR", "ka00001", "계좌번호 조회");
const STOCK_LIST: ApiOperation = ApiOperation::new("키움 TR", "ka10099", "시장별 종목 목록 조회");
const STOCK_INFO: ApiOperation = ApiOperation::new("키움 TR", "ka10100", "종목 정보 조회");
const QUOTE: ApiOperation = ApiOperation::new("키움 TR", "ka10007", "주식 시세·호가 조회");
const TICK_CHART: ApiOperation = ApiOperation::new("키움 TR", "ka10079", "주식 틱 차트 조회");
const OPEN_ORDERS: ApiOperation = ApiOperation::new("키움 TR", "ka10075", "미체결 주문 조회");
const ORDER_FILLS: ApiOperation =
    ApiOperation::new("키움 TR", "kt00009", "계좌별 주문 체결 현황 조회");
const TODAY_FILLS: ApiOperation =
    ApiOperation::new("키움 TR", "ka10076", "당일 주문 체결·수수료 조회");
const BUYING_QUANTITY: ApiOperation =
    ApiOperation::new("키움 TR", "kt00011", "증거금률별 주문 가능 수량 조회");
const ACCOUNT_BALANCE: ApiOperation =
    ApiOperation::new("키움 TR", "kt00018", "계좌 평가·잔고 조회");
const BUY: ApiOperation = ApiOperation::new("키움 TR", "kt10000", "주식 매수 주문");
const SELL: ApiOperation = ApiOperation::new("키움 TR", "kt10001", "주식 매도 주문");
const CANCEL: ApiOperation = ApiOperation::new("키움 TR", "kt10003", "주식 주문 취소");

#[derive(Deserialize)]
struct Credentials {
    appkey: String,
    secretkey: String,
}
pub struct Kiwoom {
    base: String,
    http: Http,
    credentials: Credentials,
    account: AccountPin,
    token: TokenCache,
    names: DailyStockNames,
    display_names: DailyStockNames,
}

pub async fn connect(cfg: &Config) -> Result<Kiwoom> {
    Ok(Kiwoom {
        base: BASE.into(),
        http: Http::new(Duration::from_millis(215))?,
        token: TokenCache::default(),
        names: DailyStockNames::default(),
        display_names: DailyStockNames::default(),
        account: AccountPin::load(cfg).await?,
        credentials: serde_json::from_str(&cfg.credentials)
            .map_err(|_| anyhow::anyhow!("invalid Kiwoom credentials JSON"))?,
    })
}
async fn checked_response(response: ApiResponse) -> Result<Value> {
    let tr = response.operation;
    let status = response.raw.status();
    let data = success(response).await?;
    let raw_code = &data["return_code"];
    let number = raw_code.as_i64();
    if number != Some(0) {
        let error = broker_response_error(tr, status, &data);
        if number.is_some_and(|n| matches!(n.unsigned_abs(), 8005 | 8006 | 8040 | 8050 | 8103)) {
            return Err(
                anyhow::Error::new(FatalBrokerError::Authentication).context(format!("{error:#}"))
            );
        }
        return Err(error);
    }
    Ok(data)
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
    async fn stock_names(&self, display_only: bool) -> Result<SymbolNames> {
        let mut names = SymbolNames::default();
        // ka10099 splits KRX listings across market and security-type lists.
        // K-OTC (30) and physical gold (80) use different trading venues.
        for market in [
            "0", "10", "50", "2", "3", "4", "5", "6", "7", "8", "9", "60", "70", "90",
        ] {
            let pages = self
                .pages(
                    STOCK_LIST,
                    "/api/dostk/stkinfo",
                    &json!({"mrkt_tp": market}),
                )
                .await?;
            for page in pages {
                // Some empty market segments return success without a list. A
                // partial catalog is useful for display but cannot resolve an order.
                if display_only && (page["list"].is_null() || page["list"].as_str() == Some("")) {
                    continue;
                }
                for stock in
                    rows(&page, "list").with_context(|| format!("{STOCK_LIST} · 시장={market}"))?
                {
                    if let Ok(code) = stock_code(string(stock, "code")?) {
                        names.insert(string(stock, "name")?, code);
                    }
                }
            }
        }
        ensure!(
            !display_only || !names.is_empty(),
            "키움 종목명 표시 목록이 비었습니다"
        );
        Ok(names)
    }

    async fn page(
        &self,
        bearer: &str,
        tr: ApiOperation,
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
            .header("api-id", tr.id);
        if let Some(k) = cursor {
            req = req.header("cont-yn", "Y").header("next-key", k);
        }
        let resp = self.http.send(tr, req).await?;
        let headers = resp.raw.headers().clone();
        let data = checked_response(resp).await?;
        let next = match headers.get("cont-yn").map(|h| h.to_str()).transpose()? {
            Some("Y") => Some(
                headers
                    .get("next-key")
                    .with_context(|| format!("{tr} · 다음 페이지 조회 키 누락"))?
                    .to_str()?
                    .to_owned(),
            ),
            Some("N" | "") | None => None,
            _ => anyhow::bail!("{tr} · 연속 조회 여부 값 오류"),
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
        let resp = self.http.send(TOKEN, request).await?;
        let v = checked_response(resp).await?;
        let bearer = string(&v, "token").context(TOKEN)?.to_owned();
        let (id, _) = self
            .page(&bearer, ACCOUNT_NUMBER, ACCOUNT, &json!({}), None)
            .await?;
        let number = string(&id, "acctNo").context(ACCOUNT_NUMBER)?;
        ensure!(
            number.len() == 10 && number.bytes().all(|b| b.is_ascii_digit()),
            "invalid Kiwoom account number"
        );
        self.account.verify(number)?;
        Ok(Token {
            bearer,
            expires: from_kst(string(&v, "expires_dt")?)?,
        })
    }
    async fn positions(&self) -> Result<(BigDecimal, Vec<Value>)> {
        let pages = self
            .pages(
                ACCOUNT_BALANCE,
                ACCOUNT,
                &json!({"qry_tp":"1","dmst_stex_tp":"KRX"}),
            )
            .await?;
        let equity = decimal(&pages[0], "prsm_dpst_aset_amt").context(ACCOUNT_BALANCE)?;
        let mut positions = Vec::new();
        for page in pages {
            let lots = rows(&page, "acnt_evlt_remn_indv_tot").context(ACCOUNT_BALANCE)?;
            for lot in lots {
                if let (Some(code), Some(name)) = (lot["stk_cd"].as_str(), lot["stk_nm"].as_str())
                    && let Ok(symbol) = stock_code(code)
                {
                    self.display_names.remember_display_name(symbol, name);
                }
            }
            positions.extend(lots.iter().cloned());
        }
        Ok((equity, positions))
    }
    async fn pages(&self, tr: ApiOperation, path: &str, body: &Value) -> Result<Vec<Value>> {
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
                "{tr} · 다음 페이지 조회 키 누락 또는 반복"
            );
            next = Some(key);
        }
    }
}
// ka10076 has no execution ID. Attribute its fee only when one order row
// accounts for the complete quantity and gross amount verified by kt00009.
fn matched_fee(
    pages: &[Value],
    symbol: &str,
    number: u64,
    filled: &BigDecimal,
    gross: &BigDecimal,
) -> Result<Option<BrokerAmount>> {
    let mut matched = None;
    for page in pages {
        for row in rows(page, "cntr")? {
            if string(row, "ord_no")?.parse::<u64>()? == number
                && stock_code(string(row, "stk_cd")?)? == symbol
            {
                if matched.is_some() {
                    return Ok(None);
                }
                matched = Some(row);
            }
        }
    }
    let Some(row) = matched else { return Ok(None) };
    if row["ord_stt"] != "체결"
        || row["stex_tp"] != "1"
        || decimal(row, "cntr_qty")? != *filled
        || decimal(row, "cntr_pric")? * filled != *gross
    {
        return Ok(None);
    }
    let amount = decimal(row, "tdy_trde_cmsn")?;
    Ok((amount >= 0).then(|| BrokerAmount {
        amount,
        currency: "KRW".into(),
        source: "Kiwoom ka10076 tdy_trde_cmsn".into(),
    }))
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
fn quote_session_possible(now: chrono::DateTime<Utc>) -> bool {
    // The domestic consolidated feed spans the KRX and NXT sessions.
    (8..20).contains(&now.with_timezone(&chrono_tz::Asia::Seoul).hour())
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
    async fn stream(&self, feed: &trading_runtime::application::realtime::Realtime) -> Result<()> {
        websocket::run(self, feed).await
    }

    fn order_label(&self, id: &str) -> String {
        match order_parts(id) {
            Ok((_, symbol, _)) => format!("{id} · 종목={}", self.symbol_label(symbol)),
            Err(_) => id.to_owned(),
        }
    }

    fn symbol_name(&self, symbol: &str) -> Option<String> {
        self.display_names
            .display_name(symbol)
            .or_else(|| self.names.display_name(symbol))
    }

    async fn refresh_symbol_names(&self) -> Result<()> {
        self.display_names.refresh(|| self.stock_names(true)).await
    }

    async fn resolve_symbol(&self, input: &str) -> Result<String> {
        if domestic(input).is_ok() {
            return Ok(input.into());
        }
        self.names.resolve(input, || self.stock_names(false)).await
    }

    fn portfolio_buy_kind(&self) -> Option<Kind> {
        Some(Kind::Market)
    }
    async fn inventory(&self) -> Result<std::collections::BTreeMap<String, BigDecimal>> {
        let filters = json!({"all_stk_tp":"0","trde_tp":"0","stk_cd":"","stex_tp":"0"});
        for page in self.pages(OPEN_ORDERS, ACCOUNT, &filters).await? {
            ensure!(
                rows(&page, "oso").context(OPEN_ORDERS)?.is_empty(),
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
                    STOCK_INFO,
                    "/api/dostk/stkinfo",
                    &json!({"stk_cd":i.symbol}),
                    None,
                )
                .await?;
            let state = string(&info, "state").context(STOCK_INFO)?;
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
                QUOTE,
                "/api/dostk/mrkcond",
                &json!({"stk_cd":i.symbol}),
                None,
            )
            .await?;
        let quote = parse_book(&book, &i.symbol).context(QUOTE)?;
        let (qty, cash) = if i.side == Side::Buy {
            let upper = decimal(&book, "upl_pric")?.abs();
            ensure!(upper > 0, "missing daily market order ceiling");
            let body = json!({"stk_cd":i.symbol,"uv":upper.to_plain_string()});
            let (v, _) = self
                .page(&bearer, BUYING_QUANTITY, ACCOUNT, &body, None)
                .await?;
            let cash = decimal(&v, "profa_100ord_alow_amt").context(BUYING_QUANTITY)?;
            let qty = decimal(&v, "profa_100ord_alowq").context(BUYING_QUANTITY)?;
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
        stock_terms(self.account.key()?, i, quote, qty, cash)
    }
    async fn submit(&self, i: &OrderIntent) -> Result<SubmitOutcome> {
        if let Err(e) = stock_market(i) {
            return Ok(SubmitOutcome::Blocked(e.to_string()));
        }
        let api = if i.side == Side::Buy { BUY } else { SELL };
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
        anyhow::bail!("키움 API는 요청 ID를 이용한 주문 조회를 지원하지 않습니다")
    }
    async fn fetch(&self, id: &str) -> Result<OrderUpdate> {
        // Leave the order-refresh deadline to the dated execution history.
        let fee_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let (day, symbol, number) = order_parts(id)?;
        let body = json!({"ord_dt":day,"stk_bond_tp":"1","mrkt_tp":"0","sell_tp":"0","qry_tp":"0","stk_cd":symbol,"fr_ord_no":"","dmst_stex_tp":"KRX"});
        let mut qty = None;
        let mut filled = BigDecimal::from(0);
        let mut gross = BigDecimal::from(0);
        let mut cancelled = BigDecimal::from(0);
        let mut trades = BTreeSet::new();
        let mut cancellations = BTreeSet::new();
        let mut rejected = false;
        for page in self.pages(ORDER_FILLS, ACCOUNT, &body).await? {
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
        let mut fees = None;
        if filled > 0 && day == kst_day() && tokio::time::Instant::now() < fee_deadline {
            let body =
                json!({"qry_tp":"1","sell_tp":"0","stk_cd":symbol,"ord_no":"","stex_tp":"1"});
            let lookup = async {
                let pages = self.pages(TODAY_FILLS, ACCOUNT, &body).await?;
                matched_fee(&pages, symbol, number.parse()?, &filled, &gross)
            };
            let deadline = fee_deadline.min(tokio::time::Instant::now() + Duration::from_secs(1));
            match tokio::time::timeout_at(deadline, lookup).await {
                Ok(Ok(amount)) if day == kst_day() => fees = amount,
                Ok(Err(error)) if error.is::<FatalBrokerError>() => return Err(error),
                Ok(Err(error)) => log::warn!("{TODAY_FILLS} · {error:#}"),
                Err(_) => log::warn!("{TODAY_FILLS} · 조회 시간 초과"),
                _ => (),
            }
        }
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
            fees,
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
                CANCEL,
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
            self.account.key()?,
            self.account.key()?,
        ))
    }
    async fn startup_assets(&self) -> Result<StartupAssets> {
        let bearer = tokio::time::timeout(Duration::from_secs(5), self.bearer()).await??;
        let summary_query = json!({"qry_tp":"1", "dmst_stex_tp":"KRX"});
        let cash_query = json!({"qry_tp":"3"});
        let (summary, funds) = tokio::try_join!(
            startup_component(
                "계좌 평가·잔고",
                self.page(&bearer, ACCOUNT_BALANCE, ACCOUNT, &summary_query, None)
            ),
            startup_component(
                "원화 매수 가능 금액",
                self.page(&bearer, DEPOSIT, ACCOUNT, &cash_query, None)
            ),
        )?;
        let field =
            |reply: &Option<(Value, Option<String>)>, operation: ApiOperation, key: &str| {
                decimal(&reply.as_ref()?.0, key)
                    .inspect_err(|error| log::warn!("시작 알림 · {operation} · {error:#}"))
                    .ok()
            };
        Ok(StartupAssets {
            canonical_account: self.account.key()?.to_owned(),
            total: field(&summary, ACCOUNT_BALANCE, "prsm_dpst_aset_amt"),
            positions: field(&summary, ACCOUNT_BALANCE, "tot_evlt_amt"),
            buying_power: field(&funds, DEPOSIT, "100stk_ord_alow_amt"),
        })
    }

    async fn valuation(&self) -> Result<AccountValuation> {
        let (equity, _) = self.positions().await?;
        Ok(AccountValuation {
            canonical_account: self.account.key()?.to_owned(),
            currency: "KRW".into(),
            observed_at: Utc::now(),
            equity,
            source: "kt00018.prsm_dpst_aset_amt".into(),
        })
    }
    async fn snapshot(&self, symbol: &str) -> Result<AccountSnapshot> {
        domestic(symbol)?;
        let (_, positions) = self.positions().await.context("잔고 조회")?;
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
        for page in self
            .pages(OPEN_ORDERS, ACCOUNT, &body)
            .await
            .context("미체결 주문 조회")?
        {
            for order in rows(&page, "oso").context(OPEN_ORDERS)? {
                ensure!(
                    account_key(string(order, "acnt_no")?) == self.account.key()?,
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
            canonical_account: self.account.key()?.to_owned(),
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
                TICK_CHART,
                "/api/dostk/chart",
                &json!({"stk_cd":symbol,"tic_scope":"1","upd_stkpc_tp":"0"}),
                None,
            )
            .await?;
        ensure!(data["stk_cd"] == symbol, "unexpected Kiwoom tick symbol");
        let tick = rows(&data, "stk_tic_chart_qry")
            .context(TICK_CHART)?
            .first()
            .with_context(|| format!("{TICK_CHART} · 최근 체결 내역 없음"))?;
        Ok(trading_runtime::domain::LastTrade {
            price: decimal(tick, "cur_prc")?.abs(),
            traded_at: from_kst(string(tick, "cntr_tm")?)?,
        })
    }
    async fn market_quote(&self, symbol: &str) -> Result<MarketQuote> {
        domestic(symbol)?;
        if !quote_session_possible(Utc::now()) {
            return Ok(MarketQuote::Closed);
        }
        let bearer = self.bearer().await?;
        let (v, _) = self
            .page(
                &bearer,
                QUOTE,
                "/api/dostk/mrkcond",
                &json!({"stk_cd":symbol}),
                None,
            )
            .await?;
        parse_book(&v, symbol).context(QUOTE)
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
