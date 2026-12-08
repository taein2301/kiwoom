use super::*;
use crate::mock_http::{Reply, server};
use trading_runtime::application::Broker;

fn adapter(base: String) -> Result<Kiwoom> {
    Ok(Kiwoom {
        base,
        http: Http::new(Duration::ZERO)?,
        credentials: Credentials {
            appkey: "test".into(),
            secretkey: "secret".into(),
        },
        account: account_key("0012345678"),
        token: TokenCache::default(),
        names: DailyStockNames::default(),
    })
}

#[tokio::test]
async fn korean_stock_lookup_reads_continuations_before_selecting_a_code() -> Result<()> {
    let endpoint = "POST /api/dostk/stkinfo";
    let mut first = Reply::ok(
        endpoint,
        json!({"return_code":0,"list":[{"code":"000001","name":"다른종목"}]}),
    );
    first.contains = &["api-id: ka10099", r#""mrkt_tp":"0""#];
    first.headers = "cont-yn: Y\r\nnext-key: second\r\n";
    let mut second = Reply::ok(
        endpoint,
        json!({"return_code":0,"list":[{"code":"064400","name":"LG CNS"}]}),
    );
    second.contains = &["api-id: ka10099", "next-key: second", "cont-yn: Y"];
    let mut script = vec![
        Reply::ok(
            "POST /oauth2/token",
            json!({"return_code":0,"token":"token","expires_dt":"20990101000000"}),
        ),
        Reply::ok(
            "POST /api/dostk/acnt",
            json!({"return_code":0,"acctNo":"0012345678"}),
        ),
        first,
        second,
    ];
    for _ in 0..13 {
        script.push(Reply::ok(endpoint, json!({"return_code":0,"list":[]})));
    }
    let (base, peer) = server(script);
    let broker = adapter(base)?;
    assert_eq!(broker.resolve_symbol("064400").await?, "064400");
    assert_eq!(broker.resolve_symbol("엘지씨엔에스").await?, "064400");
    assert_eq!(broker.resolve_symbol("다른종목").await?, "000001");
    peer.join().unwrap();
    Ok(())
}

#[tokio::test]
async fn domestic_snapshot_follows_continuation_and_checks_the_order_account() -> Result<()> {
    let token = Reply::ok(
        "POST /oauth2/token",
        json!({"return_code":0,"token":"token","expires_dt":"20990101000000"}),
    );
    let endpoint = "POST /api/dostk/acnt";
    let mut account = Reply::ok(endpoint, json!({"return_code":0,"acctNo":"0012345678"}));
    account.contains = &["api-id: ka00001"];
    let mut first = Reply::ok(
        endpoint,
        json!({"return_code":0,"prsm_dpst_aset_amt":"0001000","acnt_evlt_remn_indv_tot":[]}),
    );
    first.headers = "cont-yn: Y\r\nnext-key: second\r\n";
    let mut second = Reply::ok(
        endpoint,
        json!({"return_code":0,"acnt_evlt_remn_indv_tot":[{"stk_cd":"A005930","rmnd_qty":"0005","trde_able_qty":"0004","pur_pric":"00090"},{"stk_cd":"A005930","rmnd_qty":"0002","trde_able_qty":"0002","pur_pric":"00100"}]}),
    );
    second.contains = &["api-id: kt00018", "next-key: second", "cont-yn: Y"];
    let mut open = Reply::ok(
        endpoint,
        json!({"return_code":0,"oso":[{"acnt_no":"0012345678","stk_cd":"005930","ord_no":"000014","oso_qty":"1"}]}),
    );
    open.contains = &["api-id: ka10075", "\"stex_tp\":\"0\""];
    let mut post = Reply::ok(
        "POST /api/dostk/ordr",
        json!({"return_code":0,"ord_no":"00024"}),
    );
    post.contains = &[
        "api-id: kt10000",
        r#""ord_qty":"4""#,
        r#""trde_tp":"3""#,
        r#""dmst_stex_tp":"KRX""#,
    ];
    let detail = Reply::ok(
        endpoint,
        json!({"return_code":0,"acnt_ord_cntr_prst_array":[{"ord_no":"0000024","stk_cd":"A005930","dmst_stex_tp":"KRX","trde_tp":"시장가","ord_qty":"0004","acpt_tp":"접수","cntr_no":"09","cntr_qty":"4","cntr_uv":"70000"}]}),
    );
    let mut tick = Reply::ok(
        "POST /api/dostk/chart",
        json!({"return_code":0,"stk_cd":"005930","stk_tic_chart_qry":[{"cur_prc":"-101","cntr_tm":"20261208100000"}]}),
    );
    tick.contains = &["api-id: ka10079", r#""tic_scope":"1""#];
    let (base, peer) = server(vec![
        token, account, first, second, open, tick, post, detail,
    ]);
    let broker = adapter(base)?;
    broker.account_identity().await?;
    let s = broker.snapshot("005930").await?;
    assert_eq!(s.holding, 7);
    assert_eq!(s.acquisition_cost, Some(650.into()));
    let trade = broker.last_trade("005930").await?;
    assert_eq!(trade.price, 101);
    assert_eq!(trade.traded_at, from_kst("20261208100000")?);
    assert_eq!(s.available, Some(6.into()));
    assert_eq!(
        s.open_orders[0].broker_order_id,
        format!("{}-005930-000014", kst_day())
    );
    assert!(broker.cancel("000014").await.is_err());
    let order: OrderIntent = serde_json::from_value(
        json!({"client_order_id":"test","kind":"MARKET","side":"BUY","symbol":"005930","currency":"KRW","quantity":"4","limit_price":null}),
    )?;
    let SubmitOutcome::Accepted(id) = broker.submit(&order).await? else {
        panic!("market order was not accepted")
    };
    assert_eq!(broker.fetch(&id).await?.status, Status::Filled);
    peer.join().unwrap();
    Ok(())
}

#[tokio::test]
async fn market_buy_rejects_suspended_stock_and_sizes_an_active_code() -> Result<()> {
    let now = Utc::now().with_timezone(&FixedOffset::east_opt(9 * 3600).unwrap());
    let info = |state| {
        let mut reply = Reply::ok(
            "POST /api/dostk/stkinfo",
            json!({"return_code":0,"code":"000660","state":state}),
        );
        reply.contains = &["api-id: ka10100", r#""stk_cd":"000660""#];
        reply
    };
    let mut capacity = Reply::ok(
        "POST /api/dostk/acnt",
        json!({"return_code":0,"profa_100ord_alow_amt":"30500","profa_100ord_alowq":"3"}),
    );
    capacity.contains = &["api-id: kt00011", r#""stk_cd":"000660""#];
    let (base, peer) = server(vec![
        Reply::ok(
            "POST /oauth2/token",
            json!({"return_code":0,"token":"token","expires_dt":"20990101000000"}),
        ),
        Reply::ok(
            "POST /api/dostk/acnt",
            json!({"return_code":0,"acctNo":"0012345678"}),
        ),
        info("증거금100%|거래정지"),
        info("증거금20%|신용가능"),
        Reply::ok(
            "POST /api/dostk/mrkcond",
            json!({"return_code":0,"stk_cd":"000660","date":now.format("%Y%m%d").to_string(),
            "tm":now.format("%H%M%S").to_string(),"buy_1bid":"8900","sel_1bid":"9000","upl_pric":"10000"}),
        ),
        capacity,
    ]);
    let broker = adapter(base)?;
    let buy = OrderIntent {
        client_order_id: "buy".into(),
        side: Side::Buy,
        kind: Kind::Market,
        symbol: "000660".into(),
        currency: "KRW".into(),
        quantity: 1.into(),
        limit_price: None,
    };
    assert!(
        broker
            .terms(&buy, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("거래 가능한 종목")
    );
    let terms = broker.terms(&buy, None).await?;
    assert_eq!(terms.symbol, "000660");
    assert_eq!(terms.available_quantity, 3);
    peer.join().unwrap();
    Ok(())
}
