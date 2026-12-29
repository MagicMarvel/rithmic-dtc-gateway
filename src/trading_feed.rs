use std::{
    collections::{HashMap, HashSet},
    env,
    error::Error,
    fmt,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use rithmic_rs::{
    ConnectStrategy, FillHistoryRange, LoginConfig, ManualOrAutoEntry, OrderSide, OrderStatus, OrderType,
    RithmicAccount, RithmicCancelOrder, RithmicConfig, RithmicEnv, RithmicExitPosition,
    RithmicModifyOrder, RithmicOcoOrder, RithmicOcoOrderLeg, RithmicOrder, RithmicOrderPlant,
    RithmicPnlPlant, TimeInForce,
    rti::{ExchangeOrderNotification, RithmicOrderNotification, messages::RithmicMessage},
};
use tokio::sync::{RwLock, broadcast, mpsc};

use crate::{
    identity::synthetic_mac,
    market_gateway::{
        AccountBalance, CancelOrderRequest, ModifyOrderRequest, NewOrderRequest, TradeAccount,
        PositionAction, ProtectPosition, TradingCommand, TradingDataClient, TradingEvent,
        TradingFill, TradingOrder, TradingPosition,
    },
};

#[derive(Debug)]
pub struct TradingError(String);

impl fmt::Display for TradingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for TradingError {}

pub struct RithmicTradingFeed {
    commands: mpsc::Sender<TradingCommand>,
    events: broadcast::Sender<TradingEvent>,
    order_ready: Arc<AtomicBool>,
    pnl_ready: Arc<AtomicBool>,
}

impl RithmicTradingFeed {
    pub async fn connect_from_env() -> Result<Self, TradingError> {
        require_trading_enabled()?;
        let environment = env::var("RITHMIC_ENV").unwrap_or_else(|_| "demo".to_owned());
        let environment = RithmicEnv::from_str(environment.trim())
            .map_err(|error| TradingError(format!("Rithmic environment invalid: {error}")))?;
        let config = RithmicConfig::from_env(environment).map_err(|error| {
            TradingError(format!("Rithmic trading configuration failed: {error}"))
        })?;
        let account = RithmicAccount::from_env(environment).ok().filter(|acc| {
            !acc.account_id.trim().is_empty()
                && !acc.fcm_id.trim().is_empty()
                && !acc.ib_id.trim().is_empty()
        });
        Self::connect(config, account).await
    }

    pub async fn connect(
        config: RithmicConfig,
        account: Option<RithmicAccount>,
    ) -> Result<Self, TradingError> {
        let order_session = establish_order_session(&config, account.as_ref()).await?;
        let discovered_accounts = order_session.accounts();
        let pnl_session = match establish_pnl_session(&config, &discovered_accounts).await {
            Ok(session) => session,
            Err(error) => {
                let _ = order_session.shutdown().await;
                return Err(error);
            }
        };
        let max_quantity = env::var("RITHMIC_MAX_ORDER_QUANTITY")
            .ok()
            .and_then(|value| value.parse::<i32>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(1);
        let allow_market_orders = market_exits_enabled();
        let safety_cancel_secs = env::var("RITHMIC_ORDER_SAFETY_CANCEL_SECS")
            .ok()
            .and_then(|value| value.parse::<i32>().ok())
            .filter(|value| *value > 0);
        let (commands, mut command_rx) = mpsc::channel(64);
        let (events, _) = broadcast::channel(4096);
        let order_ready = Arc::new(AtomicBool::new(true));
        let pnl_ready = Arc::new(AtomicBool::new(true));
        let event_tx = events.clone();
        let positions = Arc::new(RwLock::new(PositionBook::default()));
        let balances = Arc::new(RwLock::new(HashMap::<String, AccountBalance>::new()));
        let pnl_accounts = Arc::new(RwLock::new(discovered_accounts));
        let positions_for_orders = Arc::clone(&positions);
        let balances_for_orders = Arc::clone(&balances);
        let pnl_accounts_for_orders = Arc::clone(&pnl_accounts);
        let account_filter_for_task = account.clone();
        let order_ready_for_task = Arc::clone(&order_ready);
        let config = Arc::new(config);
        let order_config = Arc::clone(&config);
        tokio::spawn(async move {
            let mut orders = HashMap::<String, TradingOrder>::new();
            let mut used_client_order_ids = HashSet::<String>::new();
            let mut symbol_ticks = HashMap::<String, f64>::new();
            let mut pending_actions = HashMap::new();
            let mut session = Some(order_session);
            let mut backoff = Duration::from_millis(500);
            loop {
                let mut active = session.take().expect("order session must be connected");
                *pnl_accounts_for_orders.write().await = active.accounts();
                order_ready_for_task.store(true, Ordering::Release);
                let disconnect_reason = loop {
                    tokio::select! {
                        command = command_rx.recv() => {
                            let Some(command) = command else {
                                let _ = active.shutdown().await;
                                order_ready_for_task.store(false, Ordering::Release);
                                return;
                            };
                            handle_command(
                                command,
                                &active.handles,
                                &mut orders,
                                &mut used_client_order_ids,
                                &mut symbol_ticks,
                                &mut pending_actions,
                                &positions_for_orders,
                                &balances_for_orders,
                                max_quantity,
                                allow_market_orders,
                                safety_cancel_secs,
                            ).await;
                        }
                        update = active.updates.recv() => {
                            match update {
                                Some((account_id, Ok(response))) => {
                                    if let Some(reason) = apply_order_response(
                                        response,
                                        &account_id,
                                        &mut orders,
                                        &mut used_client_order_ids,
                                        &event_tx,
                                    ) {
                                        break reason;
                                    }
                                }
                                Some((_, Err(reason))) => break reason,
                                None => break "Rithmic Order Plant stream closed".to_owned(),
                            }
                        }
                    }
                };
                order_ready_for_task.store(false, Ordering::Release);
                let _ = event_tx.send(TradingEvent::Error(format!(
                    "{disconnect_reason}; rejecting order requests while reconnecting"
                )));
                active.abort_and_shutdown().await;
                // Preserve evidence across reconnects, including partial OCO acknowledgments.
                for ((account, symbol, exchange), action) in &mut pending_actions {
                    if let PendingPositionAction::Protect { tags } = action {
                        tags.retain(|tag| !orders.values().any(|order| {
                            order.account_id == *account && order.symbol == *symbol
                                && order.exchange == *exchange && order.client_order_id == *tag
                        }));
                    }
                }
                orders.clear();
                while let Ok(command) = command_rx.try_recv() {
                    reject_command(command, "Rithmic Order Plant is reconnecting");
                }
                loop {
                    match establish_order_session(&order_config, account_filter_for_task.as_ref()).await {
                        Ok(connected) => {
                            session = Some(connected);
                            backoff = Duration::from_millis(500);
                            eprintln!("[Trading] Rithmic Order Plant reconnected");
                            break;
                        }
                        Err(error) => {
                            let _ = event_tx.send(TradingEvent::Error(format!(
                                "Rithmic Order Plant reconnect failed: {error}"
                            )));
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_secs(60));
                        }
                    }
                }
            }
        });
        let pnl_event_tx = events.clone();
        let pnl_ready_for_task = Arc::clone(&pnl_ready);
        let pnl_config = Arc::clone(&config);
        tokio::spawn(async move {
            let mut session = Some(pnl_session);
            let mut backoff = Duration::from_millis(500);
            loop {
                let mut active = session.take().expect("PnL session must be connected");
                pnl_ready_for_task.store(true, Ordering::Release);
                let disconnect_reason = loop {
                    match active.updates.recv().await {
                        Some((account, Ok(response))) => {
                            if let Some(reason) = apply_pnl_response(
                                response,
                                &account,
                                &positions,
                                &balances,
                                &pnl_event_tx,
                            )
                            .await
                            {
                                break reason;
                            }
                        }
                        Some((_, Err(reason))) => break reason,
                        None => break "Rithmic PnL Plant stream closed".to_owned(),
                    }
                };
                pnl_ready_for_task.store(false, Ordering::Release);
                let _ = pnl_event_tx.send(TradingEvent::Error(format!(
                    "{disconnect_reason}; PnL snapshots unavailable while reconnecting"
                )));
                active.abort_and_shutdown().await;
                positions.write().await.open.clear();
                balances.write().await.clear();
                loop {
                    let accounts_snapshot = pnl_accounts.read().await.clone();
                    match establish_pnl_session(&pnl_config, &accounts_snapshot).await {
                        Ok(connected) => {
                            session = Some(connected);
                            backoff = Duration::from_millis(500);
                            eprintln!("[Trading] Rithmic PnL Plant reconnected");
                            break;
                        }
                        Err(error) => {
                            let _ = pnl_event_tx.send(TradingEvent::Error(format!(
                                "Rithmic PnL Plant reconnect failed: {error}"
                            )));
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_secs(60));
                        }
                    }
                }
            }
        });
        Ok(Self {
            commands,
            events,
            order_ready,
            pnl_ready,
        })
    }

    pub fn client(&self) -> TradingDataClient {
        let upstream_commands = self.commands.clone();
        let order_ready = Arc::clone(&self.order_ready);
        let pnl_ready = Arc::clone(&self.pnl_ready);
        let (commands, mut command_rx) = mpsc::channel(32);
        tokio::spawn(async move {
            while let Some(command) = command_rx.recv().await {
                let ready = match &command {
                    TradingCommand::Positions(_) | TradingCommand::Balances(_) => {
                        pnl_ready.load(Ordering::Acquire)
                    }
                    TradingCommand::Protect(..) | TradingCommand::PairProtection(..) | TradingCommand::PrepareExit(..) | TradingCommand::Exit(..) => {
                        pnl_ready.load(Ordering::Acquire) && order_ready.load(Ordering::Acquire)
                    }
                    _ => order_ready.load(Ordering::Acquire),
                };
                if !ready {
                    reject_command(command, "Rithmic trading service is reconnecting");
                    continue;
                }
                if let Err(error) = upstream_commands.send(command).await {
                    reject_command(error.0, "Rithmic trading worker stopped");
                    break;
                }
            }
        });
        let mut subscription = self.events.subscribe();
        let (events, event_rx) = mpsc::channel(1024);
        tokio::spawn(async move {
            loop {
                match subscription.recv().await {
                    Ok(event) => {
                        if events.send(event).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(count)) => {
                        if events
                            .send(TradingEvent::Error(format!(
                                "missed {count} trading events"
                            )))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        TradingDataClient::new(commands, event_rx)
    }
}

async fn connect_order_plant(config: &RithmicConfig) -> Result<RithmicOrderPlant, TradingError> {
    let mut delay = Duration::from_millis(500);
    let mut last_error = None;
    for _ in 0..5 {
        match RithmicOrderPlant::connect(config, ConnectStrategy::Simple).await {
            Ok(plant) => return Ok(plant),
            Err(error) => last_error = Some(error),
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(4));
    }
    Err(TradingError(format!(
        "Rithmic Order Plant connection failed after 5 attempts: {}",
        last_error.expect("at least one connection attempt")
    )))
}

async fn connect_pnl_plant(config: &RithmicConfig) -> Result<RithmicPnlPlant, TradingError> {
    let mut delay = Duration::from_millis(500);
    let mut last_error = None;
    for _ in 0..5 {
        match RithmicPnlPlant::connect(config, ConnectStrategy::Simple).await {
            Ok(plant) => return Ok(plant),
            Err(error) => last_error = Some(error),
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(4));
    }
    Err(TradingError(format!(
        "Rithmic PnL Plant connection failed after 5 attempts: {}",
        last_error.expect("at least one connection attempt")
    )))
}

struct AccountOrderHandle {
    account: RithmicAccount,
    handle: Arc<rithmic_rs::RithmicOrderPlantHandle>,
}

struct OrderSession {
    plant: RithmicOrderPlant,
    handles: HashMap<String, AccountOrderHandle>,
    account_order: Vec<RithmicAccount>,
    disconnect_handle: rithmic_rs::RithmicOrderPlantHandle,
    updates: mpsc::Receiver<(String, Result<rithmic_rs::RithmicResponse, String>)>,
}

impl OrderSession {
    fn accounts(&self) -> Vec<RithmicAccount> {
        self.account_order.clone()
    }

    async fn shutdown(self) {
        let _ = self.disconnect_handle.disconnect().await;
        let _ = self.plant.await_shutdown().await;
    }

    async fn abort_and_shutdown(self) {
        self.disconnect_handle.abort();
        let _ = self.plant.await_shutdown().await;
    }
}

struct PnlSession {
    plant: RithmicPnlPlant,
    disconnect_handle: rithmic_rs::RithmicPnlPlantHandle,
    updates: mpsc::Receiver<(RithmicAccount, Result<rithmic_rs::RithmicResponse, String>)>,
}

impl PnlSession {
    async fn abort_and_shutdown(self) {
        self.disconnect_handle.abort();
        let _ = self.plant.await_shutdown().await;
    }
}

fn spawn_stream_forwarder<T: Clone + Send + 'static>(
    tag: T,
    stream_name: &'static str,
    mut rx: rithmic_rs::SubscriptionFilter,
    tx: mpsc::Sender<(T, Result<rithmic_rs::RithmicResponse, String>)>,
) {
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(response) => {
                    if tx.send((tag.clone(), Ok(response))).await.is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(count)) => {
                    let _ = tx
                        .send((
                            tag.clone(),
                            Err(format!("{stream_name} lagged by {count} messages")),
                        ))
                        .await;
                    break;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    let _ = tx
                        .send((tag.clone(), Err(format!("{stream_name} closed"))))
                        .await;
                    break;
                }
            }
        }
    });
}

fn collect_discovered_accounts(
    discovered: Vec<rithmic_rs::RithmicResponse>,
    filter: Option<&RithmicAccount>,
) -> Result<Vec<RithmicAccount>, TradingError> {
    let entries = discovered.iter().filter_map(|response| {
        if response.error.is_some() {
            return None;
        }
        match &response.message {
            RithmicMessage::ResponseAccountList(found) => Some((
                found.account_id.as_deref(),
                found.fcm_id.as_deref(),
                found.ib_id.as_deref(),
            )),
            _ => None,
        }
    });
    collect_account_entries(entries, filter)
}

fn collect_account_entries<'a>(
    entries: impl IntoIterator<Item = (Option<&'a str>, Option<&'a str>, Option<&'a str>)>,
    filter: Option<&RithmicAccount>,
) -> Result<Vec<RithmicAccount>, TradingError> {
    let mut accounts = Vec::new();
    let mut seen = HashSet::new();
    for (account_id, fcm_id, ib_id) in entries {
        let (Some(account_id), Some(fcm_id), Some(ib_id)) = (account_id, fcm_id, ib_id) else {
            continue;
        };
        if account_id.trim().is_empty() || fcm_id.trim().is_empty() || ib_id.trim().is_empty() {
            continue;
        }
        if let Some(target) = filter {
            if account_id != target.account_id
                || fcm_id != target.fcm_id
                || ib_id != target.ib_id
            {
                continue;
            }
        }
        if seen.insert(account_id.to_owned()) {
            accounts.push(RithmicAccount::new(fcm_id, ib_id, account_id));
        }
    }
    if accounts.is_empty() {
        return Err(match filter {
            Some(target) => TradingError(format!(
                "configured account {} / {} / {} is not available to this login",
                target.account_id, target.fcm_id, target.ib_id
            )),
            None => TradingError("no trading accounts available to this login".to_owned()),
        });
    }
    Ok(accounts)
}

async fn establish_order_session(
    config: &RithmicConfig,
    filter: Option<&RithmicAccount>,
) -> Result<OrderSession, TradingError> {
    let plant = connect_order_plant(config).await?;
    let bootstrap = filter
        .cloned()
        .unwrap_or_else(|| RithmicAccount::new("", "", ""));
    let bootstrap_handle = plant.get_handle(&bootstrap);
    let setup = async {
        let mut login = LoginConfig::default();
        login.mac_addr = Some(vec![synthetic_mac()]);
        bootstrap_handle
            .login_with_config(login)
            .await
            .map_err(|error| TradingError(format!("Rithmic Order Plant login failed: {error}")))?;
        let discovered = bootstrap_handle.get_account_list().await.map_err(|error| {
            TradingError(format!("Rithmic account discovery failed: {error}"))
        })?;
        let account_order = collect_discovered_accounts(discovered, filter)?;
        if let Err(error) = bootstrap_handle.trade_route_for("CME").await {
            eprintln!("[Trading] CME trade route note: {error}");
        }
        let (tx, updates) = mpsc::channel(2048);
        let mut handles = HashMap::with_capacity(account_order.len());
        for account in &account_order {
            let handle = plant.get_handle(account);
            let rx = handle.subscription_receiver.resubscribe();
            checked_response(
                handle.subscribe_order_updates().await,
                "order update subscription",
            )?;
            checked_response(handle.show_orders().await, "open-order snapshot")?;
            spawn_stream_forwarder(
                account.account_id.clone(),
                "Rithmic Order Plant stream",
                rx,
                tx.clone(),
            );
            handles.insert(
                account.account_id.clone(),
                AccountOrderHandle {
                    account: account.clone(),
                    handle: Arc::new(handle),
                },
            );
        }
        Ok((handles, account_order, updates))
    }
    .await;
    match setup {
        Ok((handles, account_order, updates)) => Ok(OrderSession {
            plant,
            handles,
            account_order,
            disconnect_handle: bootstrap_handle,
            updates,
        }),
        Err(error) => {
            let _ = bootstrap_handle.disconnect().await;
            let _ = plant.await_shutdown().await;
            Err(error)
        }
    }
}

async fn establish_pnl_session(
    config: &RithmicConfig,
    accounts: &[RithmicAccount],
) -> Result<PnlSession, TradingError> {
    let first = accounts
        .first()
        .ok_or_else(|| TradingError("no trading accounts for PnL session".to_owned()))?;
    let plant = connect_pnl_plant(config).await?;
    let disconnect_handle = plant.get_handle(first);
    let setup = async {
        let mut login = LoginConfig::default();
        login.mac_addr = Some(vec![synthetic_mac()]);
        disconnect_handle
            .login_with_config(login)
            .await
            .map_err(|error| TradingError(format!("Rithmic PnL Plant login failed: {error}")))?;
        let (tx, updates) = mpsc::channel(2048);
        for account in accounts {
            let handle = plant.get_handle(account);
            let rx = handle.subscription_receiver.resubscribe();
            checked_response(
                handle.subscribe_pnl_updates().await,
                "PnL update subscription",
            )?;
            checked_response(
                handle.get_pnl_position_snapshot().await,
                "PnL position snapshot",
            )?;
            spawn_stream_forwarder(account.clone(), "Rithmic PnL Plant stream", rx, tx.clone());
        }
        Ok(updates)
    }
    .await;
    match setup {
        Ok(updates) => Ok(PnlSession {
            plant,
            disconnect_handle,
            updates,
        }),
        Err(error) => {
            let _ = disconnect_handle.disconnect().await;
            let _ = plant.await_shutdown().await;
            Err(error)
        }
    }
}

fn trading_connection_loss(response: &rithmic_rs::RithmicResponse) -> Option<String> {
    if is_trading_connection_loss(&response.message, response.error.as_ref()) {
        Some(format!("Rithmic connection lost ({:?})", response.message))
    } else {
        None
    }
}

fn is_trading_connection_loss(
    message: &RithmicMessage,
    error: Option<&rithmic_rs::RithmicError>,
) -> bool {
    let message_is_loss = matches!(
        message,
        RithmicMessage::HeartbeatTimeout
            | RithmicMessage::ForcedLogout(_)
            | RithmicMessage::ConnectionError
    );
    let request_heartbeat_rejection = matches!(
        (message, error),
        (
            RithmicMessage::HeartbeatTimeout,
            Some(rithmic_rs::RithmicError::RequestRejected(_))
        )
    );
    (message_is_loss && !request_heartbeat_rejection)
        || error.is_some_and(rithmic_rs::RithmicError::is_connection_issue)
}

fn apply_order_response(
    response: rithmic_rs::RithmicResponse,
    default_account_id: &str,
    orders: &mut HashMap<String, TradingOrder>,
    used_client_order_ids: &mut HashSet<String>,
    events: &broadcast::Sender<TradingEvent>,
) -> Option<String> {
    if let Some(reason) = trading_connection_loss(&response) {
        return Some(reason);
    }
    if let Some(error) = response.error {
        let _ = events.send(TradingEvent::Error(error.to_string()));
        return None;
    }
    let mut order = match response.message {
        RithmicMessage::RithmicOrderNotification(notification) => {
            eprintln!(
                "[Trading] Rithmic order basket={:?} notify={:?} status={:?} price={:?} filled={:?} remaining={:?} completion={:?}",
                notification.basket_id,
                notification.notify_type,
                notification.status,
                notification.price,
                notification.total_fill_size,
                notification.total_unfilled_size,
                notification.completion_reason,
            );
            map_rithmic_order(notification)
        }
        RithmicMessage::ExchangeOrderNotification(notification) => {
            eprintln!(
                "[Trading] Exchange order basket={:?} notify={:?} status={:?} price={:?} fill={:?} total_fill={:?} remaining={:?}",
                notification.basket_id,
                notification.notify_type,
                notification.status,
                notification.price,
                notification.fill_size,
                notification.total_fill_size,
                notification.total_unfilled_size,
            );
            map_exchange_order(notification)
        }
        _ => None,
    };
    if let Some(order) = order.as_mut() {
        if order.account_id.is_empty() && !default_account_id.is_empty() {
            order.account_id = default_account_id.to_owned();
        }
    }
    if let Some(order) = order {
        apply_mapped_order(order, orders, used_client_order_ids, events);
    }
    None
}

fn apply_mapped_order(
    mut order: TradingOrder,
    orders: &mut HashMap<String, TradingOrder>,
    used_client_order_ids: &mut HashSet<String>,
    events: &broadcast::Sender<TradingEvent>,
) {
    if !order.client_order_id.is_empty() {
        used_client_order_ids.insert(order.client_order_id.clone());
    }
    if !order.server_order_id.is_empty() {
        if let Some(existing) = orders.get(&order.server_order_id) {
            merge_order(existing, &mut order);
            // A delayed open snapshot must not resurrect a completed basket.
            if is_terminal(existing.order_status) && !is_terminal(order.order_status) {
                return;
            }
        }
        // Retain terminal status for subsequent cancel/replace rejections.
        // Open-order snapshots below still exclude terminal orders.
        orders.insert(order.server_order_id.clone(), order.clone());
    }
    if order.is_snapshot {
        if is_terminal(order.order_status) {
            return;
        }
        order.update_reason = 3;
    }
    let _ = events.send(TradingEvent::Order(order));
}

async fn apply_pnl_response(
    response: rithmic_rs::RithmicResponse,
    account: &RithmicAccount,
    positions: &Arc<RwLock<PositionBook>>,
    balances: &Arc<RwLock<HashMap<String, AccountBalance>>>,
    events: &broadcast::Sender<TradingEvent>,
) -> Option<String> {
    if let Some(reason) = trading_connection_loss(&response) {
        return Some(reason);
    }
    if let Some(error) = response.error {
        let _ = events.send(TradingEvent::Error(error.to_string()));
        return None;
    }
    match response.message {
        RithmicMessage::InstrumentPnLPositionUpdate(update) => {
            if let Some(mut position) = map_position(update) {
                if position.account_id.is_empty() {
                    position.account_id = account.account_id.clone();
                }
                positions.write().await.update(&position);
                let _ = events.send(TradingEvent::Position(position));
            }
        }
        RithmicMessage::AccountPnLPositionUpdate(update) => {
            let value = map_balance(update, account);
            balances
                .write()
                .await
                .insert(value.account_id.clone(), value.clone());
            let _ = events.send(TradingEvent::Balance(value));
        }
        _ => {}
    }
    None
}

fn require_trading_enabled() -> Result<(), TradingError> {
    if !env_flag("RITHMIC_ENABLE_TRADING") {
        return Err(TradingError(
            "trading is disabled; set RITHMIC_ENABLE_TRADING=true".to_owned(),
        ));
    }
    Ok(())
}

fn env_flag(name: &str) -> bool {
    env::var(name).is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes"
        )
    })
}

pub(crate) fn market_exits_enabled() -> bool {
    env_flag("RITHMIC_ALLOW_MARKET_ORDERS")
}

fn checked_response<T>(
    response: Result<T, rithmic_rs::RithmicError>,
    action: &str,
) -> Result<T, TradingError>
where
    T: ResponseError,
{
    let response =
        response.map_err(|error| TradingError(format!("Rithmic {action} failed: {error}")))?;
    if let Some(error) = response.response_error() {
        return Err(TradingError(format!("Rithmic {action} rejected: {error}")));
    }
    Ok(response)
}

trait ResponseError {
    fn response_error(&self) -> Option<&rithmic_rs::RithmicError>;
}

impl ResponseError for rithmic_rs::RithmicResponse {
    fn response_error(&self) -> Option<&rithmic_rs::RithmicError> {
        self.error.as_ref()
    }
}

// Isolate the query from the working-order cache. ShowOrders has no end marker.
async fn broker_orders(
    handle: &rithmic_rs::RithmicOrderPlantHandle, account: &str, basket: &str,
) -> Result<Vec<TradingOrder>, String> {
    let mut stream = handle.subscription_receiver.resubscribe();
    checked_response(handle.show_orders().await, "open orders").map_err(|e| e.to_string())?;
    // History replays old submissions through the shared live subscription.
    // Filter by basket locally and never request history on this session.
    let mut replies = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while replies.len() < 10000 {
        match tokio::time::timeout_at(deadline, stream.recv()).await {
            Ok(Ok(reply)) => replies.push(reply),
            Ok(Err(error)) => return Err(error.to_string()),
            Err(_) => break,
        }
    }
    if replies.len() >= 10000 {
        return Err("Order stream too busy for a reliable snapshot".into());
    }
    let mut rows = Vec::new();
    for reply in replies {
        if let Some(error) = reply.error {
            return Err(error.to_string());
        }
        let order = match reply.message {
            RithmicMessage::RithmicOrderNotification(n) => {
                let detail = format!("status={:?} completion={:?} notify={:?} time={:?}",
                    n.status, n.completion_reason, n.notify_type, n.ssboe);
                map_rithmic_order(n).map(|mut row| { row.info_text = detail; row })
            }
            RithmicMessage::ExchangeOrderNotification(n) => {
                let detail = format!("status={:?} notify={:?} time={:?}", n.status, n.notify_type, n.ssboe);
                map_exchange_order(n).map(|mut row| { row.info_text = detail; row })
            }
            _ => None,
        };
        if let Some(order) = order {
            if order.account_id == account && (basket.is_empty() || order.server_order_id == basket) {
                rows.push(order);
            }
        }
    }
    Ok(rows)
}

async fn fill_history(
    handle: &rithmic_rs::RithmicOrderPlantHandle, account: &str, start: i64,
) -> Result<Vec<TradingFill>, String> {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| error.to_string())?.as_secs();
    let finish = i32::try_from(now).map_err(|error| error.to_string())?;
    let start = i32::try_from(start).map_err(|error| error.to_string())?;
    let replies = handle.show_fill_history(FillHistoryRange::ssboe(start, finish), None)
        .await.map_err(|error| error.to_string())?;
    let mut fills = Vec::new();
    for response in replies {
        if let Some(error) = response.error {
            return Err(error.to_string());
        }
        if let RithmicMessage::ResponseShowFillHistory(reply) = response.message {
            if let Some(fill) = map_historical_fill(reply, account) {
                fills.push(fill);
            }
        }
    }
    fills.sort_by_key(|fill| fill.datetime_us);
    Ok(fills)
}

fn map_historical_fill(reply: rithmic_rs::rti::ResponseShowFillHistory, account: &str) -> Option<TradingFill> {
    if reply.account_id.as_deref().is_some_and(|id| !id.is_empty() && id != account) {
        return None;
    }
    let price = reply.fill_price.filter(|price| price.is_finite() && price.abs() < f64::MAX)?;
    let quantity = reply.fill_size.filter(|&quantity| quantity > 0)? as f64;
    let seconds = reply.ssboe.filter(|&seconds| seconds > 0)?;
    let side = match reply.transaction_type?.parse::<OrderSide>().ok()? {
        OrderSide::Buy => 1,
        OrderSide::Sell => 2,
        _ => return None,
    };
    Some(TradingFill {
        account: account.to_owned(),
        symbol: reply.symbol.filter(|symbol| !symbol.is_empty())?,
        exchange: reply.exchange.filter(|exchange| !exchange.is_empty())?,
        order_id: reply.basket_id.filter(|id| !id.is_empty())?,
        execution_id: reply.fill_id.filter(|id| !id.is_empty())?,
        side,
        price,
        quantity,
        datetime_us: i64::from(seconds) * 1_000_000 + i64::from(reply.usecs.unwrap_or(0)),
    })
}

fn reject_command(command: TradingCommand, reason: &str) {
    let reason = reason.to_owned();
    match command {
        TradingCommand::Accounts(response) => {
            let _ = response.send(Err(reason));
        }
        TradingCommand::OpenOrders(response) | TradingCommand::BrokerOrders(_, _, response) => {
            let _ = response.send(Err(reason));
        }
        TradingCommand::FillHistory(_, _, response) => {
            let _ = response.send(Err(reason));
        }
        TradingCommand::OrderState(_, response) => {
            let _ = response.send(Err(reason));
        }
        TradingCommand::Positions(response) => {
            let _ = response.send(Err(reason));
        }
        TradingCommand::Balances(response) => {
            let _ = response.send(Err(reason));
        }
        TradingCommand::PairProtection(_, _, _, response) => { let _ = response.send(Err(reason)); }
        TradingCommand::PrepareExit(_, response) => {
            let _ = response.send(Err(reason));
        }
        TradingCommand::Submit(_, response)
        | TradingCommand::Modify(_, response)
        | TradingCommand::Cancel(_, response)
        | TradingCommand::Protect(_, response)
        | TradingCommand::Exit(_, response) => {
            let _ = response.send(Err(reason));
        }
    }
}

async fn handle_command(
    command: TradingCommand,
    handles: &HashMap<String, AccountOrderHandle>,
    orders: &mut HashMap<String, TradingOrder>,
    used_client_order_ids: &mut HashSet<String>,
    symbol_ticks: &mut HashMap<String, f64>,
    pending_actions: &mut HashMap<(String, String, String), PendingPositionAction>,
    positions: &Arc<RwLock<PositionBook>>,
    balances: &Arc<RwLock<HashMap<String, AccountBalance>>>,
    max_quantity: i32,
    allow_market_orders: bool,
    safety_cancel_secs: Option<i32>,
) {
    match command {
        TradingCommand::Accounts(response) => {
            let mut accounts: Vec<TradeAccount> = handles
                .values()
                .map(|entry| TradeAccount {
                    account_id: entry.account.account_id.clone(),
                    currency: "USD".to_owned(),
                    trading_disabled: false,
                })
                .collect();
            accounts.sort_by(|left, right| left.account_id.cmp(&right.account_id));
            let _ = response.send(Ok(accounts));
        }
        TradingCommand::BrokerOrders(account, basket, response) => {
            if let Some(entry) = handles.get(&account) {
                let handle = Arc::clone(&entry.handle);
                tokio::spawn(async move {
                    let result = tokio::time::timeout(Duration::from_secs(12),
                        broker_orders(&handle, &account, &basket)).await
                        .unwrap_or_else(|_| Err("Broker query timed out".into()));
                    let _ = response.send(result);
                });
            } else {
                let _ = response.send(Err("Specify a connected account".into()));
            }
        }
        TradingCommand::OpenOrders(response) => {
            let _ = response.send(Ok(orders
                .values()
                .filter(|order| !is_terminal(order.order_status))
                .cloned()
                .collect()));
        }
        TradingCommand::OrderState(id, response) => {
            let _ = response.send(Ok(orders.get(&id).cloned()));
        }
        TradingCommand::FillHistory(account, start, response) => {
            let Some(entry) = handles.get(&account) else {
                let _ = response.send(Err("Unknown trading account".into()));
                return;
            };
            let handle = Arc::clone(&entry.handle);
            tokio::spawn(async move {
                let result = tokio::time::timeout(Duration::from_secs(8), fill_history(&handle, &account, start))
                    .await.unwrap_or_else(|_| Err("Rithmic fill history timed out".into()));
                let _ = response.send(result);
            });
        }
        TradingCommand::Positions(response) => {
            let _ = response.send(Ok(positions.read().await.open.values().cloned().collect()));
        }
        TradingCommand::Balances(response) => {
            let list: Vec<AccountBalance> = balances.read().await.values().cloned().collect();
            let result = if list.is_empty() {
                Err("Rithmic has not published an account balance yet".to_owned())
            } else {
                Ok(list)
            };
            let _ = response.send(result);
        }
        TradingCommand::Submit(request, response) => {
            let result = match handles.get(&request.account_id) {
                Some(entry) => {
                    submit_order(
                        &entry.handle,
                        &entry.account,
                        request,
                        max_quantity,
                        allow_market_orders,
                        safety_cancel_secs,
                        used_client_order_ids,
                        symbol_ticks,
                    )
                    .await
                }
                None => Err(format!("unknown trade account {}", request.account_id)),
            };
            let _ = response.send(result);
        }
        TradingCommand::Modify(request, response) => {
            let result = match handles.get(&request.account_id) {
                Some(entry) => {
                    modify_order(
                        &entry.handle,
                        &entry.account,
                        orders,
                        symbol_ticks,
                        request,
                        max_quantity,
                    )
                    .await
                }
                None => Err(format!("unknown trade account {}", request.account_id)),
            };
            let _ = response.send(result);
        }
        TradingCommand::Cancel(request, response) => {
            let result = match handles.get(&request.account_id) {
                Some(entry) => cancel_order(&entry.handle, &entry.account, orders, request).await,
                None => Err(format!("unknown trade account {}", request.account_id)),
            };
            let _ = response.send(result);
        }
        TradingCommand::PairProtection(request, id, first, response) => {
            let result = async {
                let position = &request.position;
                let entry = handles.get(&position.account).ok_or("Unknown trade account")?;
                check_position_state(position, orders, positions, pending_actions).await?;
                let original = orders.get(&id).ok_or("Original protection not found; check broker orders")?;
                validate_pair(&request, original, max_quantity)?;
                if orders.values().any(|o| o.server_order_id != id && blocks_protection(o, position)
                    && !is_terminal(o.order_status)) {
                    return Err("Other working orders prevent OCO conversion".to_owned());
                }
                if first {
                    // Fail locally before canceling if either leg cannot be built.
                    let _ = build_protection_oco(position, validate_quantity(position.quantity.abs(), max_quantity)?,
                        request.take_profit.ok_or("Missing TP")?, request.stop_loss.ok_or("Missing SL")?, safety_cancel_secs)?;
                    if response.is_closed() || original.order_status != 4
                        || original.remaining_quantity != position.quantity.abs() {
                        return Err("Original protection is not working".to_owned());
                    }
                    cancel_order(&entry.handle, &entry.account, orders, CancelOrderRequest {
                        account_id: position.account.clone(),
                        server_order_id: id,
                        client_order_id: original.client_order_id.clone(),
                    }).await.map_err(|e| format!("Check original protection: {e}"))?;
                    return Ok(false);
                }
                match original.order_status {
                    4 | 6 => Ok(false),
                    8 if matches!(original.update_reason, 3 | 6) => {
                        protect_position(request, handles, orders, positions, pending_actions,
                            max_quantity, safety_cancel_secs).await
                            .map_err(|e| format!("Original canceled; verify broker protection now: {e}"))?;
                        Ok(true)
                    }
                    _ => Err("Original order changed or filled; verify position and protection".into()),
                }
            }.await;
            let _ = response.send(result);
        }
        TradingCommand::Protect(request, response) => {
            let result = protect_position(request, handles, orders, positions, pending_actions,
                max_quantity, safety_cancel_secs).await;
            let _ = response.send(result);
        }
        TradingCommand::PrepareExit(request, response) => {
            let result = if !allow_market_orders {
                Err("Market orders are disabled in the gateway".into())
            } else if !handles.contains_key(&request.account) {
                Err("Unknown trade account".into())
            } else {
                check_position_state(&request, orders, positions, pending_actions).await.map(|()| {
                    orders.values()
                        .filter(|order| order_matches_position(order, &request) && !is_terminal(order.order_status))
                        .cloned().collect()
                })
            };
            let _ = response.send(result);
        }
        TradingCommand::Exit(request, response) => {
            let result = exit_position(request, handles, orders, positions, pending_actions,
                allow_market_orders).await;
            let _ = response.send(result);
        }
    }
}

type ContractKey = (String, String, String);

#[derive(Default)]
struct PositionBook {
    open: HashMap<ContractKey, TradingPosition>,
    changes: HashMap<ContractKey, tokio::sync::watch::Sender<f64>>,
}

impl PositionBook {
    fn update(&mut self, position: &TradingPosition) {
        let key = (position.account_id.clone(), position.symbol.clone(), position.exchange.clone());
        if let Some(sender) = self.changes.get(&key) {
            sender.send_if_modified(|quantity| {
                let changed = *quantity != position.quantity;
                *quantity = position.quantity;
                changed
            });
        }
        if position.quantity == 0.0 {
            self.open.remove(&key);
        } else {
            self.open.insert(key, position.clone());
        }
    }
}

enum PendingPositionAction {
    Protect { tags: Vec<String> },
    Exit { changes: tokio::sync::watch::Receiver<f64> },
}

fn position_action_key(position: &PositionAction) -> (String, String, String) {
    (position.account.clone(), position.symbol.clone(), position.exchange.clone())
}

fn order_matches_position(order: &TradingOrder, position: &PositionAction) -> bool {
    order.account_id == position.account && order.symbol == position.symbol
        && order.exchange == position.exchange
}

async fn check_position_state(
    request: &PositionAction,
    orders: &HashMap<String, TradingOrder>,
    positions: &RwLock<PositionBook>,
    pending: &mut HashMap<(String, String, String), PendingPositionAction>,
) -> Result<(), String> {
    let quantity = positions.read().await.open.values().find(|position| {
        position.account_id == request.account && position.symbol == request.symbol
            && position.exchange == request.exchange
    }).map_or(0.0, |position| position.quantity);
    let key = position_action_key(request);
    if let Some(action) = pending.get(&key) {
        let observed = match action {
            PendingPositionAction::Protect { tags } => {
                // The worker can receive another request before order notifications.
                tags.iter().all(|tag| orders.values().any(|order| {
                    order_matches_position(order, request) && order.client_order_id == *tag
                }))
            }
            PendingPositionAction::Exit { changes } => changes.has_changed().unwrap_or(false),
        };
        if !observed {
            return Err("A position action is still awaiting confirmation".into());
        }
        pending.remove(&key);
    }
    if quantity == 0.0 || quantity != request.quantity {
        return Err("Position changed before the request could be sent".into());
    }
    Ok(())
}

fn blocks_protection(order: &TradingOrder, position: &PositionAction) -> bool {
    let entry_side = if position.quantity > 0.0 { 1 } else { 2 };
    order_matches_position(order, position) && !is_terminal(order.order_status)
        && (order.buy_sell != entry_side || matches!(order.client_order_id.get(..3), Some("ATP" | "STP" | "ASL" | "SSL")))
}

fn require_no_working_orders(request: &PositionAction, orders: &HashMap<String, TradingOrder>) -> Result<(), String> {
    if orders.values().any(|order| order_matches_position(order, request) && !is_terminal(order.order_status)) {
        return Err("Working orders remain on this contract".into());
    }
    Ok(())
}

fn build_protection_oco(
    position: &PositionAction, quantity: i32, tp: f64, sl: f64, safety_cancel_secs: Option<i32>,
) -> Result<RithmicOcoOrder, String> {
    let long = position.quantity > 0.0;
    let leg = |tag: &str, kind| RithmicOcoOrderLeg::new()
        .symbol(&position.symbol).exchange(&position.exchange).quantity(quantity)
        .transaction_type(if long { OrderSide::Sell } else { OrderSide::Buy })
        .price_type(kind).duration(TimeInForce::Day)
        .manual_or_auto(ManualOrAutoEntry::Manual)
        .user_tag(format!("{tag}{}", position.client_id));
    let mut order = RithmicOcoOrder::new()
        .leg(leg("ATP", OrderType::Limit).price(tp))
        .leg(leg("ASL", OrderType::StopMarket).trigger_price(sl));
    if let Some(seconds) = safety_cancel_secs {
        order = order.cancel_after_secs(seconds);
    }
    order.build().map_err(|error| error.to_string())
}

fn validate_pair(request: &ProtectPosition, original: &TradingOrder, max_quantity: i32) -> Result<(), String> {
    let position = &request.position;
    validate_quantity(position.quantity.abs(), max_quantity)?;
    let tp = validate_price(request.take_profit.ok_or("Missing TP")?, "TP", request.tick_size)?;
    let sl = validate_price(request.stop_loss.ok_or("Missing SL")?, "SL", request.tick_size)?;
    let long = position.quantity > 0.0;
    let original_price = match (original.client_order_id.get(..3), original.order_type) {
        (Some("STP"), 2) => tp,
        (Some("SSL"), 3) => sl,
        _ => return Err("Expected a standalone protection order".into()),
    };
    if !order_matches_position(original, position) || original.buy_sell != (if long { 2 } else { 1 })
        || original.quantity != position.quantity.abs() || original.filled_quantity != 0.0
        || original.price1 != original_price || !request.reference.is_finite()
        || !(if long { sl < request.reference && request.reference < tp }
            else { tp < request.reference && request.reference < sl })
    {
        return Err("Protection or position changed; verify prices and quantity".into());
    }
    Ok(())
}

async fn protect_position(
    request: ProtectPosition,
    handles: &HashMap<String, AccountOrderHandle>,
    orders: &HashMap<String, TradingOrder>,
    positions: &RwLock<PositionBook>,
    pending: &mut HashMap<(String, String, String), PendingPositionAction>,
    max_quantity: i32,
    safety_cancel_secs: Option<i32>,
) -> Result<(), String> {
    let position = &request.position;
    let handle = &handles.get(&position.account).ok_or("Unknown trade account")?.handle;
    let quantity = validate_quantity(position.quantity.abs(), max_quantity)?;
    let tp = request.take_profit.map(|price| validate_price(price, "TP", request.tick_size)).transpose()?;
    let sl = request.stop_loss.map(|price| validate_price(price, "SL", request.tick_size)).transpose()?;
    let long = position.quantity > 0.0;
    if !request.reference.is_finite() || (tp.is_none() && sl.is_none())
        || tp.is_some_and(|tp| if long { tp <= request.reference } else { tp >= request.reference })
        || sl.is_some_and(|sl| if long { sl >= request.reference } else { sl <= request.reference })
    {
        return Err("Protection price must be on the closing side of the reference price".into());
    }
    check_position_state(position, orders, positions, pending).await?;
    if orders.values().any(|order| blocks_protection(order, position)) {
        return Err("Conflicting exit orders remain on this contract".into());
    }
    let key = position_action_key(position);
    let (tp, sl) = match (tp, sl) {
        (Some(tp), Some(sl)) => (tp, sl),
        (Some(price), None) | (None, Some(price)) => {
            let (tag, order_type) = if tp.is_some() { ("STP", 2) } else { ("SSL", 3) };
            let client_id = format!("{tag}{}", position.client_id);
            let mut order = build_new_order(NewOrderRequest {
                symbol: position.symbol.clone(),
                exchange: position.exchange.clone(),
                account_id: position.account.clone(),
                client_order_id: client_id.clone(),
                order_type,
                buy_sell: if long { 2 } else { 1 },
                price1: price, price2: 0.0, quantity: f64::from(quantity),
                time_in_force: 1, is_automated: false, tick_size: Some(request.tick_size),
            }, max_quantity, false)?;
            if let Some(seconds) = safety_cancel_secs {
                order = order.cancel_after_secs(seconds);
            }
            pending.insert(key.clone(), PendingPositionAction::Protect { tags: vec![client_id] });
            let result = tokio::time::timeout(Duration::from_secs(10), handle.place_order(order)).await;
            let responses = position_action_responses(result, pending, &key)?;
            if responses.iter().filter_map(|response| response.error.as_ref()).any(definitely_rejected) {
                pending.remove(&key);
            }
            return check_responses(&responses);
        }
        (None, None) => return Err("A protection price is required".into()),
    };
    let order = build_protection_oco(position, quantity, tp, sl, safety_cancel_secs)?;
    pending.insert(key.clone(), PendingPositionAction::Protect {
        tags: vec![format!("ATP{}", position.client_id), format!("ASL{}", position.client_id)],
    });
    let result = tokio::time::timeout(Duration::from_secs(10), handle.place_oco_order(order)).await;
    let responses = position_action_responses(result, pending, &key)?;
    let has_order = responses.iter().any(|response| matches!(&response.message,
        RithmicMessage::ResponseOcoOrder(reply) if !reply.basket_id.is_empty()));
    if !has_order && responses.iter().filter_map(|response| response.error.as_ref())
        .any(definitely_rejected)
    {
        pending.remove(&key);
    }
    check_responses(&responses)?;
    if !has_order {
        return Err("Rithmic did not return OCO order IDs; check the working orders before retrying".into());
    }
    Ok(())
}

async fn exit_position(
    position: PositionAction,
    handles: &HashMap<String, AccountOrderHandle>,
    orders: &HashMap<String, TradingOrder>,
    positions: &RwLock<PositionBook>,
    pending: &mut HashMap<(String, String, String), PendingPositionAction>,
    allow_market_orders: bool,
) -> Result<(), String> {
    let handle = &handles.get(&position.account).ok_or("Unknown trade account")?.handle;
    if !allow_market_orders {
        return Err("Market orders are disabled in the gateway".into());
    }
    check_position_state(&position, orders, positions, pending).await?;
    require_no_working_orders(&position, orders)?;
    let exit = RithmicExitPosition::new().symbol(&position.symbol).exchange(&position.exchange)
        .manual_or_auto(ManualOrAutoEntry::Manual).build().map_err(|error| error.to_string())?;
    let key = position_action_key(&position);
    let changes = {
        let mut book = positions.write().await;
        if book.open.get(&key).map(|p| p.quantity) != Some(position.quantity) {
            return Err("Position changed before exit".into());
        }
        let (sender, receiver) = tokio::sync::watch::channel(position.quantity);
        book.changes.insert(key.clone(), sender);
        receiver
    };
    pending.insert(key.clone(), PendingPositionAction::Exit { changes });
    let result = tokio::time::timeout(Duration::from_secs(10), handle.exit_position(exit)).await;
    let responses = position_action_responses(result, pending, &key)?;
    if responses.iter().filter_map(|response| response.error.as_ref()).any(definitely_rejected) {
        pending.remove(&key);
    }
    check_responses(&responses)
}

fn definitely_rejected(error: &rithmic_rs::RithmicError) -> bool {
    matches!(error, rithmic_rs::RithmicError::InvalidArgument(_)
        | rithmic_rs::RithmicError::NoTradeRoute { .. }
        | rithmic_rs::RithmicError::RequestRejected(_))
}

fn position_action_responses(
    result: Result<Result<Vec<rithmic_rs::RithmicResponse>, rithmic_rs::RithmicError>, tokio::time::error::Elapsed>,
    pending: &mut HashMap<(String, String, String), PendingPositionAction>,
    key: &(String, String, String),
) -> Result<Vec<rithmic_rs::RithmicResponse>, String> {
    match result {
        Ok(Ok(responses)) => Ok(responses),
        Ok(Err(error)) => {
            if definitely_rejected(&error) {
                pending.remove(key);
            }
            Err(error.to_string())
        }
        Err(_) => Err("Rithmic confirmation timed out. Check broker state before retrying.".into()),
    }
}

async fn submit_order(
    handle: &rithmic_rs::RithmicOrderPlantHandle,
    account: &RithmicAccount,
    request: NewOrderRequest,
    max_quantity: i32,
    allow_market_orders: bool,
    safety_cancel_secs: Option<i32>,
    used_client_order_ids: &mut HashSet<String>,
    symbol_ticks: &mut HashMap<String, f64>,
) -> Result<(), String> {
    validate_account(account, &request.account_id)?;
    if request.client_order_id.trim().is_empty() {
        return Err("ClientOrderID is required".to_owned());
    }
    if used_client_order_ids.contains(&request.client_order_id) {
        return Err("ClientOrderID was already used in this trading session".to_owned());
    }
    if let Some(tick) = request.tick_size.filter(|value| value.is_finite() && *value > 0.0) {
        symbol_ticks.insert(request.symbol.clone(), tick);
    }
    let client_order_id = request.client_order_id.clone();
    let mut order = build_new_order(request, max_quantity, allow_market_orders)?;
    if let Some(seconds) = safety_cancel_secs {
        order = order.cancel_after_secs(seconds);
    }
    let order = order.build().map_err(|error| error.to_string())?;
    let responses = handle
        .place_order(order)
        .await
        .map_err(|error| error.to_string())?;
    check_responses(&responses)?;
    used_client_order_ids.insert(client_order_id);
    Ok(())
}

fn build_new_order(
    request: NewOrderRequest,
    max_quantity: i32,
    allow_market_orders: bool,
) -> Result<RithmicOrder, String> {
    let quantity = validate_quantity(request.quantity, max_quantity)?;
    let order_type = dtc_order_type(request.order_type)?;
    if order_type == OrderType::Market && !allow_market_orders {
        return Err(
            "market orders are disabled; set RITHMIC_ALLOW_MARKET_ORDERS=true explicitly"
                .to_owned(),
        );
    }
    let tick_size = request
        .tick_size
        .filter(|value| value.is_finite() && *value > 0.0)
        .unwrap_or_else(|| tick_size_for_symbol(&request.symbol));
    let mut order = RithmicOrder::new()
        .symbol(request.symbol)
        .exchange(request.exchange)
        .quantity(quantity)
        .transaction_type(dtc_side(request.buy_sell)?)
        .price_type(order_type)
        .duration(dtc_tif(request.time_in_force)?)
        .manual_or_auto(if request.is_automated {
            ManualOrAutoEntry::Auto
        } else {
            ManualOrAutoEntry::Manual
        })
        .user_tag(request.client_order_id)
        .window_name("Sierra Chart DTC");
    match order_type {
        OrderType::Market => {}
        OrderType::Limit => {
            order = order.price(validate_price(request.price1, "Price1", tick_size)?)
        }
        OrderType::StopMarket => {
            order = order.trigger_price(validate_price(request.price1, "Price1", tick_size)?)
        }
        OrderType::StopLimit => {
            order = order
                .trigger_price(validate_price(request.price1, "Price1", tick_size)?)
                .price(validate_price(request.price2, "Price2", tick_size)?);
        }
        _ => return Err("unsupported DTC order type".to_owned()),
    }
    order.build().map_err(|error| error.to_string())
}

async fn modify_order(
    handle: &rithmic_rs::RithmicOrderPlantHandle,
    account: &RithmicAccount,
    orders: &mut HashMap<String, TradingOrder>,
    symbol_ticks: &HashMap<String, f64>,
    request: ModifyOrderRequest,
    max_quantity: i32,
) -> Result<(), String> {
    validate_account(account, &request.account_id)?;
    let existing = orders
        .get(&request.server_order_id)
        .ok_or_else(|| "unknown or non-working ServerOrderID".to_owned())?;
    if !existing.account_id.is_empty() && existing.account_id != request.account_id {
        return Err("order belongs to a different trade account".to_owned());
    }
    if request.client_order_id != existing.client_order_id {
        return Err("ClientOrderID does not match the working order".to_owned());
    }
    if is_terminal(existing.order_status) {
        return Err("Order is no longer working".to_owned());
    }
    let requested_quantity = if request.quantity == 0.0 {
        existing.quantity
    } else {
        request.quantity
    };
    let quantity = validate_quantity(requested_quantity, max_quantity)?;
    if f64::from(quantity) < existing.filled_quantity {
        return Err("new quantity cannot be less than the already-filled quantity".to_owned());
    }
    if request.time_in_force != 0 && request.time_in_force != existing.time_in_force {
        return Err("changing TimeInForce is not supported".to_owned());
    }
    let order_type = dtc_order_type(existing.order_type)?;
    let tick_size = symbol_ticks
        .get(&existing.symbol)
        .copied()
        .unwrap_or_else(|| tick_size_for_symbol(&existing.symbol));
    let server_order_id = request.server_order_id.clone();
    let requested_price1 = request.price1;
    let requested_price2 = request.price2;
    let mut modification = RithmicModifyOrder::new()
        .id(&server_order_id)
        .symbol(existing.symbol.clone())
        .exchange(existing.exchange.clone())
        .quantity(quantity)
        .price_type(order_type)
        .manual_or_auto(ManualOrAutoEntry::Manual)
        .window_name("Sierra Chart DTC");
    match order_type {
        OrderType::Market => {
            if request.price1.is_some() || request.price2.is_some() {
                return Err("market orders do not have modifiable prices".to_owned());
            }
        }
        OrderType::Limit => {
            let price = request.price1.unwrap_or(existing.price1);
            modification = modification.price(validate_price(price, "Price1", tick_size)?);
        }
        OrderType::StopMarket => {
            let trigger = request.price1.unwrap_or(existing.price1);
            modification =
                modification.trigger_price(validate_price(trigger, "Price1", tick_size)?);
        }
        OrderType::StopLimit => {
            let trigger = request.price1.unwrap_or(existing.price1);
            let limit = request.price2.unwrap_or(existing.price2);
            modification = modification
                .trigger_price(validate_price(trigger, "Price1", tick_size)?)
                .price(validate_price(limit, "Price2", tick_size)?);
        }
        _ => return Err("unsupported DTC order type".to_owned()),
    }
    let responses = handle
        .modify_order(modification.build().map_err(|error| error.to_string())?)
        .await
        .map_err(|error| error.to_string())?;
    check_responses(&responses)?;
    if let Some(order) = orders.get_mut(&server_order_id) {
        order.quantity = f64::from(quantity);
        order.remaining_quantity = (order.quantity - order.filled_quantity).max(0.0);
        if let Some(price) = requested_price1 {
            order.price1 = price;
        }
        if let Some(price) = requested_price2 {
            order.price2 = price;
        }
        if request.time_in_force != 0 {
            order.time_in_force = request.time_in_force;
        }
        eprintln!(
            "[Trading] Updated local order {} after modify: price1={} quantity={}",
            server_order_id, order.price1, order.quantity
        );
    } else {
        eprintln!(
            "[Trading] Modify accepted but local order {} was absent from cache",
            server_order_id
        );
    }
    Ok(())
}

async fn cancel_order(
    handle: &rithmic_rs::RithmicOrderPlantHandle,
    account: &RithmicAccount,
    orders: &HashMap<String, TradingOrder>,
    request: CancelOrderRequest,
) -> Result<(), String> {
    validate_account(account, &request.account_id)?;
    if request.server_order_id.is_empty() {
        return Err("ServerOrderID is required for cancel".to_owned());
    }
    let existing = orders
        .get(&request.server_order_id)
        .ok_or_else(|| "unknown or non-working ServerOrderID".to_owned())?;
    if !existing.account_id.is_empty() && existing.account_id != request.account_id {
        return Err("order belongs to a different trade account".to_owned());
    }
    if request.client_order_id != existing.client_order_id {
        return Err("ClientOrderID does not match the working order".to_owned());
    }
    if is_terminal(existing.order_status) {
        return Err("Order is no longer working".to_owned());
    }
    let cancel = RithmicCancelOrder::new()
        .id(request.server_order_id)
        .manual_or_auto(ManualOrAutoEntry::Manual)
        .window_name("Sierra Chart DTC")
        .build()
        .map_err(|error| error.to_string())?;
    let responses = handle
        .cancel_order(cancel)
        .await
        .map_err(|error| error.to_string())?;
    check_responses(&responses)
}

fn check_responses(responses: &[rithmic_rs::RithmicResponse]) -> Result<(), String> {
    responses
        .iter()
        .find_map(|response| response.error.as_ref())
        .map_or(Ok(()), |error| Err(error.to_string()))
}

fn validate_account(account: &RithmicAccount, requested: &str) -> Result<(), String> {
    if requested == account.account_id {
        Ok(())
    } else {
        Err(format!("unknown trade account {requested}"))
    }
}

fn validate_quantity(quantity: f64, max: i32) -> Result<i32, String> {
    if !quantity.is_finite()
        || quantity.fract() != 0.0
        || quantity < 1.0
        || quantity > f64::from(max)
    {
        Err(format!(
            "quantity must be a whole number from 1 through {max}"
        ))
    } else {
        Ok(quantity as i32)
    }
}

fn tick_size_for_symbol(symbol: &str) -> f64 {
    if symbol.trim_start().to_ascii_uppercase().starts_with("GC") {
        0.1
    } else {
        0.25
    }
}

fn validate_price(price: f64, field: &str, tick_size: f64) -> Result<f64, String> {
    if !price.is_finite() || price <= 0.0 {
        return Err(format!("{field} must be a finite positive price"));
    }
    let ticks = price / tick_size;
    if (ticks - ticks.round()).abs() > 1e-8 {
        return Err(format!(
            "{field} must be aligned to the {tick_size} tick size"
        ));
    }
    Ok(price)
}

fn dtc_side(value: i32) -> Result<OrderSide, String> {
    match value {
        1 => Ok(OrderSide::Buy),
        2 => Ok(OrderSide::Sell),
        _ => Err("unsupported BuySell value".to_owned()),
    }
}

fn dtc_order_type(value: i32) -> Result<OrderType, String> {
    match value {
        1 => Ok(OrderType::Market),
        2 => Ok(OrderType::Limit),
        3 => Ok(OrderType::StopMarket),
        4 => Ok(OrderType::StopLimit),
        5 | 6 => Err("DTC if-touched orders are not supported by this bridge".to_owned()),
        _ => Err("unsupported DTC OrderType".to_owned()),
    }
}

fn dtc_tif(value: i32) -> Result<TimeInForce, String> {
    match value {
        0 | 1 => Ok(TimeInForce::Day),
        2 => Ok(TimeInForce::Gtc),
        4 => Ok(TimeInForce::Ioc),
        6 => Ok(TimeInForce::Fok),
        _ => Err("unsupported TimeInForce".to_owned()),
    }
}

fn map_status(status: Option<&str>) -> i32 {
    match OrderStatus::from_str(status.unwrap_or("unknown")).unwrap() {
        OrderStatus::Open => 4,
        OrderStatus::Complete => 7,
        OrderStatus::Cancelled | OrderStatus::Expired => 8,
        OrderStatus::Pending => 2,
        OrderStatus::Rejected => 9,
        OrderStatus::Partial => 10,
        _ => 0,
    }
}

fn map_duration(duration: Option<i32>) -> i32 {
    match duration {
        Some(1) => 1,
        Some(2) => 2,
        Some(3) => 4,
        Some(4) => 6,
        _ => 0,
    }
}

fn is_terminal(status: i32) -> bool {
    matches!(status, 7..=9)
}

fn merge_order(existing: &TradingOrder, update: &mut TradingOrder) {
    if update.order_status == 0 {
        update.order_status = existing.order_status;
    }
    if update.symbol.is_empty() {
        update.symbol.clone_from(&existing.symbol);
    }
    if update.exchange.is_empty() {
        update.exchange.clone_from(&existing.exchange);
    }
    if update.account_id.is_empty() {
        update.account_id.clone_from(&existing.account_id);
    }
    if update.client_order_id.is_empty() {
        update.client_order_id.clone_from(&existing.client_order_id);
    }
    if update.exchange_order_id.is_empty() {
        update
            .exchange_order_id
            .clone_from(&existing.exchange_order_id);
    }
    if update.order_type == 0 {
        update.order_type = existing.order_type;
    }
    if update.buy_sell == 0 {
        update.buy_sell = existing.buy_sell;
    }
    if update.price1 == f64::MAX {
        update.price1 = existing.price1;
    }
    if update.price2 == f64::MAX {
        update.price2 = existing.price2;
    }
    if update.quantity == 0.0 {
        update.quantity = existing.quantity;
    }
    if update.filled_quantity == 0.0 {
        update.filled_quantity = existing.filled_quantity;
    }
    if update.remaining_quantity == 0.0 && update.filled_quantity < update.quantity {
        update.remaining_quantity = existing.remaining_quantity;
    }
    if update.average_fill_price == f64::MAX {
        update.average_fill_price = existing.average_fill_price;
    }
    if update.time_in_force == 0 {
        update.time_in_force = existing.time_in_force;
    }
}

fn map_rithmic_order(order: RithmicOrderNotification) -> Option<TradingOrder> {
    let server_order_id = order.basket_id.clone()?;
    let (order_status, update_reason) = rithmic_status_reason(&order);
    let order_type = notification_price_type_to_dtc(order.price_type);
    let (price1, price2) = notification_prices_to_dtc(order_type, order.price, order.trigger_price);
    Some(TradingOrder {
        request_id: 0,
        symbol: order.symbol.unwrap_or_default(),
        exchange: order.exchange.unwrap_or_default(),
        account_id: order.account_id.unwrap_or_default(),
        client_order_id: order.user_tag.unwrap_or_default(),
        server_order_id,
        exchange_order_id: order.exchange_order_id.unwrap_or_default(),
        order_status,
        update_reason,
        order_type,
        buy_sell: order.transaction_type.unwrap_or_default(),
        price1,
        price2,
        quantity: f64::from(order.quantity.unwrap_or_default()),
        filled_quantity: f64::from(order.total_fill_size.unwrap_or_default()),
        remaining_quantity: f64::from(order.total_unfilled_size.unwrap_or_default()),
        average_fill_price: order.avg_fill_price.unwrap_or(f64::MAX),
        last_fill_price: f64::MAX,
        last_fill_quantity: f64::MAX,
        last_fill_datetime_ms: 0,
        last_fill_execution_id: String::new(),
        info_text: order.report_text.or(order.text).unwrap_or_default(),
        time_in_force: map_duration(order.duration),
        is_snapshot: order.is_snapshot.unwrap_or(false),
    })
}

fn map_exchange_order(order: ExchangeOrderNotification) -> Option<TradingOrder> {
    let server_order_id = order.basket_id.clone()?;
    let filled = order
        .total_fill_size
        .or(order.fill_size)
        .unwrap_or_default();
    let remaining = order
        .total_unfilled_size
        .unwrap_or_else(|| order.quantity.unwrap_or_default().saturating_sub(filled));
    let (order_status, update_reason) = exchange_status_reason(&order, filled, remaining);
    let order_type = notification_price_type_to_dtc(order.price_type);
    let (price1, price2) = notification_prices_to_dtc(order_type, order.price, order.trigger_price);
    Some(TradingOrder {
        request_id: 0,
        symbol: order.symbol.unwrap_or_default(),
        exchange: order.exchange.unwrap_or_default(),
        account_id: order.account_id.unwrap_or_default(),
        client_order_id: order.user_tag.unwrap_or_default(),
        server_order_id,
        exchange_order_id: order.exchange_order_id.unwrap_or_default(),
        order_status,
        update_reason,
        order_type,
        buy_sell: order.transaction_type.unwrap_or_default(),
        price1,
        price2,
        quantity: f64::from(order.quantity.unwrap_or_default()),
        filled_quantity: f64::from(filled),
        remaining_quantity: f64::from(remaining),
        average_fill_price: order.avg_fill_price.unwrap_or(f64::MAX),
        last_fill_price: order.fill_price.unwrap_or(f64::MAX),
        last_fill_quantity: f64::from(order.fill_size.unwrap_or_default()),
        last_fill_datetime_ms: i64::from(order.ssboe.unwrap_or_default()) * 1000
            + i64::from(order.usecs.unwrap_or_default()) / 1000,
        last_fill_execution_id: order.fill_id.unwrap_or_default(),
        info_text: order.report_text.or(order.text).unwrap_or_default(),
        time_in_force: map_duration(order.duration),
        is_snapshot: order.is_snapshot.unwrap_or(false),
    })
}

fn rithmic_status_reason(order: &RithmicOrderNotification) -> (i32, i32) {
    match order.notify_type {
        Some(1 | 4 | 7 | 10) => (2, 3),
        Some(2 | 5 | 8 | 11) => (5, 3),
        Some(3 | 6 | 9 | 12) => (6, 3),
        Some(13) => (4, 2),
        Some(14) => (4, 7),
        // A stop accepted by Rithmic remains "trigger pending" until its trigger trades.
        // It is already a live working order at that point, not a submission still pending.
        Some(18) => (4, 2),
        Some(15) => {
            let quantity = order.quantity.unwrap_or_default();
            let filled = order.total_fill_size.unwrap_or_default();
            if quantity > 0 && filled >= quantity {
                // The exchange notification carries the actual fill execution and is the
                // only update that may use ORDER_FILLED. Rithmic's later completion report
                // repeats the cumulative quantity without a new execution; marking it as a
                // second fill makes Sierra report an overfill.
                (7, 3)
            } else {
                (8, 6)
            }
        }
        Some(16) => (9, 10),
        Some(17) => (9, 9),
        _ => (map_status(order.status.as_deref()), 3),
    }
}

fn exchange_status_reason(
    order: &ExchangeOrderNotification,
    filled: i32,
    remaining: i32,
) -> (i32, i32) {
    match order.notify_type {
        // Reconnect snapshots use Exchange STATUS rather than Rithmic notify 18.
        Some(1) if order.status.as_deref().is_some_and(|s| s.trim().eq_ignore_ascii_case("trigger pending")) => (4, 2),
        Some(2) => (4, 7),
        Some(3) => (8, 6),
        Some(5) if remaining > 0 => (10, 5),
        Some(5) => (7, 4),
        Some(6) => (9, 8),
        Some(7) => (9, 10),
        Some(8) => (9, 9),
        _ if filled > 0 && remaining == 0 => (7, 4),
        _ => (map_status(order.status.as_deref()), 3),
    }
}

// Rithmic order notifications use LIMIT=1, MARKET=2, STOP_LIMIT=3,
// STOP_MARKET=4. DTC uses MARKET=1, LIMIT=2, STOP_MARKET=3,
// STOP_LIMIT=4. Never cache the Rithmic integer as a DTC OrderType: doing so
// would turn a later cancel/replace of a limit order into a market order.
fn notification_price_type_to_dtc(value: Option<i32>) -> i32 {
    match value {
        Some(1) => 2,
        Some(2) => 1,
        Some(3) => 4,
        Some(4) => 3,
        _ => 0,
    }
}

fn notification_prices_to_dtc(
    dtc_order_type: i32,
    rithmic_price: Option<f64>,
    rithmic_trigger_price: Option<f64>,
) -> (f64, f64) {
    match dtc_order_type {
        3 => (rithmic_trigger_price.unwrap_or(f64::MAX), f64::MAX),
        4 => (
            rithmic_trigger_price.unwrap_or(f64::MAX),
            rithmic_price.unwrap_or(f64::MAX),
        ),
        _ => (rithmic_price.unwrap_or(f64::MAX), f64::MAX),
    }
}

fn map_position(update: rithmic_rs::rti::InstrumentPnLPositionUpdate) -> Option<TradingPosition> {
    let symbol = update.symbol?;
    let exchange = update.exchange?;
    Some(TradingPosition {
        symbol,
        exchange,
        account_id: update.account_id.unwrap_or_default(),
        quantity: f64::from(update.net_quantity.unwrap_or_default()),
        average_price: update.avg_open_fill_price.unwrap_or_default(),
        open_profit_loss: parse_number(update.open_position_pnl.as_deref()),
    })
}

fn map_balance(
    update: rithmic_rs::rti::AccountPnLPositionUpdate,
    account: &RithmicAccount,
) -> AccountBalance {
    AccountBalance {
        account_id: update
            .account_id
            .unwrap_or_else(|| account.account_id.clone()),
        currency: "USD".to_owned(),
        cash_balance: parse_number(
            update
                .cash_on_hand
                .as_deref()
                .or(update.account_balance.as_deref()),
        ),
        available_funds: first_number(&[
            update.available_buying_power.as_deref(),
            update.excess_buy_margin.as_deref(),
        ]),
        open_profit_loss: parse_number(update.open_position_pnl.as_deref()),
        daily_profit_loss: parse_number(update.day_pnl.as_deref()),
        trading_disabled: false,
    }
}

fn parse_number(value: Option<&str>) -> f64 {
    value
        .and_then(|value| value.parse().ok())
        .unwrap_or_default()
}

fn first_number(values: &[Option<&str>]) -> f64 {
    values
        .iter()
        .flatten()
        .find_map(|value| value.trim().parse().ok())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn exit_observes_flat_then_reopen_but_ignores_unchanged_quantity() {
        let request = PositionAction {
            account: "paper".into(), symbol: "ES".into(), exchange: "CME".into(),
            quantity: -1.0, client_id: "exit".into(),
        };
        let mut position = TradingPosition {
            account_id: request.account.clone(), symbol: request.symbol.clone(),
            exchange: request.exchange.clone(), quantity: -1.0,
            average_price: 100.0, open_profit_loss: 0.0,
        };
        let key = position_action_key(&request);
        let mut book = PositionBook::default();
        let (sender, changes) = tokio::sync::watch::channel(-1.0);
        book.changes.insert(key.clone(), sender);
        let mut pending = HashMap::from([(key, PendingPositionAction::Exit { changes })]);
        book.update(&position);
        let positions = RwLock::new(book);
        let orders = HashMap::new();
        assert!(check_position_state(&request, &orders, &positions, &mut pending).await.is_err());
        position.quantity = 0.0;
        positions.write().await.update(&position);
        position.quantity = -1.0;
        positions.write().await.update(&position);
        check_position_state(&request, &orders, &positions, &mut pending).await.unwrap();
        assert!(pending.is_empty());
    }

    fn new_request(order_type: i32, price1: f64, price2: f64) -> NewOrderRequest {
        NewOrderRequest {
            symbol: "ESU6".to_owned(),
            exchange: "CME".to_owned(),
            account_id: "paper-account".to_owned(),
            client_order_id: "client-1".to_owned(),
            order_type,
            buy_sell: 1,
            price1,
            price2,
            quantity: 1.0,
            time_in_force: 1,
            is_automated: false,
            tick_size: None,
        }
    }

    #[test]
    fn safety_rejects_fractional_zero_and_oversized_quantity() {
        assert!(validate_quantity(0.0, 1).is_err());
        assert!(validate_quantity(0.5, 1).is_err());
        assert!(validate_quantity(2.0, 1).is_err());
        assert_eq!(validate_quantity(1.0, 1).unwrap(), 1);
    }

    #[test]
    fn rithmic_notification_price_types_are_converted_to_dtc() {
        assert_eq!(notification_price_type_to_dtc(Some(1)), 2); // Limit
        assert_eq!(notification_price_type_to_dtc(Some(2)), 1); // Market
        assert_eq!(notification_price_type_to_dtc(Some(3)), 4); // Stop limit
        assert_eq!(notification_price_type_to_dtc(Some(4)), 3); // Stop market
        assert_eq!(notification_price_type_to_dtc(None), 0);
    }

    #[test]
    fn cached_rithmic_limit_order_stays_a_dtc_limit_order() {
        let mut notification = RithmicOrderNotification::default();
        notification.basket_id = Some("basket-limit".to_owned());
        notification.price_type = Some(1); // Rithmic LIMIT
        notification.price = Some(7600.25);
        notification.quantity = Some(1);
        notification.total_unfilled_size = Some(1);
        let mapped = map_rithmic_order(notification).unwrap();
        assert_eq!(mapped.order_type, 2); // DTC LIMIT
        assert_eq!(dtc_order_type(mapped.order_type).unwrap(), OrderType::Limit);
    }

    #[test]
    fn cached_exchange_limit_order_stays_a_dtc_limit_order() {
        let mut notification = ExchangeOrderNotification::default();
        notification.basket_id = Some("exchange-limit".to_owned());
        notification.price_type = Some(1); // Rithmic LIMIT
        notification.price = Some(7600.25);
        notification.quantity = Some(1);
        notification.total_unfilled_size = Some(1);
        let mapped = map_exchange_order(notification).unwrap();
        assert_eq!(mapped.order_type, 2); // DTC LIMIT
        assert_eq!(dtc_order_type(mapped.order_type).unwrap(), OrderType::Limit);
    }

    #[test]
    fn rithmic_completion_does_not_replay_an_exchange_fill() {
        let mut completion = RithmicOrderNotification::default();
        completion.basket_id = Some("filled-order".to_owned());
        completion.notify_type = Some(15);
        completion.quantity = Some(1);
        completion.total_fill_size = Some(1);
        completion.total_unfilled_size = Some(0);
        let mapped = map_rithmic_order(completion).unwrap();
        assert_eq!(mapped.order_status, 7);
        assert_eq!(mapped.update_reason, 3, "completion is not a second fill");
        assert_eq!(mapped.last_fill_quantity, f64::MAX);

        let mut exchange_fill = ExchangeOrderNotification::default();
        exchange_fill.basket_id = Some("filled-order".to_owned());
        exchange_fill.notify_type = Some(5);
        exchange_fill.quantity = Some(1);
        exchange_fill.fill_size = Some(1);
        exchange_fill.total_fill_size = Some(1);
        exchange_fill.total_unfilled_size = Some(0);
        let mapped = map_exchange_order(exchange_fill).unwrap();
        assert_eq!(mapped.order_status, 7);
        assert_eq!(mapped.update_reason, 4);
        assert_eq!(mapped.last_fill_quantity, 1.0);
    }

    #[test]
    fn exchange_stop_snapshot_is_working_and_cancel_still_wins() {
        let mut n = ExchangeOrderNotification::default();
        n.basket_id = Some("snapshot-stop".into());
        n.notify_type = Some(1);
        n.is_snapshot = Some(true);
        n.status = Some("trigger pending".into());
        n.price_type = Some(4);
        n.trigger_price = Some(7478.0);
        n.quantity = Some(1);
        n.total_unfilled_size = Some(1);
        let row = map_exchange_order(n.clone()).unwrap();
        assert_eq!((row.order_status, row.order_type, row.price1, row.remaining_quantity), (4, 3, 7478.0, 1.0));
        n.notify_type = Some(3);
        assert_eq!(map_exchange_order(n).unwrap().order_status, 8);
    }

    #[test]
    fn trigger_pending_stop_is_a_working_open_order_in_dtc() {
        let mut notification = RithmicOrderNotification::default();
        notification.basket_id = Some("working-stop".to_owned());
        notification.notify_type = Some(18);
        notification.status = Some("trigger pending".to_owned());
        notification.quantity = Some(1);
        notification.total_fill_size = Some(0);
        notification.total_unfilled_size = Some(1);
        let mapped = map_rithmic_order(notification).unwrap();
        assert_eq!(mapped.order_status, 4);
        assert_eq!(mapped.update_reason, 2);
        assert_eq!(mapped.remaining_quantity, 1.0);
    }

    #[test]
    fn available_funds_falls_back_when_buying_power_is_empty() {
        assert_eq!(first_number(&[Some(""), Some("100000.00")]), 100_000.0);
        assert_eq!(first_number(&[Some("250.50"), Some("100000")]), 250.5);
    }

    #[test]
    fn dtc_limit_and_stop_prices_map_to_rithmic_fields() {
        let limit = build_new_order(new_request(2, 7600.25, f64::MAX), 1, false).unwrap();
        assert_eq!(limit.price_type, OrderType::Limit);
        assert_eq!(limit.price, Some(7600.25));
        assert_eq!(limit.trigger_price, None);

        let stop = build_new_order(new_request(3, 7601.0, f64::MAX), 1, false).unwrap();
        assert_eq!(stop.price_type, OrderType::StopMarket);
        assert_eq!(stop.price, None);
        assert_eq!(stop.trigger_price, Some(7601.0));

        let stop_limit = build_new_order(new_request(4, 7601.0, 7600.75), 1, false).unwrap();
        assert_eq!(stop_limit.price_type, OrderType::StopLimit);
        assert_eq!(stop_limit.trigger_price, Some(7601.0));
        assert_eq!(stop_limit.price, Some(7600.75));
    }

    #[test]
    fn gc_prices_use_the_gc_tick_size() {
        assert!(validate_price(4000.1, "Price1", 0.1).is_ok());
        assert!(validate_price(4000.15, "Price1", 0.1).is_err());
    }

    #[test]
    fn ambiguous_if_touched_and_off_tick_prices_are_rejected_locally() {
        assert!(build_new_order(new_request(5, 7600.25, f64::MAX), 1, false).is_err());
        assert!(build_new_order(new_request(6, 7600.25, f64::MAX), 1, false).is_err());
        assert!(build_new_order(new_request(2, 7600.10, f64::MAX), 1, false).is_err());
    }

    #[test]
    fn rithmic_stop_limit_prices_map_back_to_dtc_fields() {
        assert_eq!(
            notification_prices_to_dtc(4, Some(7600.75), Some(7601.0)),
            (7601.0, 7600.75)
        );
        assert_eq!(
            notification_prices_to_dtc(3, None, Some(7601.0)),
            (7601.0, f64::MAX)
        );
    }

    #[test]
    fn recognizes_order_and_pnl_connection_loss_signals() {
        assert!(is_trading_connection_loss(
            &RithmicMessage::ConnectionError,
            None
        ));
        assert!(is_trading_connection_loss(
            &RithmicMessage::HeartbeatTimeout,
            None
        ));
        assert!(is_trading_connection_loss(
            &RithmicMessage::RequestHeartbeat(Default::default()),
            Some(&rithmic_rs::RithmicError::ConnectionClosed)
        ));
        assert!(!is_trading_connection_loss(
            &RithmicMessage::RequestHeartbeat(Default::default()),
            Some(&rithmic_rs::RithmicError::InvalidArgument(
                "ordinary request error".to_owned()
            ))
        ));
    }

    #[test]
    fn validate_standalone_before_cancelling_for_oco() {
        let mut notification = RithmicOrderNotification::default();
        notification.basket_id = Some("original".into());
        let mut order = map_rithmic_order(notification).unwrap();
        order.account_id = "paper".into();
        order.symbol = "ESH7".into();
        order.exchange = "CME".into();
        order.quantity = 2.0;
        let mut request = ProtectPosition {
            position: PositionAction {
                account: "paper".into(), symbol: "ESH7".into(), exchange: "CME".into(),
                client_id: "test".into(), quantity: 2.0,
            },
            take_profit: Some(7020.0), stop_loss: Some(7016.0), reference: 7018.0, tick_size: 0.25,
        };
        order.order_status = 4;
        for (quantity, side) in [(2.0, 1), (-2.0, 2)] {
            request.position.quantity = quantity;
            order.buy_sell = side;
            assert!(!blocks_protection(&order, &request.position));
            order.buy_sell = 3 - side;
            assert!(blocks_protection(&order, &request.position));
        }
        request.position.quantity = 2.0;
        for (tag, kind, price) in [("SSL1", 3, 7016.0), ("STP1", 2, 7020.0)] {
            order.client_order_id = tag.into();
            order.order_type = kind;
            order.price1 = price;
            order.buy_sell = 2;
            assert!(validate_pair(&request, &order, 2).is_ok());
            order.filled_quantity = 1.0;
            assert!(validate_pair(&request, &order, 2).is_err());
            order.filled_quantity = 0.0;
            order.buy_sell = 1;
            assert!(validate_pair(&request, &order, 2).is_err());
        }
        request.position.quantity = -2.0;
        request.take_profit = Some(7016.0);
        request.stop_loss = Some(7020.0);
        order.price1 = 7016.0;
        assert!(validate_pair(&request, &order, 2).is_ok());
        assert!(validate_pair(&request, &order, 1).is_err());
        request.stop_loss = Some(7020.12);
        assert!(validate_pair(&request, &order, 2).is_err());
        request.stop_loss = Some(7020.0);
        order.account_id = "other".into();
        assert!(validate_pair(&request, &order, 2).is_err());
    }

    #[test]
    fn terminal_order_snapshots_rebuild_state_without_replaying_fills() {
        let (events, _) = broadcast::channel(8);
        let mut receiver = events.subscribe();
        let mut orders = HashMap::new();
        let mut used_ids = HashSet::new();
        let order = TradingOrder {
            request_id: 0,
            symbol: "ESU6".to_owned(),
            exchange: "CME".to_owned(),
            account_id: "paper-account".to_owned(),
            server_order_id: "filled-basket".to_owned(),
            client_order_id: "old-client-id".to_owned(),
            exchange_order_id: String::new(),
            order_status: 7,
            update_reason: 0,
            order_type: 2,
            buy_sell: 1,
            price1: 7600.0,
            price2: f64::MAX,
            quantity: 1.0,
            filled_quantity: 1.0,
            remaining_quantity: 0.0,
            average_fill_price: 7600.0,
            last_fill_price: 7600.0,
            last_fill_quantity: 1.0,
            last_fill_datetime_ms: 0,
            last_fill_execution_id: "old-fill".to_owned(),
            info_text: String::new(),
            time_in_force: 1,
            is_snapshot: true,
        };
        apply_mapped_order(order, &mut orders, &mut used_ids, &events);
        assert_eq!(orders["filled-basket"].order_status, 7);
        let mut late = orders["filled-basket"].clone();
        late.order_status = 4;
        late.is_snapshot = true;
        apply_mapped_order(late, &mut orders, &mut used_ids, &events);
        assert_eq!(orders["filled-basket"].order_status, 7);
        assert!(used_ids.contains("old-client-id"));
        assert!(matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn unavailable_trading_proxy_rejects_instead_of_queueing() {
        let (upstream, mut upstream_rx) = mpsc::channel(1);
        let (events, _) = broadcast::channel(8);
        let feed = RithmicTradingFeed {
            commands: upstream,
            events,
            order_ready: Arc::new(AtomicBool::new(false)),
            pnl_ready: Arc::new(AtomicBool::new(false)),
        };
        let client = feed.client();
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();
        client
            .commands
            .send(TradingCommand::Accounts(result_tx))
            .await
            .unwrap();
        let error = result_rx.await.unwrap().unwrap_err();
        assert!(error.contains("reconnecting"));
        assert!(matches!(
            upstream_rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn collects_and_deduplicates_discovered_accounts_with_optional_filter() {
        let responses = vec![
            (Some("ACC-1"), Some("FCM1"), Some("IB1")),
            (Some("ACC-1"), Some("FCM1"), Some("IB1")),
            (Some("ACC-2"), Some("FCM1"), Some("IB2")),
            (Some(""), Some("FCM1"), Some("IB3")),
        ];
        let all = collect_account_entries(responses.clone(), None).unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].account_id, "ACC-1");
        assert_eq!(all[1].account_id, "ACC-2");

        let only_two = collect_account_entries(
            responses,
            Some(&RithmicAccount::new("FCM1", "IB2", "ACC-2")),
        )
        .unwrap();
        assert_eq!(only_two.len(), 1);
        assert_eq!(only_two[0].account_id, "ACC-2");
    }

    #[test]
    fn explicit_contract_tick_size_allows_custom_contract_ticks() {
        let mut request = new_request(2, 1.08505, f64::MAX);
        request.symbol = "6EU6".to_owned();
        request.tick_size = Some(0.00005);
        let built = build_new_order(request, 5, false).unwrap();
        assert_eq!(built.price, Some(1.08505));
    }
}
