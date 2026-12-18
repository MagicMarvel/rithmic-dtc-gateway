use std::{
    collections::{HashMap, HashSet},
    env,
    error::Error,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use futures_util::stream::{self, StreamExt};
use rithmic_rs::{
    ConnectStrategy, InstrumentInfo, LoginConfig, RithmicConfig, RithmicTickerPlant,
    RithmicTickerPlantHandle,
    api::RithmicResponse,
    error::RithmicError,
    rti::{ResponseGetInstrumentByUnderlying, messages::RithmicMessage, request_search_symbols},
};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::{
    connection::SharedConnection,
    identity::synthetic_mac,
    maintenance_retry::MaintenanceBackoff,
    market_data::{self, MarketSnapshot},
    market_gateway::{
        Instrument as MarketInstrument, MarketCommand, MarketDataClient, MarketEvent,
    },
    order_book::{BookError, DepthLevel, OrderBook, OrderUpdate, Side, UpdateAction, diff_levels},
};

const MAX_PUBLISHED_CATALOG_PRODUCTS: usize = 32;
const MARKET_CONNECTION_ATTEMPT_BUDGET: Duration = Duration::from_secs(20);
static NEXT_CATALOG_LOOKUP: AtomicU64 = AtomicU64::new(1);
const PRIORITY_CATALOG_PRODUCTS: &[(&str, &str)] = &[
    ("ES", "CME"),
    ("NQ", "CME"),
    ("MES", "CME"),
    ("MNQ", "CME"),
    ("RTY", "CME"),
    ("YM", "CBOT"),
    ("CL", "NYMEX"),
    ("MCL", "NYMEX"),
    ("GC", "COMEX"),
    ("MGC", "COMEX"),
    ("SI", "COMEX"),
    ("HG", "COMEX"),
    ("6E", "CME"),
    ("6B", "CME"),
    ("6J", "CME"),
    ("ZB", "CBOT"),
    ("ZN", "CBOT"),
    ("ZF", "CBOT"),
    ("ZC", "CBOT"),
    ("ZS", "CBOT"),
    ("ZW", "CBOT"),
];

#[derive(Debug)]
pub struct FeedError(String);

impl fmt::Display for FeedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for FeedError {}

#[derive(Clone, Default)]
struct CatalogCache {
    catalog: Arc<Mutex<Option<Vec<MarketInstrument>>>>,
    resolved: Arc<Mutex<HashMap<(String, String), MarketInstrument>>>,
    front_months: Arc<Mutex<HashMap<(String, String), MarketInstrument>>>,
}

impl CatalogCache {
    fn key(symbol: &str, exchange: &str) -> (String, String) {
        (
            symbol.trim().to_ascii_uppercase(),
            exchange.trim().to_ascii_uppercase(),
        )
    }

    fn catalog(&self) -> Option<Vec<MarketInstrument>> {
        self.catalog
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn store_catalog(&self, catalog: Vec<MarketInstrument>) {
        {
            let mut resolved = self
                .resolved
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for item in &catalog {
                if !item.symbol.is_empty() && !item.exchange.is_empty() {
                    resolved.insert(Self::key(&item.symbol, &item.exchange), item.clone());
                }
            }
        }
        *self
            .catalog
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(catalog);
    }

    fn get_instrument(&self, symbol: &str, exchange: &str) -> Option<MarketInstrument> {
        let key = Self::key(symbol, exchange);
        if key.0.is_empty() || key.1.is_empty() {
            return None;
        }
        self.resolved
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&key)
            .cloned()
    }

    fn insert_instrument(
        &self,
        requested_symbol: &str,
        requested_exchange: &str,
        instrument: &MarketInstrument,
    ) {
        let mut resolved = self
            .resolved
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let canonical = Self::key(&instrument.symbol, &instrument.exchange);
        if !canonical.0.is_empty() && !canonical.1.is_empty() {
            resolved.insert(canonical, instrument.clone());
        }
        let requested = Self::key(requested_symbol, requested_exchange);
        if !requested.0.is_empty() && !requested.1.is_empty() {
            resolved.insert(requested, instrument.clone());
        }
    }

    fn get_front_month(&self, underlying: &str, exchange: &str) -> Option<MarketInstrument> {
        let key = Self::key(underlying, exchange);
        if key.0.is_empty() || key.1.is_empty() {
            return None;
        }
        self.front_months
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&key)
            .cloned()
    }

    fn insert_front_month(
        &self,
        underlying: &str,
        exchange: &str,
        instrument: &MarketInstrument,
    ) {
        let key = Self::key(underlying, exchange);
        if key.0.is_empty() || key.1.is_empty() {
            return;
        }
        self.front_months
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key, instrument.clone());
    }

    fn clear(&self) {
        *self
            .catalog
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
        self.resolved
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        self.front_months
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }
}

#[derive(Clone)]
pub struct RithmicFeed {
    inbox: mpsc::Sender<SupervisorMsg>,
    next_client_id: Arc<AtomicU64>,
    publish_catalog_at_logon: bool,
}

impl RithmicFeed {
    pub async fn connect_from_env() -> Result<Self, FeedError> {
        Self::connect_with(SharedConnection::from_env()).await
    }

    pub async fn connect(config: RithmicConfig) -> Result<Self, FeedError> {
        Self::connect_with(SharedConnection::from_config(config)).await
    }

    pub async fn connect_with(connection: SharedConnection) -> Result<Self, FeedError> {
        let config = market_config(&connection)?;
        let mut backoff = MaintenanceBackoff::from_env();
        let plant = loop {
            match connect_and_login_within(&config, ConnectStrategy::Simple).await {
                Ok(plant) => break plant,
                Err(error) if MaintenanceBackoff::is_retryable(&error) => {
                    backoff.wait("Ticker", &error).await;
                }
                Err(error) => return Err(FeedError(error)),
            }
        };
        Ok(Self::spawn(connection, Some(plant)))
    }

    /// Creates the market gateway immediately and lets its supervisor establish
    /// the Rithmic session in the background. This keeps the local terminal
    /// reachable while Rithmic is undergoing maintenance or retaining a stale
    /// account session.
    pub async fn pending_from_env() -> Result<Self, FeedError> {
        Self::pending_with(SharedConnection::from_env()).await
    }

    /// Like [`pending_from_env`](Self::pending_from_env) but every connection
    /// attempt reads the current settings of `connection`, and a settings
    /// change (`SharedConnection::apply`) makes the supervisor log in again.
    pub async fn pending_with(connection: SharedConnection) -> Result<Self, FeedError> {
        market_config(&connection)?;
        Ok(Self::spawn(connection, None))
    }

    fn spawn(connection: SharedConnection, initial_plant: Option<RithmicTickerPlant>) -> Self {
        let catalog_cache = CatalogCache::default();
        let (inbox, inbox_rx) = mpsc::channel(256);
        tokio::spawn(run_market_supervisor(
            connection,
            initial_plant,
            catalog_cache,
            inbox_rx,
        ));
        let publish_catalog_at_logon =
            env::var("DTC_PUBLISH_CATALOG_AT_LOGON").map_or(true, |value| {
                !matches!(
                    value.trim().to_ascii_lowercase().as_str(),
                    "0" | "false" | "no"
                )
            });
        Self {
            inbox,
            next_client_id: Arc::new(AtomicU64::new(1)),
            publish_catalog_at_logon,
        }
    }

    pub fn client(&self) -> MarketDataClient {
        let client_id = self.next_client_id.fetch_add(1, Ordering::Relaxed);
        let (commands_tx, mut commands_rx) = mpsc::channel(32);
        let (events_tx, events_rx) = mpsc::channel(4096);
        let inbox = self.inbox.clone();
        tokio::spawn(async move {
            if inbox
                .send(SupervisorMsg::Register {
                    client_id,
                    events: events_tx,
                })
                .await
                .is_err()
            {
                return;
            }
            while let Some(command) = commands_rx.recv().await {
                if inbox
                    .send(SupervisorMsg::Command { client_id, command })
                    .await
                    .is_err()
                {
                    break;
                }
            }
            let _ = inbox.send(SupervisorMsg::Disconnect { client_id }).await;
        });
        if self.publish_catalog_at_logon {
            MarketDataClient::with_logon_catalog(commands_tx, events_rx)
        } else {
            MarketDataClient::new(commands_tx, events_rx)
        }
    }
}

enum SupervisorMsg {
    Register {
        client_id: u64,
        events: mpsc::Sender<MarketEvent>,
    },
    Command {
        client_id: u64,
        command: MarketCommand,
    },
    Disconnect {
        client_id: u64,
    },
}

fn market_config(connection: &SharedConnection) -> Result<RithmicConfig, FeedError> {
    connection.config().map_err(FeedError)
}

async fn connect_and_login(
    config: &RithmicConfig,
    strategy: ConnectStrategy,
) -> Result<RithmicTickerPlant, String> {
    let plant = RithmicTickerPlant::connect(config, strategy)
        .await
        .map_err(|error| format!("Rithmic connection failed: {error}"))?;
    let handle = plant.get_handle();
    let mut login = LoginConfig::default();
    login.mac_addr = Some(vec![synthetic_mac()]);
    if let Err(error) = handle.login_with_config(login).await {
        handle.abort();
        let _ = plant.await_shutdown().await;
        return Err(format!("Rithmic login failed: {error}"));
    }
    Ok(plant)
}

async fn connect_and_login_within(
    config: &RithmicConfig,
    strategy: ConnectStrategy,
) -> Result<RithmicTickerPlant, String> {
    match tokio::time::timeout(
        MARKET_CONNECTION_ATTEMPT_BUDGET,
        connect_and_login(config, strategy),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(format!(
            "Rithmic connection attempt timed out after {} seconds",
            MARKET_CONNECTION_ATTEMPT_BUDGET.as_secs()
        )),
    }
}

enum SessionExit {
    ClientClosed,
    ConnectionLost(String),
    /// The connection settings changed; log in again with the new values.
    Reconfigured,
}

async fn send_client_event(
    clients: &HashMap<u64, mpsc::Sender<MarketEvent>>,
    client_id: u64,
    event: MarketEvent,
) {
    if let Some(tx) = clients.get(&client_id) {
        let _ = tx.send(event).await;
    }
}

async fn broadcast_all(clients: &HashMap<u64, mpsc::Sender<MarketEvent>>, event: MarketEvent) {
    for tx in clients.values() {
        let _ = tx.send(event.clone()).await;
    }
}

async fn run_market_supervisor(
    connection: SharedConnection,
    mut plant: Option<RithmicTickerPlant>,
    catalog_cache: CatalogCache,
    mut inbox: mpsc::Receiver<SupervisorMsg>,
) {
    let mut clients: HashMap<u64, mpsc::Sender<MarketEvent>> = HashMap::new();
    let mut subscriptions: HashMap<(u64, u32), (String, String)> = HashMap::new();
    let mut depth: HashMap<(u64, u32), DepthSubscription> = HashMap::new();
    let mut reconnecting = false;
    let mut backoff = Duration::from_millis(500);
    let mut generation = connection.watch();

    loop {
        // Settings that changed while disconnected are picked up here; only a
        // change during a live session has to interrupt it.
        generation.borrow_and_update();
        let config = match connection.config() {
            Ok(config) => config,
            Err(error) => {
                broadcast_all(&clients, MarketEvent::FeedError(error)).await;
                tokio::select! {
                    msg = inbox.recv() => {
                        match msg {
                            Some(SupervisorMsg::Register { client_id, events }) => {
                                clients.insert(client_id, events);
                            }
                            Some(SupervisorMsg::Disconnect { client_id }) => {
                                clients.remove(&client_id);
                                subscriptions.retain(|&(cid, _), _| cid != client_id);
                                depth.retain(|&(cid, _), _| cid != client_id);
                            }
                            Some(SupervisorMsg::Command { .. }) => {}
                            None => return,
                        }
                    }
                    _ = generation.changed() => {}
                }
                continue;
            }
        };
        let current_plant = match plant.take() {
            Some(plant) => plant,
            None => match connect_and_login_within(&config, ConnectStrategy::Simple).await {
                Ok(plant) => plant,
                Err(error) => {
                    broadcast_all(&clients, MarketEvent::FeedError(error)).await;
                    let sleep = tokio::time::sleep(backoff);
                    tokio::pin!(sleep);
                    loop {
                        tokio::select! {
                            msg = inbox.recv() => {
                                match msg {
                                    Some(SupervisorMsg::Register { client_id, events }) => {
                                        clients.insert(client_id, events);
                                    }
                                    Some(SupervisorMsg::Disconnect { client_id }) => {
                                        clients.remove(&client_id);
                                        subscriptions.retain(|&(cid, _), _| cid != client_id);
                                        depth.retain(|&(cid, _), _| cid != client_id);
                                    }
                                    Some(SupervisorMsg::Command { .. }) => {}
                                    None => return,
                                }
                            }
                            _ = generation.changed() => break,
                            _ = &mut sleep => {
                                backoff = (backoff * 2).min(Duration::from_secs(60));
                                break;
                            }
                        }
                    }
                    continue;
                }
            },
        };
        let handle = Arc::new(current_plant.get_handle());

        broadcast_all(&clients, MarketEvent::FeedStatus { available: true }).await;

        if reconnecting {
            match restore_subscriptions(&handle, &subscriptions, &mut depth).await {
                Ok(warnings) => {
                    for warning in warnings {
                        broadcast_all(&clients, MarketEvent::FeedError(warning)).await;
                    }
                    for (&(client_id, _), subscription) in &depth {
                        emit_depth_snapshot(client_id, subscription, &clients, 0).await;
                    }
                    backoff = Duration::from_millis(500);
                }
                Err(error) => {
                    broadcast_all(
                        &clients,
                        MarketEvent::FeedError(format!(
                            "Rithmic subscription restore failed: {error}"
                        )),
                    )
                    .await;
                    handle.abort();
                    let _ = current_plant.await_shutdown().await;
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                    continue;
                }
            }
        }

        match run_connected_session(
            Arc::clone(&handle),
            &config.user,
            &catalog_cache,
            &mut inbox,
            &mut clients,
            &mut subscriptions,
            &mut depth,
            &mut generation,
        )
        .await
        {
            SessionExit::ClientClosed => {
                let _ = handle.disconnect().await;
                let _ = current_plant.await_shutdown().await;
                return;
            }
            SessionExit::Reconfigured => {
                broadcast_all(&clients, MarketEvent::FeedStatus { available: false }).await;
                broadcast_all(
                    &clients,
                    MarketEvent::FeedError(
                        "Rithmic connection settings changed; logging in again".to_owned(),
                    ),
                )
                .await;
                let _ = handle.disconnect().await;
                let _ = current_plant.await_shutdown().await;
                catalog_cache.clear();
                reconnecting = true;
                backoff = Duration::from_millis(500);
            }
            SessionExit::ConnectionLost(reason) => {
                broadcast_all(&clients, MarketEvent::FeedStatus { available: false }).await;
                broadcast_all(&clients, MarketEvent::FeedError(reason)).await;
                handle.abort();
                let _ = current_plant.await_shutdown().await;
                reconnecting = true;
                if inbox.is_closed() {
                    return;
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
        }
    }
}

/// Result of subscription work that runs off the market event loop.
///
/// The loop owns `subscriptions` and `depth`, so the work reports back and the
/// loop commits the outcome. That keeps a slow upstream acknowledgement from
/// stalling market data for every other symbol.
enum SubscriptionWork {
    Subscribed {
        client_id: u64,
        symbol_id: u32,
        symbol: String,
        exchange: String,
        response: oneshot::Sender<Result<MarketSnapshot, String>>,
        result: Result<MarketSnapshot, String>,
    },
    DepthSubscribed {
        client_id: u64,
        symbol_id: u32,
        response: oneshot::Sender<Result<Vec<DepthLevel>, String>>,
        result: Result<(DepthSubscription, Vec<DepthLevel>), String>,
    },
}

/// Whether the upstream acknowledgement of a new subscription arrived in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubscribeAck {
    Confirmed,
    Unconfirmed,
}

#[allow(clippy::too_many_arguments)]
async fn run_connected_session(
    handle: Arc<RithmicTickerPlantHandle>,
    user: &str,
    catalog_cache: &CatalogCache,
    inbox: &mut mpsc::Receiver<SupervisorMsg>,
    clients: &mut HashMap<u64, mpsc::Sender<MarketEvent>>,
    subscriptions: &mut HashMap<(u64, u32), (String, String)>,
    depth: &mut HashMap<(u64, u32), DepthSubscription>,
    generation: &mut tokio::sync::watch::Receiver<u64>,
) -> SessionExit {
    // Cleared on every upstream connection; never serve a stale pre-reconnect quote.
    let mut snapshots: HashMap<(String, String), MarketSnapshot> = HashMap::new();
    let mut market_messages = handle.subscription_receiver.resubscribe();
    let (work_tx, mut work_rx) = mpsc::channel::<SubscriptionWork>(64);
    loop {
        tokio::select! {
            changed = generation.changed() => {
                return match changed {
                    Ok(()) => SessionExit::Reconfigured,
                    Err(_) => SessionExit::ConnectionLost("connection settings were dropped".to_owned()),
                };
            }
            completed = work_rx.recv() => {
                let Some(completed) = completed else { return SessionExit::ClientClosed };
                match completed {
                    SubscriptionWork::Subscribed { client_id, symbol_id, symbol, exchange, response, result } => {
                        match result {
                            Ok(snapshot) => {
                                snapshots.insert((symbol.clone(), exchange.clone()), snapshot.clone());
                                subscriptions.insert((client_id, symbol_id), (symbol, exchange));
                                let _ = response.send(Ok(snapshot));
                            }
                            Err(error) => { let _ = response.send(Err(error)); }
                        }
                    }
                    SubscriptionWork::DepthSubscribed { client_id, symbol_id, response, result } => {
                        match result {
                            Ok((subscription, levels)) => {
                                depth.insert((client_id, symbol_id), subscription);
                                let _ = response.send(Ok(levels));
                            }
                            Err(error) => { let _ = response.send(Err(error)); }
                        }
                    }
                }
            }
            msg = inbox.recv() => {
                let Some(msg) = msg else { return SessionExit::ClientClosed };
                let (client_id, command) = match msg {
                    SupervisorMsg::Register { client_id, events } => {
                        let _ = events.try_send(MarketEvent::FeedStatus { available: true });
                        clients.insert(client_id, events);
                        continue;
                    }
                    SupervisorMsg::Disconnect { client_id } => {
                        clients.remove(&client_id);
                        let removed_subs: Vec<_> = subscriptions
                            .iter()
                            .filter(|(key, _)| key.0 == client_id)
                            .map(|(&key, val)| (key, val.clone()))
                            .collect();
                        for (key, (symbol, exchange)) in removed_subs {
                            subscriptions.remove(&key);
                            let still_used = subscriptions.values().any(|(s, e)| {
                                s.eq_ignore_ascii_case(&symbol) && e.eq_ignore_ascii_case(&exchange)
                            });
                            if !still_used {
                                snapshots.remove(&(symbol.clone(), exchange.clone()));
                                let handle = Arc::clone(&handle);
                                tokio::spawn(async move {
                                    let _ = unsubscribe(&handle, &symbol, &exchange).await;
                                });
                            }
                        }
                        let removed_depth: Vec<_> = depth
                            .iter()
                            .filter(|(key, _)| key.0 == client_id)
                            .map(|(&key, sub)| (key, (sub.symbol.clone(), sub.exchange.clone())))
                            .collect();
                        for (key, (symbol, exchange)) in removed_depth {
                            depth.remove(&key);
                            let still_used = depth.values().any(|sub| {
                                sub.symbol.eq_ignore_ascii_case(&symbol)
                                    && sub.exchange.eq_ignore_ascii_case(&exchange)
                            });
                            if !still_used {
                                let handle = Arc::clone(&handle);
                                tokio::spawn(async move {
                                    let _ = unsubscribe_depth(&handle, &symbol, &exchange).await;
                                });
                            }
                        }
                        continue;
                    }
                    SupervisorMsg::Command { client_id, command } => (client_id, command),
                };
                match command {
                    MarketCommand::LoadCatalog {
                        preferred_underlying,
                        response,
                    } => {
                        let handle = Arc::clone(&handle);
                        let catalog_cache = catalog_cache.clone();
                        tokio::spawn(async move {
                            let result = match catalog_cache.catalog() {
                                Some(catalog) => Ok(catalog),
                                None => load_catalog(&handle, &catalog_cache, &preferred_underlying)
                                    .await
                                    .map(|catalog| {
                                        catalog_cache.store_catalog(catalog.clone());
                                        catalog
                                    }),
                            };
                            let _ = response.send(result);
                        });
                    }
                    MarketCommand::ListCatalogExchanges { response } => {
                        let handle = Arc::clone(&handle);
                        let user = user.to_owned();
                        tokio::spawn(async move {
                            let _ = response.send(list_catalog_exchanges(&handle, &user).await);
                        });
                    }
                    MarketCommand::SearchCatalog {
                        search_text,
                        exchange,
                        search_type,
                        response,
                    } => {
                        let handle = Arc::clone(&handle);
                        let catalog_cache = catalog_cache.clone();
                        let user = user.to_owned();
                        tokio::spawn(async move {
                            let _ = response.send(
                                search_catalog(
                                    &handle,
                                    &catalog_cache,
                                    &user,
                                    &search_text,
                                    &exchange,
                                    search_type,
                                )
                                .await,
                            );
                        });
                    }
                    MarketCommand::EnumerateCatalog { exchange, underlying, roots_only, response } => {
                        let handle = Arc::clone(&handle);
                        let catalog_cache = catalog_cache.clone();
                        let user = user.to_owned();
                        tokio::spawn(async move {
                            let _ = response.send(
                                enumerate_catalog(
                                    &handle,
                                    &catalog_cache,
                                    &user,
                                    &exchange,
                                    &underlying,
                                    roots_only,
                                )
                                .await,
                            );
                        });
                    }
                    MarketCommand::FrontMonthCatalog {
                        exchange,
                        underlying,
                        response,
                    } => {
                        let handle = Arc::clone(&handle);
                        let catalog_cache = catalog_cache.clone();
                        tokio::spawn(async move {
                            let _ = response.send(
                                front_month_catalog(&handle, &catalog_cache, &exchange, &underlying)
                                    .await,
                            );
                        });
                    }
                    MarketCommand::ResolveCatalogInstrument {
                        symbol,
                        exchange,
                        response,
                    } => {
                        let handle = Arc::clone(&handle);
                        let catalog_cache = catalog_cache.clone();
                        tokio::spawn(async move {
                            let _ = response.send(
                                resolve_cached_instrument(&handle, &catalog_cache, &symbol, &exchange)
                                    .await,
                            );
                        });
                    }
                    MarketCommand::OptionsCatalog { underlying, exchange, response } => {
                        let handle = Arc::clone(&handle);
                        let cache = catalog_cache.clone();
                        let hint_price = snapshots
                            .iter()
                            .find(|((s, e), _)| {
                                s.eq_ignore_ascii_case(&underlying)
                                    && e.eq_ignore_ascii_case(&exchange)
                            })
                            .and_then(|(_, snap)| {
                                snap.last.or(snap.bid).or(snap.ask).or(snap.settlement)
                            });
                        tokio::spawn(async move {
                            let result = tokio::time::timeout(
                                Duration::from_secs(25),
                                option_catalog(&handle, &cache, &underlying, &exchange, hint_price),
                            ).await.unwrap_or_else(|_| Err("Rithmic options discovery timed out".into()));
                            let _ = response.send(result);
                        });
                    }
                    MarketCommand::Subscribe { symbol_id, symbol, exchange, response } => {
                        if let Err(error) = validate_client_subscription(subscriptions, client_id, symbol_id, &symbol, &exchange) {
                            let _ = response.send(Err(error));
                        } else {
                            let needs_upstream = !subscriptions.values().any(|(s, e)| {
                                s.eq_ignore_ascii_case(&symbol) && e.eq_ignore_ascii_case(&exchange)
                            });
                            if !needs_upstream {
                                if let Some(snapshot) = snapshots.get(&(symbol.clone(), exchange.clone())) {
                                    subscriptions.insert((client_id, symbol_id), (symbol, exchange));
                                    let _ = response.send(Ok(snapshot.clone()));
                                    continue;
                                }
                            }
                            let handle = Arc::clone(&handle);
                            let work = work_tx.clone();
                            tokio::spawn(async move {
                                let result = capture_market_snapshot(&handle, &symbol, &exchange, false).await;
                                let _ = work
                                    .send(SubscriptionWork::Subscribed {
                                        client_id,
                                        symbol_id,
                                        symbol,
                                        exchange,
                                        response,
                                        result,
                                    })
                                    .await;
                            });
                        }
                    }
                    MarketCommand::Snapshot { symbol, exchange, response } => {
                        let active = subscriptions.values().any(|(s, e)| s == &symbol && e == &exchange);
                        let result = if active {
                            if let Some(snapshot) = snapshots.get(&(symbol.clone(), exchange.clone())) {
                                Ok(snapshot.clone())
                            } else { Ok(MarketSnapshot::default()) }
                        } else {
                            let handle = Arc::clone(&handle);
                            tokio::spawn(async move {
                                let _ = response.send(capture_market_snapshot(&handle, &symbol, &exchange, true).await);
                            });
                            continue;
                        };
                        let _ = response.send(result);
                    }
                    MarketCommand::DepthSnapshot { symbol, exchange, tick_size, max_levels, response } => {
                        // DBO snapshot is a request, not a streaming subscription.
                        let handle = Arc::clone(&handle);
                        tokio::spawn(async move {
                            let result = create_depth_subscription(&handle, 0, symbol, exchange, tick_size, max_levels, false)
                                .await.map(|(_, levels)| levels);
                            let _ = response.send(result);
                        });
                    }
                    MarketCommand::Unsubscribe { symbol_id, response } => {
                        let result = match subscriptions.remove(&(client_id, symbol_id)) {
                            Some((symbol, exchange)) => {
                                let still_used = subscriptions.values().any(|(s, e)| {
                                    s.eq_ignore_ascii_case(&symbol) && e.eq_ignore_ascii_case(&exchange)
                                });
                                if still_used {
                                    Ok(())
                                } else {
                                    snapshots.remove(&(symbol.clone(), exchange.clone()));
                                    unsubscribe(&handle, &symbol, &exchange).await
                                }
                            }
                            None => Err(format!("SymbolID {symbol_id} is not subscribed")),
                        };
                        let _ = response.send(result);
                    }
                    MarketCommand::SubscribeDepth {
                        symbol_id,
                        symbol,
                        exchange,
                        tick_size,
                        max_levels,
                        response,
                    } => {
                        if depth.contains_key(&(client_id, symbol_id)) {
                            let _ = response.send(Err(format!(
                                "SymbolID {symbol_id} already has a depth subscription"
                            )));
                        } else {
                            let needs_upstream_subscription = !depth.values().any(|subscription| {
                                subscription.symbol == symbol && subscription.exchange == exchange
                            });
                            let handle = Arc::clone(&handle);
                            let work = work_tx.clone();
                            tokio::spawn(async move {
                                let result = create_depth_subscription(
                                    &handle,
                                    symbol_id,
                                    symbol,
                                    exchange,
                                    tick_size,
                                    max_levels,
                                    needs_upstream_subscription,
                                )
                                .await;
                                let _ = work
                                    .send(SubscriptionWork::DepthSubscribed {
                                        client_id,
                                        symbol_id,
                                        response,
                                        result,
                                    })
                                    .await;
                            });
                        }
                    }
                    MarketCommand::UnsubscribeDepth { symbol_id, response } => {
                        let result = match depth.remove(&(client_id, symbol_id)) {
                            Some(subscription) => {
                                let still_used = depth.values().any(|candidate| {
                                    candidate.symbol == subscription.symbol
                                        && candidate.exchange == subscription.exchange
                                });
                                if still_used {
                                    Ok(())
                                } else {
                                    unsubscribe_depth(
                                        &handle,
                                        &subscription.symbol,
                                        &subscription.exchange,
                                    )
                                    .await
                                }
                            }
                            None => Err(format!("SymbolID {symbol_id} has no depth subscription")),
                        };
                        let _ = response.send(result);
                    }
                    MarketCommand::SubscribeMbo { symbol_id, response } => {
                        let result = match depth.get_mut(&(client_id, symbol_id)) {
                            Some(subscription) => {
                                subscription.mbo_enabled = true;
                                Ok(subscription.book.mbo_snapshot())
                            }
                            None => Err(format!("SymbolID {symbol_id} has no depth subscription")),
                        };
                        let _ = response.send(result);
                    }
                    MarketCommand::UnsubscribeMbo { symbol_id, response } => {
                        let result = match depth.get_mut(&(client_id, symbol_id)) {
                            Some(subscription) => {
                                subscription.mbo_enabled = false;
                                Ok(())
                            }
                            None => Err(format!("SymbolID {symbol_id} has no depth subscription")),
                        };
                        let _ = response.send(result);
                    }
                }
            }
            response = market_messages.recv() => {
                match response {
                    Ok(response) => {
                        if let Some(reason) = connection_loss_reason(&response) {
                            return SessionExit::ConnectionLost(reason);
                        }
                        if let Some((symbol, exchange)) = market_data::key(&response.message).filter(|_| response.error.is_none()) {
                            if subscriptions.values().any(|(s,e)| s == symbol && e == exchange) {
                                let snapshot = snapshots.entry((symbol.to_owned(), exchange.to_owned())).or_default();
                                snapshot.apply(&response.message);
                                for (&(client_id, symbol_id), _) in subscriptions.iter().filter(|(_, (s,e))| s == symbol && e == exchange) {
                                    match &response.message {
                                        RithmicMessage::TradeStatistics(_) | RithmicMessage::OpenInterest(_) | RithmicMessage::EndOfDayPrices(_) => {
                                            send_client_event(clients, client_id, MarketEvent::Snapshot {symbol_id, snapshot: snapshot.clone()}).await;
                                        }
                                        RithmicMessage::LastTrade(v) if v.volume.is_some() || v.clear_bits.unwrap_or(0) & 8 != 0 => {
                                            send_client_event(clients, client_id, MarketEvent::SessionVolume {symbol_id, volume: snapshot.volume.unwrap_or(f64::MAX)}).await;
                                        }
                                        RithmicMessage::BestBidOffer(v) if v.bid_price.is_none() || v.ask_price.is_none() || v.clear_bits.unwrap_or(0) != 0 => {
                                            send_client_event(clients, client_id, MarketEvent::Snapshot {symbol_id, snapshot: snapshot.clone()}).await;
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                        forward_response(&handle, subscriptions, depth, response, clients).await
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        return SessionExit::ConnectionLost(format!(
                            "Rithmic subscription stream lagged by {skipped} messages; reconnecting"
                        ));
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        return SessionExit::ConnectionLost(
                            "Rithmic subscription stream closed; reconnecting".to_owned(),
                        );
                    }
                }
            }
        }
    }
}

fn connection_loss_reason(response: &RithmicResponse) -> Option<String> {
    if is_connection_loss(&response.message, response.error.as_ref()) {
        Some(format!(
            "Rithmic connection lost ({:?}); reconnecting",
            response.message
        ))
    } else {
        None
    }
}

fn is_connection_loss(message: &RithmicMessage, error: Option<&RithmicError>) -> bool {
    if matches!(
        (message, error),
        (
            RithmicMessage::HeartbeatTimeout,
            Some(RithmicError::RequestRejected(_))
        )
    ) {
        return false;
    }
    matches!(
        message,
        RithmicMessage::HeartbeatTimeout
            | RithmicMessage::ForcedLogout(_)
            | RithmicMessage::ConnectionError
    ) || error.is_some_and(RithmicError::is_connection_issue)
}

async fn list_catalog_exchanges(
    handle: &RithmicTickerPlantHandle,
    user: &str,
) -> Result<Vec<String>, String> {
    let lookup = NEXT_CATALOG_LOOKUP.fetch_add(1, Ordering::Relaxed);
    let stage = CatalogStage::start(lookup, "exchange_permissions", "", "");
    let result = fetch_exchange_permissions(handle, user).await;
    stage.finish(match &result {
        Ok(exchanges) if exchanges.is_empty() => "empty",
        Ok(_) => "ok",
        Err(_) => "failed",
    });
    result
}

async fn fetch_exchange_permissions(
    handle: &RithmicTickerPlantHandle,
    user: &str,
) -> Result<Vec<String>, String> {
    let responses = handle
        .list_exchange_permissions(user)
        .await
        .map_err(|error| error.to_string())?;
    let mut exchanges = Vec::new();
    for response in responses {
        if let Some(error) = response.error {
            return Err(error.to_string());
        }
        if let RithmicMessage::ResponseListExchangePermissions(permission) = response.message {
            if let Some(exchange) = permission.exchange.filter(|value| !value.trim().is_empty()) {
                exchanges.push(exchange);
            }
        }
    }
    exchanges.sort_unstable();
    exchanges.dedup_by(|left, right| left.eq_ignore_ascii_case(right));
    Ok(exchanges)
}

struct CatalogStage<'a> {
    lookup: u64,
    stage: &'static str,
    symbol: &'a str,
    exchange: &'a str,
    started: Instant,
}

impl<'a> CatalogStage<'a> {
    fn start(lookup: u64, stage: &'static str, symbol: &'a str, exchange: &'a str) -> Self {
        let request = Self {
            lookup,
            stage,
            symbol,
            exchange,
            started: Instant::now(),
        };
        request.log("started", 0);
        request
    }

    fn finish(self, outcome: &str) {
        self.log(outcome, self.started.elapsed().as_millis() as u64);
    }

    fn log(&self, outcome: &str, elapsed_ms: u64) {
        let event = serde_json::json!({
            "lookup": self.lookup,
            "stage": self.stage,
            "outcome": outcome,
            "elapsed_ms": elapsed_ms,
            "symbol": self.symbol,
            "exchange": self.exchange,
        });
        eprintln!("[CatalogStage] {event}");
    }
}

async fn load_catalog(
    handle: &RithmicTickerPlantHandle,
    catalog_cache: &CatalogCache,
    preferred_underlying: &str,
) -> Result<Vec<MarketInstrument>, String> {
    let responses = handle
        .get_product_codes(None, Some(true))
        .await
        .map_err(|error| error.to_string())?;
    let mut products = Vec::new();
    for response in responses {
        if let Some(error) = response.error {
            return Err(error.to_string());
        }
        if let RithmicMessage::ResponseProductCodes(product) = response.message {
            if let (Some(product_code), Some(exchange)) = (product.product_code, product.exchange) {
                if !product_code.trim().is_empty() && !exchange.trim().is_empty() {
                    products.push((product_code, exchange));
                }
            }
        }
    }
    // The TOI list is intentionally selective and can omit active micros such
    // as MES/MNQ. Probe the common roots explicitly; products unavailable to
    // this account are skipped when the front-month request is rejected.
    products.extend(
        PRIORITY_CATALOG_PRODUCTS
            .iter()
            .map(|(product, exchange)| ((*product).to_owned(), (*exchange).to_owned())),
    );
    products.sort_by(|left, right| {
        catalog_product_priority(&left.0, preferred_underlying)
            .cmp(&catalog_product_priority(&right.0, preferred_underlying))
            .then_with(|| left.1.cmp(&right.1))
            .then_with(|| left.0.cmp(&right.0))
    });
    products.dedup_by(|left, right| {
        left.0.eq_ignore_ascii_case(&right.0) && left.1.eq_ignore_ascii_case(&right.1)
    });
    products.truncate(MAX_PUBLISHED_CATALOG_PRODUCTS);

    let mut instruments = Vec::with_capacity(products.len());
    for (product, exchange) in products {
        let front = match handle
            .get_front_month_contract(&product, &exchange, false)
            .await
        {
            Ok(response) if response.error.is_none() => response,
            _ => continue,
        };
        let RithmicMessage::ResponseFrontMonthContract(front) = front.message else {
            continue;
        };
        let symbol = front.trading_symbol.or(front.symbol).unwrap_or_default();
        let trading_exchange = front
            .trading_exchange
            .or(front.exchange)
            .unwrap_or(exchange);
        if symbol.is_empty() || trading_exchange.is_empty() {
            continue;
        }
        if let Ok(instrument) = resolve_cached_instrument(handle, catalog_cache, &symbol, &trading_exchange).await
        {
            instruments.push(instrument);
        }
    }
    instruments.sort_by(|left, right| {
        left.exchange
            .cmp(&right.exchange)
            .then_with(|| left.underlying_symbol.cmp(&right.underlying_symbol))
            .then_with(|| left.symbol.cmp(&right.symbol))
    });
    instruments.dedup_by(|left, right| {
        left.symbol.eq_ignore_ascii_case(&right.symbol)
            && left.exchange.eq_ignore_ascii_case(&right.exchange)
    });
    if instruments.is_empty() {
        Err("Rithmic returned no publishable front-month futures definitions".to_owned())
    } else {
        Ok(instruments)
    }
}

fn catalog_product_priority(product: &str, preferred_underlying: &str) -> usize {
    if product.eq_ignore_ascii_case(preferred_underlying) {
        return 0;
    }
    PRIORITY_CATALOG_PRODUCTS
        .iter()
        .position(|(candidate, _)| product.eq_ignore_ascii_case(candidate))
        .map_or(usize::MAX, |index| index + 1)
}

async fn search_catalog(
    handle: &RithmicTickerPlantHandle,
    catalog_cache: &CatalogCache,
    user: &str,
    search_text: &str,
    exchange: &str,
    search_type: i32,
) -> Result<Vec<MarketInstrument>, String> {
    // Upstream search has no Description selector. Enumerate when searching
    // descriptions (or both fields), then let DTC apply its exact filter.
    if search_type != 1 {
        return enumerate_catalog(handle, catalog_cache, user, exchange, "", false).await;
    }
    let responses = handle
        .search_symbols(
            search_text,
            (!exchange.is_empty()).then_some(exchange),
            None,
            Some(request_search_symbols::InstrumentType::Future),
            Some(request_search_symbols::Pattern::Contains),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut keys = Vec::new();
    for response in responses {
        if let Some(error) = response.error {
            return Err(error.to_string());
        }
        if let RithmicMessage::ResponseSearchSymbols(found) = response.message {
            if let (Some(symbol), Some(exchange)) = (found.symbol, found.exchange) {
                if !symbol.is_empty() && !exchange.is_empty() {
                    keys.push((symbol, exchange));
                }
            }
        }
    }
    keys.sort_unstable();
    keys.dedup();

    resolve_catalog_instruments(handle, catalog_cache, keys).await
}

const CATALOG_RESOLVE_CONCURRENCY: usize = 16;

async fn resolve_catalog_instruments(
    handle: &RithmicTickerPlantHandle,
    catalog_cache: &CatalogCache,
    keys: Vec<(String, String)>,
) -> Result<Vec<MarketInstrument>, String> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let mut instruments = Vec::with_capacity(keys.len());
    let mut first_error = None;
    let mut results = stream::iter(keys.into_iter().map(|(symbol, exchange)| async move {
        resolve_cached_instrument(handle, catalog_cache, &symbol, &exchange).await
    }))
    .buffer_unordered(CATALOG_RESOLVE_CONCURRENCY);
    while let Some(result) = results.next().await {
        match result {
            Ok(instrument) => instruments.push(instrument),
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    if instruments.is_empty() {
        if let Some(error) = first_error {
            return Err(error);
        }
    }
    Ok(instruments)
}

fn instrument_from_underlying_item(
    item: &ResponseGetInstrumentByUnderlying,
    fallback_exchange: &str,
    fallback_underlying: &str,
) -> Option<MarketInstrument> {
    let symbol = item.symbol.as_deref().filter(|s| !s.is_empty())?;
    let exchange = item
        .exchange
        .as_deref()
        .filter(|e| !e.is_empty())
        .unwrap_or(fallback_exchange);
    if exchange.is_empty() {
        return None;
    }
    let mut info = InstrumentInfo::default();
    info.symbol = symbol.to_owned();
    info.exchange = exchange.to_owned();
    info.exchange_symbol = item.exchange_symbol.clone();
    info.name = item.symbol_name.clone();
    info.product_code = item
        .product_code
        .clone()
        .filter(|value| !value.is_empty())
        .or_else(|| (!fallback_underlying.is_empty()).then(|| fallback_underlying.to_owned()));
    info.instrument_type = item.instrument_type.clone();
    info.underlying = item.underlying_symbol.clone();
    info.currency = item.currency.clone();
    info.expiration_date = item.expiration_date.clone();
    info.tick_size = item.min_qprice_change;
    info.point_value = item.single_point_value;
    let option = option_contract(
        item.put_call_indicator.as_deref(),
        item.strike_price,
        item.product_code.as_deref(),
    );
    instrument_from_rithmic(info, option).ok()
}

fn option_contract(
    right: Option<&str>,
    strike: Option<f64>,
    product: Option<&str>,
) -> Option<crate::market_gateway::OptionContract> {
    let strike = strike? as f32;
    if !strike.is_finite() || strike <= 0.0 {
        return None;
    }
    let is_call = match right?.trim().to_ascii_uppercase().as_str() {
        "C" | "CALL" => true,
        "P" | "PUT" => false,
        _ => return None,
    };
    Some(crate::market_gateway::OptionContract {
        strike,
        is_call,
        series: product.unwrap_or_default().to_owned(),
    })
}

fn option_from_underlying_item(
    item: &ResponseGetInstrumentByUnderlying,
    future: &MarketInstrument,
) -> Option<MarketInstrument> {
    let option = option_contract(
        item.put_call_indicator.as_deref(),
        item.strike_price,
        item.product_code.as_deref(),
    )?;
    let symbol = item.symbol.as_deref().filter(|s| !s.is_empty())?;
    let exchange = item
        .exchange
        .as_deref()
        .filter(|e| !e.is_empty())
        .unwrap_or(&future.exchange);
    let mut info = InstrumentInfo::default();
    info.symbol = symbol.to_owned();
    info.exchange = exchange.to_owned();
    info.exchange_symbol = item.exchange_symbol.clone();
    info.name = item.symbol_name.clone();
    info.product_code = item
        .product_code
        .clone()
        .filter(|value| !value.is_empty())
        .or_else(|| Some(future.underlying_symbol.clone()));
    info.instrument_type = item.instrument_type.clone();
    info.underlying = item.underlying_symbol.clone();
    info.currency = item.currency.clone();
    info.expiration_date = item.expiration_date.clone();
    info.tick_size = item
        .min_qprice_change
        .filter(|value| value.is_finite() && *value > 0.0)
        .or(Some(f64::from(future.min_price_increment).max(0.01)));
    info.point_value = item
        .single_point_value
        .filter(|value| value.is_finite() && *value > 0.0)
        .or((future.contract_size > 0.0).then_some(f64::from(future.contract_size)));
    instrument_from_rithmic(info, Some(option)).ok()
}

fn option_matches_future(contract: &MarketInstrument, future: &MarketInstrument) -> bool {
    if contract.option.is_none()
        || !contract.exchange.eq_ignore_ascii_case(&future.exchange)
        || contract.expiration_date == 0
    {
        return false;
    }
    if contract
        .underlying_symbol
        .eq_ignore_ascii_case(&future.symbol)
    {
        return true;
    }
    contract
        .underlying_symbol
        .eq_ignore_ascii_case(&future.underlying_symbol)
        && (future.expiration_date == 0
            || contract.expiration_date <= future.expiration_date.saturating_add(7 * 86_400))
}

fn parse_symbol_option_hint(symbol: &str) -> (Option<bool>, Option<f64>) {
    let trimmed = symbol.trim();
    let Some((prefix, rest)) = trimmed.rsplit_once(' ') else {
        return (None, None);
    };
    let _ = prefix;
    let mut chars = rest.chars();
    let right = match chars.next() {
        Some('C' | 'c') => Some(true),
        Some('P' | 'p') => Some(false),
        _ => return (None, None),
    };
    let digits = chars.as_str();
    let strike = digits.parse::<f64>().ok().filter(|v| v.is_finite() && *v > 0.0);
    (right, strike)
}

async fn resolve_option_instruments(
    handle: &RithmicTickerPlantHandle,
    cache: &CatalogCache,
    keys: Vec<(String, String, u32)>,
    future: &MarketInstrument,
) -> Vec<MarketInstrument> {
    if keys.is_empty() {
        return Vec::new();
    }
    let mut instruments = Vec::with_capacity(keys.len());
    let mut results = stream::iter(keys.into_iter().map(|(symbol, exchange, fallback_exp)| async move {
        resolve_option_instrument(handle, cache, &symbol, &exchange, future, fallback_exp).await
    }))
    .buffer_unordered(CATALOG_RESOLVE_CONCURRENCY);
    while let Some(result) = results.next().await {
        if let Ok(instrument) = result {
            instruments.push(instrument);
        }
    }
    instruments
}

async fn resolve_option_instrument(
    handle: &RithmicTickerPlantHandle,
    cache: &CatalogCache,
    symbol: &str,
    exchange: &str,
    future: &MarketInstrument,
    fallback_exp: u32,
) -> Result<MarketInstrument, String> {
    if let Some(cached) = cache.get_instrument(symbol, exchange) {
        return Ok(cached);
    }
    let response = handle
        .get_reference_data(symbol, exchange)
        .await
        .map_err(|error| error.to_string())?;
    if let Some(error) = response.error {
        return Err(error.to_string());
    }
    let RithmicMessage::ResponseReferenceData(reference) = response.message else {
        return Err("Rithmic returned no reference data".to_owned());
    };
    let mut info = InstrumentInfo::try_from(&reference).map_err(|error| error.to_string())?;
    let option = option_contract(
        reference.put_call_indicator.as_deref(),
        reference.strike_price,
        reference.product_code.as_deref(),
    )
    .ok_or_else(|| format!("{symbol}.{exchange} is not a futures option"))?;
    if info.tick_size.is_none_or(|v| !v.is_finite() || v <= 0.0) {
        info.tick_size = Some(f64::from(future.min_price_increment).max(0.01));
    }
    if info.point_value.is_none_or(|v| !v.is_finite() || v <= 0.0) && future.contract_size > 0.0 {
        info.point_value = Some(f64::from(future.contract_size));
    }
    let mut instrument = instrument_from_rithmic(info, Some(option))?;
    if instrument.expiration_date == 0 {
        instrument.expiration_date = fallback_exp;
    }
    cache.insert_instrument(symbol, exchange, &instrument);
    Ok(instrument)
}

async fn option_catalog(
    handle: &RithmicTickerPlantHandle,
    cache: &CatalogCache,
    underlying: &str,
    exchange: &str,
    hint_price: Option<f64>,
) -> Result<Vec<MarketInstrument>, String> {
    if underlying.is_empty() || exchange.is_empty() {
        return Err("Both the underlying futures contract and exchange are required".into());
    }
    let future = resolve_cached_instrument(handle, cache, underlying, exchange).await?;
    if future.option.is_some() {
        return Err("Expected an underlying futures contract".into());
    }
    let mut instruments = Vec::new();
    let mut trace = Vec::new();
    for key in [&future.symbol, &future.underlying_symbol] {
        let responses = handle
            .get_instrument_by_underlying(key, &future.exchange, None)
            .await;
        let responses = match responses {
            Ok(responses) => responses,
            Err(error) => {
                trace.push(format!("{key}:e"));
                if key == &future.symbol && future.symbol != future.underlying_symbol {
                    continue;
                }
                return Err(error.to_string());
            }
        };
        let mut total = 0usize;
        let mut opt_parsed = 0usize;
        let mut underlying_mismatch = 0usize;
        let mut expiry_zero = 0usize;
        for response in responses {
            if let Some(error) = response.error {
                trace.push(format!("{key}:me"));
                if key == &future.symbol && future.symbol != future.underlying_symbol {
                    continue;
                }
                return Err(error.to_string());
            }
            if let RithmicMessage::ResponseGetInstrumentByUnderlying(item) = response.message {
                total += 1;
                if let Some(mut contract) = option_from_underlying_item(&item, &future) {
                    opt_parsed += 1;
                    if contract.expiration_date == 0 {
                        expiry_zero += 1;
                    } else if option_matches_future(&contract, &future) {
                        contract.underlying_symbol = future.symbol.clone();
                        cache.insert_instrument(&contract.symbol, &contract.exchange, &contract);
                        instruments.push(contract);
                    } else {
                        underlying_mismatch += 1;
                    }
                }
            }
        }
        trace.push(format!("{key}:{total}/{opt_parsed}/{underlying_mismatch}/{expiry_zero}"));
        if !instruments.is_empty() || future.symbol == future.underlying_symbol {
            break;
        }
    }

    if instruments.is_empty() {
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as u32)
            .unwrap_or(0);
        let today_start = now_secs.saturating_sub(now_secs % 86_400);
        let prod_opt = (!future.underlying_symbol.is_empty()).then_some(future.underlying_symbol.as_str());
        for (tag, text, product) in [
            ("s0", future.symbol.as_str(), prod_opt),
            ("s1", future.symbol.as_str(), None),
            ("s2", "", prod_opt),
        ] {
            let responses = handle
                .search_symbols(
                    text,
                    Some(&future.exchange),
                    product,
                    Some(request_search_symbols::InstrumentType::FutureOption),
                    Some(request_search_symbols::Pattern::Contains),
                )
                .await;
            let Ok(responses) = responses else {
                trace.push(format!("{tag}:err"));
                continue;
            };
            let mut candidates: Vec<(u32, String, String)> = Vec::new();
            let mut undated: Vec<(String, String)> = Vec::new();
            let mut raw_count = 0usize;
            for response in responses {
                if response.error.is_some() {
                    continue;
                }
                if let RithmicMessage::ResponseSearchSymbols(found) = response.message {
                    raw_count += 1;
                    let Some(sym) = found.symbol.filter(|s| !s.is_empty()) else {
                        continue;
                    };
                    let exch = found
                        .exchange
                        .filter(|e| !e.is_empty())
                        .unwrap_or_else(|| future.exchange.clone());
                    let exp = found
                        .expiration_date
                        .as_deref()
                        .and_then(market_data::date_to_unix)
                        .unwrap_or(0);
                    if exp == 0 {
                        undated.push((sym, exch));
                    } else if exp >= today_start
                        && (future.expiration_date == 0
                            || exp <= future.expiration_date.saturating_add(7 * 86_400))
                    {
                        candidates.push((exp, sym, exch));
                    }
                }
            }
            candidates.sort_unstable();
            candidates.dedup();
            let mut expiries = Vec::new();
            for (exp, _, _) in &candidates {
                if !expiries.contains(exp) {
                    expiries.push(*exp);
                    if expiries.len() >= 2 {
                        break;
                    }
                }
            }
            let keys: Vec<(String, String, u32)> = if !candidates.is_empty() {
                let mut selected = Vec::new();
                for &expiry in &expiries {
                    let series: Vec<_> = candidates
                        .iter()
                        .filter(|(exp, _, _)| *exp == expiry)
                        .collect();
                    if let Some(price) = hint_price.filter(|p| p.is_finite() && *p > 0.0) {
                        let mut calls: Vec<(f64, String, String, u32)> = Vec::new();
                        let mut puts: Vec<(f64, String, String, u32)> = Vec::new();
                        let mut other: Vec<(String, String, u32)> = Vec::new();
                        for &(exp, ref sym, ref exch) in series.iter().copied() {
                            match parse_symbol_option_hint(sym) {
                                (Some(true), Some(k)) => calls.push(((k - price).abs(), sym.clone(), exch.clone(), exp)),
                                (Some(false), Some(k)) => puts.push(((k - price).abs(), sym.clone(), exch.clone(), exp)),
                                _ => other.push((sym.clone(), exch.clone(), exp)),
                            }
                        }
                        if !calls.is_empty() || !puts.is_empty() {
                            calls.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
                            puts.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
                            selected.extend(calls.into_iter().take(40).map(|(_, s, e, exp)| (s, e, exp)));
                            selected.extend(puts.into_iter().take(40).map(|(_, s, e, exp)| (s, e, exp)));
                            selected.extend(other.into_iter().take(20));
                            continue;
                        }
                    }
                    selected.extend(series.into_iter().take(200).map(|(exp, s, e)| (s.clone(), e.clone(), *exp)));
                }
                selected
            } else {
                undated.sort_unstable();
                undated.dedup();
                undated.into_iter().take(200).map(|(s, e)| (s, e, 0)).collect()
            };
            let key_count = keys.len();
            let resolved = resolve_option_instruments(handle, cache, keys, &future).await;
            let res_count = resolved.len();
            for mut contract in resolved {
                if option_matches_future(&contract, &future) {
                    contract.underlying_symbol = future.symbol.clone();
                    cache.insert_instrument(&contract.symbol, &contract.exchange, &contract);
                    instruments.push(contract);
                }
            }
            trace.push(format!("{tag}:{raw_count}/{key_count}/{res_count}"));
            if !instruments.is_empty() {
                break;
            }
        }
    }

    if instruments.is_empty() {
        return Err(format!("No opt {}: {}", future.symbol, trace.join(" ")));
    }
    instruments.sort_unstable_by(|a, b| a.symbol.cmp(&b.symbol));
    instruments.dedup_by(|a, b| a.symbol == b.symbol);
    Ok(instruments)
}

async fn front_month_catalog(
    handle: &RithmicTickerPlantHandle,
    catalog_cache: &CatalogCache,
    exchange: &str,
    underlying: &str,
) -> Result<Vec<MarketInstrument>, String> {
    let lookup = NEXT_CATALOG_LOOKUP.fetch_add(1, Ordering::Relaxed);
    let stage = CatalogStage::start(lookup, "front_month", underlying, exchange);
    if let Some(cached) = catalog_cache.get_front_month(underlying, exchange) {
        stage.finish("cached");
        return Ok(vec![cached]);
    }
    let front = match handle
        .get_front_month_contract(underlying, exchange, false)
        .await
    {
        Ok(front) => front,
        Err(error) => {
            stage.finish("failed");
            return Err(error.to_string());
        }
    };
    if let Some(error) = front.error {
        stage.finish("failed");
        return Err(error.to_string());
    }
    let RithmicMessage::ResponseFrontMonthContract(front) = front.message else {
        stage.finish("empty");
        return Ok(Vec::new());
    };
    let symbol = front.trading_symbol.or(front.symbol).unwrap_or_default();
    let trading_exchange = front
        .trading_exchange
        .or(front.exchange)
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| exchange.to_owned());
    if symbol.is_empty() || trading_exchange.is_empty() {
        stage.finish("empty");
        return Ok(Vec::new());
    }
    stage.finish("ok");
    let stage = CatalogStage::start(lookup, "contract_details", &symbol, &trading_exchange);
    if let Some(cached) = catalog_cache.get_instrument(&symbol, &trading_exchange) {
        stage.finish("cached");
        catalog_cache.insert_front_month(underlying, exchange, &cached);
        return Ok(vec![cached]);
    }
    let result = resolve_catalog_instrument(handle, &symbol, &trading_exchange).await;
    stage.finish(if result.is_ok() { "ok" } else { "failed" });
    let instrument = result?;
    catalog_cache.insert_instrument(&symbol, &trading_exchange, &instrument);
    catalog_cache.insert_front_month(underlying, exchange, &instrument);
    Ok(vec![instrument])
}

async fn enumerate_catalog(
    handle: &RithmicTickerPlantHandle,
    catalog_cache: &CatalogCache,
    user: &str,
    exchange: &str,
    underlying: &str,
    roots_only: bool,
) -> Result<Vec<MarketInstrument>, String> {
    let exchanges = if exchange.is_empty() {
        list_catalog_exchanges(handle, user).await?
    } else {
        vec![exchange.to_owned()]
    };
    let mut products = Vec::new();
    for exchange in exchanges {
        if !underlying.is_empty() {
            products.push((underlying.to_owned(), exchange, String::new()));
            continue;
        }
        for response in handle
            .get_product_codes(Some(&exchange), Some(false))
            .await
            .map_err(|e| e.to_string())?
        {
            if let Some(error) = response.error {
                return Err(error.to_string());
            }
            if let RithmicMessage::ResponseProductCodes(item) = response.message {
                if let Some(product) = item.product_code.filter(|p| !p.is_empty()) {
                    products.push((
                        product,
                        item.exchange.unwrap_or_else(|| exchange.clone()),
                        item.symbol_name.unwrap_or_default(),
                    ));
                }
            }
        }
    }
    products.sort();
    products.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
    let mut instruments = Vec::new();
    let mut keys = HashSet::new();
    let mut unresolved = Vec::new();
    for (product, exchange, description) in products {
        if roots_only {
            instruments.push(MarketInstrument {
                symbol: String::new(),
                exchange,
                underlying_symbol: product,
                description,
                min_price_increment: 0.0,
                price_display_format: -1,
                currency_value_per_increment: 0.0,
                contract_size: 0.0,
                currency: String::new(),
                expiration_date: 0,
                exchange_symbol: String::new(),
                option: None,
            });
            continue;
        }
        for response in handle
            .get_instrument_by_underlying(&product, &exchange, None)
            .await
            .map_err(|e| e.to_string())?
        {
            if let Some(error) = response.error {
                return Err(error.to_string());
            }
            if let RithmicMessage::ResponseGetInstrumentByUnderlying(item) = response.message {
                if item
                    .instrument_type
                    .as_deref()
                    .is_some_and(|kind| !kind.eq_ignore_ascii_case("FUTURE"))
                {
                    continue;
                }
                let Some(symbol) = item.symbol.as_deref().filter(|s| !s.is_empty()) else {
                    continue;
                };
                if symbol.contains('-') || symbol.contains(':') || symbol.contains(' ') {
                    continue;
                }
                let item_exchange = item
                    .exchange
                    .as_deref()
                    .filter(|e| !e.is_empty())
                    .unwrap_or(&exchange);
                if !keys.insert((symbol.to_owned(), item_exchange.to_owned())) {
                    continue;
                }
                if let Some(cached) = catalog_cache.get_instrument(symbol, item_exchange) {
                    instruments.push(cached);
                } else if let Some(instrument) =
                    instrument_from_underlying_item(&item, &exchange, &product)
                {
                    catalog_cache.insert_instrument(symbol, item_exchange, &instrument);
                    instruments.push(instrument);
                } else {
                    unresolved.push((symbol.to_owned(), item_exchange.to_owned()));
                }
            }
        }
    }
    if !unresolved.is_empty() {
        let had_instruments = !instruments.is_empty();
        match resolve_catalog_instruments(handle, catalog_cache, unresolved).await {
            Ok(resolved) => instruments.extend(resolved),
            Err(error) if !had_instruments => return Err(error),
            Err(_) => {}
        }
    }
    instruments.sort_by(|a, b| {
        (&a.exchange, &a.underlying_symbol, &a.symbol).cmp(&(
            &b.exchange,
            &b.underlying_symbol,
            &b.symbol,
        ))
    });
    Ok(instruments)
}

async fn resolve_cached_instrument(
    handle: &RithmicTickerPlantHandle,
    catalog_cache: &CatalogCache,
    symbol: &str,
    exchange: &str,
) -> Result<MarketInstrument, String> {
    if let Some(cached) = catalog_cache.get_instrument(symbol, exchange) {
        return Ok(cached);
    }
    let instrument = resolve_catalog_instrument(handle, symbol, exchange).await?;
    catalog_cache.insert_instrument(symbol, exchange, &instrument);
    Ok(instrument)
}

async fn resolve_catalog_instrument(
    handle: &RithmicTickerPlantHandle,
    symbol: &str,
    exchange: &str,
) -> Result<MarketInstrument, String> {
    if symbol.trim().is_empty() || exchange.trim().is_empty() {
        return Err("Both symbol and exchange are required for Rithmic reference data".to_owned());
    }
    let response = handle
        .get_reference_data(symbol, exchange)
        .await
        .map_err(|error| error.to_string())?;
    if let Some(error) = response.error {
        return Err(error.to_string());
    }
    let RithmicMessage::ResponseReferenceData(reference) = response.message else {
        return Err("Rithmic returned no reference data".to_owned());
    };
    let info = InstrumentInfo::try_from(&reference).map_err(|error| error.to_string())?;
    let option = option_contract(
        reference.put_call_indicator.as_deref(),
        reference.strike_price,
        reference.product_code.as_deref(),
    );
    instrument_from_rithmic(info, option)
}

fn instrument_from_rithmic(
    info: InstrumentInfo,
    option: Option<crate::market_gateway::OptionContract>,
) -> Result<MarketInstrument, String> {
    if option.is_none()
        && info
            .instrument_type
            .as_deref()
            .is_some_and(|value| !value.eq_ignore_ascii_case("FUTURE"))
    {
        return Err(format!(
            "{}.{}, type {:?}, is not a futures contract",
            info.symbol, info.exchange, info.instrument_type
        ));
    }
    let tick_size = info
        .tick_size
        .filter(|value| value.is_finite() && *value > 0.0)
        .ok_or_else(|| format!("{}.{} has no valid tick size", info.symbol, info.exchange))?;
    let point_value = info
        .point_value
        .filter(|value| value.is_finite() && *value > 0.0)
        .unwrap_or(0.0);
    let price_display_format = i32::from(info.price_precision());
    let underlying_symbol = if option.is_some() {
        info.underlying.clone()
    } else {
        info.product_code
            .clone()
            .or_else(|| info.underlying.clone())
    }
    .unwrap_or_else(|| info.symbol.clone());
    Ok(MarketInstrument {
        symbol: info.symbol,
        exchange: info.exchange,
        underlying_symbol,
        description: info.name.unwrap_or_else(|| "Futures contract".to_owned()),
        min_price_increment: tick_size as f32,
        price_display_format,
        currency_value_per_increment: (tick_size * point_value) as f32,
        contract_size: point_value as f32,
        currency: info.currency.unwrap_or_default(),
        expiration_date: info
            .expiration_date
            .as_deref()
            .and_then(market_data::date_to_unix)
            .unwrap_or(0),
        exchange_symbol: info.exchange_symbol.unwrap_or_default(),
        option,
    })
}

/// Re-establish market data after a reconnect. Trade and quote subscriptions
/// are required: their failure aborts the restore so the session reconnects
/// again. Depth-by-Order is best effort: a stream whose snapshot cannot be
/// rebuilt (slow or empty snapshot, rejected subscription) is dropped and
/// reported through the returned warnings, while trades keep flowing so the
/// chart and footprint continue. The DOM degrades to best bid/ask until the
/// terminal requests depth again.
async fn restore_subscriptions(
    handle: &RithmicTickerPlantHandle,
    subscriptions: &HashMap<(u64, u32), (String, String)>,
    depth: &mut HashMap<(u64, u32), DepthSubscription>,
) -> Result<Vec<String>, String> {
    let unique: HashSet<_> = subscriptions.values().cloned().collect();
    for (symbol, exchange) in unique {
        subscribe(handle, &symbol, &exchange).await?;
    }
    let mut warnings = Vec::new();
    let mut failed: HashSet<(String, String)> = HashSet::new();
    let unique_depth: HashSet<_> = depth
        .values()
        .map(|subscription| (subscription.symbol.clone(), subscription.exchange.clone()))
        .collect();
    for (symbol, exchange) in unique_depth {
        let label = format!("depth-by-order restore for {symbol}.{exchange}");
        if let Err(error) = bounded_ack(
            DEPTH_ACK_TIMEOUT,
            &label,
            handle.subscribe_depth_by_order_update(&symbol, &exchange),
        )
        .await
        {
            warnings.push(format!("{label} failed: {error}"));
            failed.insert((symbol, exchange));
        }
    }
    for subscription in depth.values_mut() {
        let key = (subscription.symbol.clone(), subscription.exchange.clone());
        if failed.contains(&key) {
            continue;
        }
        let mut result = refresh_depth_snapshot(handle, subscription).await;
        if result.is_err() {
            // One slow snapshot right after login is common; give it a second try.
            result = refresh_depth_snapshot(handle, subscription).await;
        }
        match result {
            Ok(()) => sync_published_depth(subscription),
            Err(error) => {
                warnings.push(format!(
                    "Depth-by-Order restore for {}.{} failed: {error}; market depth falls back to best bid/ask",
                    subscription.symbol, subscription.exchange
                ));
                failed.insert(key);
            }
        }
    }
    if !failed.is_empty() {
        for (symbol, exchange) in &failed {
            let _ = unsubscribe_depth(handle, symbol, exchange).await;
        }
        depth.retain(|_, subscription| {
            !failed.contains(&(subscription.symbol.clone(), subscription.exchange.clone()))
        });
    }
    Ok(warnings)
}

struct DepthSubscription {
    symbol_id: u32,
    symbol: String,
    exchange: String,
    max_levels: usize,
    mbo_enabled: bool,
    book: OrderBook,
    published_bids: Vec<DepthLevel>,
    published_asks: Vec<DepthLevel>,
    crossed_updates: u16,
}

async fn create_depth_subscription(
    handle: &RithmicTickerPlantHandle,
    symbol_id: u32,
    symbol: String,
    exchange: String,
    tick_size: f64,
    max_levels: usize,
    needs_upstream_subscription: bool,
) -> Result<(DepthSubscription, Vec<DepthLevel>), String> {
    if needs_upstream_subscription {
        let label = format!("depth-by-order subscription for {symbol}.{exchange}");
        bounded_ack(
            DEPTH_ACK_TIMEOUT,
            &label,
            handle.subscribe_depth_by_order_update(&symbol, &exchange),
        )
        .await?;
    }
    let mut subscription = DepthSubscription {
        symbol_id,
        symbol,
        exchange,
        max_levels,
        mbo_enabled: false,
        book: OrderBook::new(tick_size).map_err(|error| error.to_string())?,
        published_bids: Vec::new(),
        published_asks: Vec::new(),
        crossed_updates: 0,
    };
    if let Err(error) = refresh_depth_snapshot(handle, &mut subscription).await {
        if needs_upstream_subscription {
            let _ = unsubscribe_depth(handle, &subscription.symbol, &subscription.exchange).await;
        }
        return Err(error);
    }
    sync_published_depth(&mut subscription);
    let levels = depth_levels(&subscription);
    Ok((subscription, levels))
}

async fn unsubscribe_depth(
    handle: &RithmicTickerPlantHandle,
    symbol: &str,
    exchange: &str,
) -> Result<(), String> {
    let label = format!("depth-by-order unsubscribe for {symbol}.{exchange}");
    bounded_ack(
        DEPTH_UNSUBSCRIBE_TIMEOUT,
        &label,
        handle.unsubscribe_depth_by_order_update(symbol, exchange),
    )
    .await
    .map(|_| ())
}

async fn refresh_depth_snapshot(
    handle: &RithmicTickerPlantHandle,
    subscription: &mut DepthSubscription,
) -> Result<(), String> {
    let responses = match tokio::time::timeout(
        DEPTH_SNAPSHOT_TIMEOUT,
        handle.get_depth_by_order_snapshot(&subscription.symbol, &subscription.exchange),
    )
    .await
    {
        Ok(result) => result.map_err(|error| error.to_string())?,
        Err(_) => {
            return Err(format!(
                "Timed out waiting for the Depth-by-Order snapshot of {}.{} after {}s",
                subscription.symbol,
                subscription.exchange,
                DEPTH_SNAPSHOT_TIMEOUT.as_secs()
            ));
        }
    };
    let mut orders = Vec::new();
    let mut sequence = None;
    for response in responses {
        if let Some(error) = response.error {
            return Err(error.to_string());
        }
        match response.message {
            RithmicMessage::ResponseDepthByOrderSnapshot(snapshot) => {
                sequence = max_sequence(sequence, snapshot.sequence_number);
                let Some(side) = snapshot.depth_side.and_then(rithmic_side) else {
                    continue;
                };
                let Some(price) = snapshot.depth_price else {
                    continue;
                };
                let count = snapshot
                    .exchange_order_id
                    .len()
                    .min(snapshot.depth_size.len());
                for index in 0..count {
                    orders.push(OrderUpdate {
                        action: UpdateAction::New,
                        order_id: snapshot.exchange_order_id[index].clone(),
                        side,
                        price,
                        quantity: snapshot.depth_size[index],
                        priority: snapshot
                            .depth_order_priority
                            .get(index)
                            .copied()
                            .unwrap_or_default(),
                    });
                }
            }
            RithmicMessage::DepthByOrderEndEvent(end) => {
                sequence = max_sequence(sequence, end.sequence_number);
            }
            _ => {}
        }
    }
    if orders.is_empty() {
        return Err("Rithmic returned an empty Depth-by-Order snapshot".to_owned());
    }
    subscription
        .book
        .reset_snapshot(sequence, orders)
        .map_err(|error| error.to_string())
}

fn depth_levels(subscription: &DepthSubscription) -> Vec<DepthLevel> {
    let mut levels = subscription.book.levels(Side::Bid, subscription.max_levels);
    levels.extend(subscription.book.levels(Side::Ask, subscription.max_levels));
    levels
}

fn sync_published_depth(subscription: &mut DepthSubscription) {
    subscription.published_bids = subscription.book.levels(Side::Bid, subscription.max_levels);
    subscription.published_asks = subscription.book.levels(Side::Ask, subscription.max_levels);
    subscription.crossed_updates = 0;
}

fn publishable_depth_changes(
    subscription: &mut DepthSubscription,
) -> Option<Vec<crate::order_book::LevelUpdate>> {
    if subscription.book.is_crossed() {
        subscription.crossed_updates = subscription.crossed_updates.saturating_add(1);
        return None;
    }

    let bids = subscription.book.levels(Side::Bid, subscription.max_levels);
    let asks = subscription.book.levels(Side::Ask, subscription.max_levels);
    let mut changes = diff_levels(&subscription.published_bids, &bids);
    changes.extend(diff_levels(&subscription.published_asks, &asks));
    subscription.published_bids = bids;
    subscription.published_asks = asks;
    subscription.crossed_updates = 0;
    Some(changes)
}

/// Bounded budgets for the upstream acknowledgements of a new subscription.
///
/// Rithmic acknowledges a new subscription slowly once the session is already
/// streaming a heavy Depth-by-Order book, and `rithmic-rs` waits for that
/// acknowledgement without any timeout of its own. Every acknowledgement wait
/// in this file is therefore bounded, and a missing acknowledgement is never
/// treated as a failure: the request is already in flight and the subscription
/// is verified by the market data or snapshot that arrives for it.
const SUBSCRIBE_ACK_TIMEOUT: Duration = Duration::from_secs(3);
const DEPTH_ACK_TIMEOUT: Duration = Duration::from_secs(3);
const DEPTH_UNSUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(3);
const SESSION_STATISTICS_BUDGET: Duration = Duration::from_secs(2);
/// The Depth-by-Order snapshot is one request that streams many parts back. It
/// is much slower than a subscription acknowledgement once a depth stream is
/// live, so it gets a generous bound: failing it degrades the DOM to best
/// bid/ask levels, which must not happen for a merely slow snapshot.
const DEPTH_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(45);
/// How long one subscription waits for its first market data. An acknowledged
/// subscription answers immediately; an unacknowledged one is normally live but
/// its stream starts behind the upstream backlog, so it gets a much longer
/// window instead of being discarded.
const CONFIRMED_SNAPSHOT_DEADLINE: Duration = Duration::from_secs(2);
const UNCONFIRMED_SNAPSHOT_DEADLINE: Duration = Duration::from_secs(25);

async fn subscribe(
    handle: &RithmicTickerPlantHandle,
    symbol: &str,
    exchange: &str,
) -> Result<SubscribeAck, String> {
    let label = format!("market-data subscription for {symbol}.{exchange}");
    let ack = bounded_ack(
        SUBSCRIBE_ACK_TIMEOUT,
        &label,
        handle.subscribe(symbol, exchange),
    )
    .await?;
    subscribe_session_statistics(handle, symbol, exchange).await;
    Ok(match ack {
        Some(_) => SubscribeAck::Confirmed,
        None => SubscribeAck::Unconfirmed,
    })
}

/// Waits for one acknowledgement under a bounded budget.
///
/// `Ok(None)` means no acknowledgement arrived in time. That is a warning, not
/// a failure: the request is already in flight, so the caller verifies the
/// subscription with live data (or a snapshot) instead of discarding it. This
/// is what keeps a symbol subscribed while the session is already streaming:
/// without it a slow acknowledgement throws away a live subscription and blocks
/// the market loop for the whole cleanup budget.
async fn bounded_ack<F>(
    budget: Duration,
    label: &str,
    request: F,
) -> Result<Option<RithmicResponse>, String>
where
    F: std::future::Future<Output = Result<RithmicResponse, RithmicError>>,
{
    match tokio::time::timeout(budget, request).await {
        Ok(Ok(response)) => match response.error {
            Some(error) => Err(error.to_string()),
            None => Ok(Some(response)),
        },
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => {
            eprintln!(
                "[Feed] No acknowledgement for {label} within {}s; the request is in flight, verifying it with live data",
                budget.as_secs()
            );
            Ok(None)
        }
    }
}

/// Statistics permissions can differ from Last/BBO permissions, and their
/// acknowledgements are even slower than the subscription's on a busy session.
/// All three requests are therefore sent concurrently inside one shared budget:
/// each of them already reaches the client as a normal market-data update, so
/// no caller waits for them individually.
async fn subscribe_session_statistics(
    handle: &RithmicTickerPlantHandle,
    symbol: &str,
    exchange: &str,
) {
    let requests = async {
        tokio::join!(
            handle.subscribe_session_prices(symbol, exchange),
            handle.subscribe_open_interest(symbol, exchange),
            handle.subscribe_end_of_day_prices(symbol, exchange),
        )
    };
    match tokio::time::timeout(SESSION_STATISTICS_BUDGET, requests).await {
        Ok((session_prices, open_interest, end_of_day)) => {
            report_optional_statistics("session prices", symbol, exchange, session_prices);
            report_optional_statistics("open interest", symbol, exchange, open_interest);
            report_optional_statistics("end-of-day prices", symbol, exchange, end_of_day);
        }
        Err(_) => eprintln!(
            "[Feed] Optional session statistics for {symbol}.{exchange} were not acknowledged within {}s; the requests are in flight",
            SESSION_STATISTICS_BUDGET.as_secs()
        ),
    }
}

fn report_optional_statistics(
    label: &str,
    symbol: &str,
    exchange: &str,
    result: Result<RithmicResponse, RithmicError>,
) {
    match result {
        Ok(response) if response.error.is_none() => {}
        Ok(response) => eprintln!(
            "[Feed] Optional {label} unavailable for {symbol}.{exchange}: {:?}",
            response.error
        ),
        Err(error) => {
            eprintln!("[Feed] Optional {label} unavailable for {symbol}.{exchange}: {error}")
        }
    }
}

async fn unsubscribe(
    handle: &RithmicTickerPlantHandle,
    symbol: &str,
    exchange: &str,
) -> Result<(), String> {
    let mut first_error = None;
    for result in [
        tokio::time::timeout(Duration::from_secs(3), handle.unsubscribe(symbol, exchange))
            .await
            .map_err(|_| "market-data unsubscribe timed out".to_owned())
            .and_then(|value| value.map_err(|error| error.to_string())),
        tokio::time::timeout(
            Duration::from_secs(3),
            handle.unsubscribe_session_prices(symbol, exchange),
        )
        .await
        .map_err(|_| "session-price unsubscribe timed out".to_owned())
        .and_then(|value| value.map_err(|error| error.to_string())),
        tokio::time::timeout(
            Duration::from_secs(3),
            handle.unsubscribe_open_interest(symbol, exchange),
        )
        .await
        .map_err(|_| "open-interest unsubscribe timed out".to_owned())
        .and_then(|value| value.map_err(|error| error.to_string())),
        tokio::time::timeout(
            Duration::from_secs(3),
            handle.unsubscribe_end_of_day_prices(symbol, exchange),
        )
        .await
        .map_err(|_| "end-of-day unsubscribe timed out".to_owned())
        .and_then(|value| value.map_err(|error| error.to_string())),
    ] {
        let result = result.and_then(|r| r.error.map_or(Ok(()), |e| Err(e.to_string())));
        if let Err(error) = result {
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

fn validate_client_subscription(
    subscriptions: &HashMap<(u64, u32), (String, String)>,
    client_id: u64,
    symbol_id: u32,
    symbol: &str,
    exchange: &str,
) -> Result<(), String> {
    if subscriptions.contains_key(&(client_id, symbol_id)) {
        return Err(format!("SymbolID {symbol_id} is already subscribed"));
    }
    if subscriptions
        .iter()
        .filter(|(key, _)| key.0 == client_id)
        .any(|(_, (s, e))| s.eq_ignore_ascii_case(symbol) && e.eq_ignore_ascii_case(exchange))
    {
        return Err("Symbol/Exchange already has a different SymbolID".to_owned());
    }
    Ok(())
}

async fn capture_market_snapshot(
    handle: &RithmicTickerPlantHandle,
    symbol: &str,
    exchange: &str,
    temporary: bool,
) -> Result<MarketSnapshot, String> {
    let mut receiver = handle.subscription_receiver.resubscribe();
    let result = async {
        let acknowledgement = subscribe(handle, symbol, exchange).await?;
        let wait = match acknowledgement {
            SubscribeAck::Confirmed => CONFIRMED_SNAPSHOT_DEADLINE,
            SubscribeAck::Unconfirmed => UNCONFIRMED_SNAPSHOT_DEADLINE,
        };
        let deadline = tokio::time::Instant::now() + wait;
        let mut quiet = deadline;
        let mut seen = false;
        let mut groups = 0_u8;
        let mut snapshot = MarketSnapshot::default();
        loop {
            match tokio::time::timeout_at(quiet.min(deadline), receiver.recv()).await {
                Ok(Ok(response)) => {
                    if let Some(reason) = connection_loss_reason(&response) {
                        return Err(reason);
                    }
                    if response.error.is_none()
                        && market_data::key(&response.message) == Some((symbol, exchange))
                    {
                        snapshot.apply(&response.message);
                        seen = true;
                        let group = match &response.message {
                            RithmicMessage::LastTrade(_) => 1,
                            RithmicMessage::BestBidOffer(_) => 2,
                            RithmicMessage::TradeStatistics(_) => 4,
                            RithmicMessage::OpenInterest(_) => 8,
                            RithmicMessage::EndOfDayPrices(_) => 16,
                            _ => 0,
                        };
                        if groups & group == 0 {
                            groups |= group;
                            quiet = tokio::time::Instant::now() + Duration::from_millis(150);
                        }
                    }
                }
                Ok(Err(error)) => return Err(format!("Snapshot stream failed: {error}")),
                Err(_) if seen => return Ok(snapshot),
                Err(_) => return Err("No initial market snapshot received from Rithmic".to_owned()),
            }
            if tokio::time::Instant::now() >= deadline {
                return if seen {
                    Ok(snapshot)
                } else {
                    Err("No initial market snapshot received".to_owned())
                };
            }
        }
    }
    .await;
    if temporary || result.is_err() {
        let cleanup = unsubscribe(handle, symbol, exchange).await;
        if result.is_ok() {
            cleanup?;
        }
    }
    result
}

async fn forward_response(
    handle: &RithmicTickerPlantHandle,
    subscriptions: &HashMap<(u64, u32), (String, String)>,
    depth: &mut HashMap<(u64, u32), DepthSubscription>,
    response: RithmicResponse,
    clients: &HashMap<u64, mpsc::Sender<MarketEvent>>,
) {
    if let Some(error) = response.error {
        let error = error.to_string();
        if !error.trim().is_empty() {
            broadcast_all(clients, MarketEvent::FeedError(error)).await;
        }
        return;
    }
    match response.message {
        RithmicMessage::LastTrade(trade) => {
            let (Some(price), Some(size)) = (trade.trade_price, trade.trade_size) else {
                return;
            };
            if size <= 0 {
                return;
            }
            let symbol = trade.symbol.as_deref().unwrap_or_default();
            let exchange = trade.exchange.as_deref().unwrap_or_default();
            let datetime_us = timestamp_us(
                trade.source_ssboe.or(trade.ssboe),
                trade.source_usecs.or(trade.usecs),
                trade.source_nsecs,
            );
            let at_bid_or_ask = match trade.aggressor {
                Some(1) => 2, // Rithmic buy aggressor traded at the ask
                Some(2) => 1, // Rithmic sell aggressor traded at the bid
                _ => 0,
            };
            for (&(client_id, symbol_id), _) in subscriptions
                .iter()
                .filter(|(_, (sub_symbol, sub_exchange))| {
                    sub_symbol == symbol && sub_exchange == exchange
                })
            {
                send_client_event(
                    clients,
                    client_id,
                    MarketEvent::LastTrade {
                        symbol_id,
                        price,
                        volume: size as f64,
                        datetime_us,
                        at_bid_or_ask,
                        is_snapshot: trade.is_snapshot.unwrap_or(false),
                    },
                )
                .await;
            }
        }
        RithmicMessage::BestBidOffer(quote) => {
            let (Some(bid_price), Some(bid_size), Some(ask_price), Some(ask_size)) = (
                quote.bid_price,
                quote.bid_size,
                quote.ask_price,
                quote.ask_size,
            ) else {
                return;
            };
            let symbol = quote.symbol.as_deref().unwrap_or_default();
            let exchange = quote.exchange.as_deref().unwrap_or_default();
            let datetime_us = timestamp_us(quote.ssboe, quote.usecs, None);
            for (&(client_id, symbol_id), _) in subscriptions
                .iter()
                .filter(|(_, (sub_symbol, sub_exchange))| {
                    sub_symbol == symbol && sub_exchange == exchange
                })
            {
                send_client_event(
                    clients,
                    client_id,
                    MarketEvent::BestBidAsk {
                        symbol_id,
                        bid_price,
                        bid_quantity: bid_size.max(0) as f64,
                        ask_price,
                        ask_quantity: ask_size.max(0) as f64,
                        datetime_us,
                    },
                )
                .await;
            }
        }
        RithmicMessage::DepthByOrder(update) => {
            let symbol = update.symbol.as_deref().unwrap_or_default();
            let exchange = update.exchange.as_deref().unwrap_or_default();
            let matching_ids: Vec<_> = depth
                .iter()
                .filter(|(_, subscription)| {
                    subscription.symbol == symbol && subscription.exchange == exchange
                })
                .map(|(&key, _)| key)
                .collect();
            let datetime_us = timestamp_us(
                update.source_ssboe.or(update.ssboe),
                update.source_usecs.or(update.usecs),
                update.source_nsecs,
            );
            for key in matching_ids {
                let client_id = key.0;
                let Some(subscription) = depth.get_mut(&key) else {
                    continue;
                };
                let applied = parse_depth_updates(&update).and_then(|updates| {
                    subscription.book.apply_batch_with_mbo(
                        update.sequence_number,
                        updates,
                        subscription.max_levels,
                    )
                });
                match applied {
                    Ok((_, applied_orders)) => {
                        if subscription.mbo_enabled && !applied_orders.is_empty() {
                            send_client_event(
                                clients,
                                client_id,
                                MarketEvent::MboBatch {
                                    symbol_id: subscription.symbol_id,
                                    orders: applied_orders,
                                    datetime_us,
                                    is_snapshot: false,
                                },
                            )
                            .await;
                        }
                        let Some(changes) = publishable_depth_changes(subscription) else {
                            if subscription.crossed_updates >= 128 {
                                let reason = format!(
                                    "DBO book remained crossed for {} updates; rebuilding one snapshot",
                                    subscription.crossed_updates
                                );
                                send_client_event(clients, client_id, MarketEvent::FeedError(reason))
                                    .await;
                                match refresh_depth_snapshot(handle, subscription).await {
                                    Ok(()) => {
                                        sync_published_depth(subscription);
                                        emit_depth_snapshot(
                                            client_id,
                                            subscription,
                                            clients,
                                            datetime_us,
                                        )
                                        .await;
                                    }
                                    Err(snapshot_error) => {
                                        send_client_event(
                                            clients,
                                            client_id,
                                            MarketEvent::FeedError(format!(
                                                "DBO snapshot rebuild failed: {snapshot_error}"
                                            )),
                                        )
                                        .await;
                                    }
                                }
                            }
                            continue;
                        };
                        let count = changes.len();
                        for (index, change) in changes.into_iter().enumerate() {
                            send_client_event(
                                clients,
                                client_id,
                                MarketEvent::DepthUpdate {
                                    symbol_id: subscription.symbol_id,
                                    update: change,
                                    datetime_us,
                                    is_final: index + 1 == count,
                                },
                            )
                            .await;
                        }
                    }
                    Err(error) => {
                        let reason = format!(
                            "DBO book desynchronized ({error}); update sequence={:?}, book sequence={:?}, actions={:?}, ids={}, prices={}, sizes={}; rebuilding snapshot",
                            update.sequence_number,
                            subscription.book.last_sequence(),
                            update.update_type,
                            update.exchange_order_id.len(),
                            update.depth_price.len(),
                            update.depth_size.len(),
                        );
                        send_client_event(clients, client_id, MarketEvent::FeedError(reason)).await;
                        match refresh_depth_snapshot(handle, subscription).await {
                            Ok(()) => {
                                sync_published_depth(subscription);
                                emit_depth_snapshot(client_id, subscription, clients, datetime_us)
                                    .await;
                            }
                            Err(snapshot_error) => {
                                send_client_event(
                                    clients,
                                    client_id,
                                    MarketEvent::FeedError(format!(
                                        "DBO snapshot rebuild failed: {snapshot_error}"
                                    )),
                                )
                                .await;
                            }
                        }
                    }
                }
            }
        }
        _ => {}
    }
}

async fn emit_depth_snapshot(
    client_id: u64,
    subscription: &DepthSubscription,
    clients: &HashMap<u64, mpsc::Sender<MarketEvent>>,
    datetime_us: i64,
) {
    let levels = depth_levels(subscription);
    let count = levels.len();
    for (index, level) in levels.into_iter().enumerate() {
        send_client_event(
            clients,
            client_id,
            MarketEvent::DepthSnapshotLevel {
                symbol_id: subscription.symbol_id,
                level,
                datetime_us,
                is_first: index == 0,
                is_last: index + 1 == count,
            },
        )
        .await;
    }
    if subscription.mbo_enabled {
        send_client_event(
            clients,
            client_id,
            MarketEvent::MboBatch {
                symbol_id: subscription.symbol_id,
                orders: subscription.book.mbo_snapshot(),
                datetime_us,
                is_snapshot: true,
            },
        )
        .await;
    }
}

fn parse_depth_updates(
    update: &rithmic_rs::rti::DepthByOrder,
) -> Result<Vec<OrderUpdate>, BookError> {
    let mut updates = Vec::with_capacity(update.update_type.len());
    for index in 0..update.update_type.len() {
        let action = match update.update_type[index] {
            1 => UpdateAction::New,
            2 => UpdateAction::Change,
            3 => UpdateAction::Delete,
            _ => continue,
        };
        let order_id = update
            .exchange_order_id
            .get(index)
            .cloned()
            .ok_or(BookError::EmptyOrderId)?;
        let side = update
            .transaction_type
            .get(index)
            .copied()
            .and_then(rithmic_side)
            .unwrap_or(Side::Bid);
        updates.push(OrderUpdate {
            action,
            order_id,
            side,
            price: update.depth_price.get(index).copied().unwrap_or_default(),
            quantity: update.depth_size.get(index).copied().unwrap_or_default(),
            priority: update
                .depth_order_priority
                .get(index)
                .copied()
                .unwrap_or_default(),
        });
    }
    Ok(updates)
}

fn rithmic_side(value: i32) -> Option<Side> {
    match value {
        1 => Some(Side::Bid),
        2 => Some(Side::Ask),
        _ => None,
    }
}

fn max_sequence(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

fn timestamp_us(seconds: Option<i32>, microseconds: Option<i32>, nanoseconds: Option<i32>) -> i64 {
    let seconds = i64::from(seconds.unwrap_or_default());
    let fraction = nanoseconds
        .map(|value| i64::from(value.clamp(0, 999_999_999)) / 1_000)
        .unwrap_or_else(|| i64::from(microseconds.unwrap_or_default().clamp(0, 999_999)));
    seconds.saturating_mul(1_000_000).saturating_add(fraction)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_metadata_preserves_expiry_and_does_not_invent_currency_or_value() {
        let mut info = InstrumentInfo::default();
        info.symbol = "ESU6".into();
        info.exchange = "CME".into();
        info.tick_size = Some(0.25);
        info.expiration_date = Some("2026-09-18".into());
        info.exchange_symbol = Some("EXCHANGE-ESU6".into());
        let item = instrument_from_rithmic(info, None).unwrap();
        assert_eq!(
            item.expiration_date,
            market_data::date_to_unix("20260918").unwrap()
        );
        assert_eq!(item.exchange_symbol, "EXCHANGE-ESU6");
        assert!(item.currency.is_empty());
        assert_eq!(item.contract_size, 0.0);
        assert_eq!(item.currency_value_per_increment, 0.0);
    }

    #[test]
    fn symbol_subscription_cannot_change_ids_until_unsubscribed() {
        let mut subscriptions =
            HashMap::from([((1_u64, 7_u32), ("ESU6".to_owned(), "CME".to_owned()))]);
        assert!(validate_client_subscription(&subscriptions, 1, 8, "ESU6", "CME").is_err());
        assert!(validate_client_subscription(&subscriptions, 1, 7, "NQU6", "CME").is_err());
        assert!(validate_client_subscription(&subscriptions, 1, 8, "NQU6", "CME").is_ok());
        assert!(validate_client_subscription(&subscriptions, 2, 7, "ESU6", "CME").is_ok());
        subscriptions.remove(&(1, 7));
        assert!(validate_client_subscription(&subscriptions, 1, 8, "ESU6", "CME").is_ok());
    }

    #[test]
    fn converts_rithmic_epoch_parts_to_dtc_microseconds() {
        assert_eq!(timestamp_us(Some(10), Some(123_456), None), 10_123_456);
        assert_eq!(timestamp_us(Some(10), None, Some(123_456_789)), 10_123_456);
    }

    #[test]
    fn generated_mac_is_not_a_hardware_mac() {
        let mac = synthetic_mac();
        let first = u8::from_str_radix(&mac[..2], 16).unwrap();
        assert_eq!(first & 0x01, 0);
        assert_eq!(first & 0x02, 0x02);
    }

    #[test]
    fn micro_futures_are_explicit_priority_catalog_products() {
        assert!(PRIORITY_CATALOG_PRODUCTS.contains(&("MES", "CME")));
        assert!(PRIORITY_CATALOG_PRODUCTS.contains(&("MNQ", "CME")));
        assert!(catalog_product_priority("MES", "ES") < catalog_product_priority("6A", "ES"));
    }

    #[test]
    fn recognizes_rithmic_connection_health_signals() {
        assert!(is_connection_loss(&RithmicMessage::ConnectionError, None));
        assert!(is_connection_loss(&RithmicMessage::HeartbeatTimeout, None));
        assert!(is_connection_loss(
            &RithmicMessage::HeartbeatTimeout,
            Some(&RithmicError::HeartbeatTimeout)
        ));
    }

    #[test]
    fn catalog_cache_reuses_resolved_instruments_across_requests() {
        let cache = CatalogCache::default();
        assert!(cache.get_instrument("ESZ6", "CME").is_none());

        let mut info = InstrumentInfo::default();
        info.symbol = "ESZ6".into();
        info.exchange = "CME".into();
        info.tick_size = Some(0.25);
        let instrument = instrument_from_rithmic(info, None).unwrap();
        cache.insert_instrument("esz6", "cme", &instrument);

        assert_eq!(
            cache
                .get_instrument("ESZ6", "CME")
                .unwrap()
                .min_price_increment,
            0.25
        );

        let mut root = instrument.clone();
        root.symbol.clear();
        root.underlying_symbol = "NQ".into();
        let mut nq = instrument;
        nq.symbol = "NQZ6".into();
        cache.store_catalog(vec![root, nq]);
        assert_eq!(
            cache.get_instrument("nqz6", "cme").unwrap().symbol,
            "NQZ6"
        );
        assert!(cache.get_instrument("", "CME").is_none());
    }

    #[test]
    fn builds_instrument_directly_from_underlying_response_when_tick_size_present() {
        let mut item = ResponseGetInstrumentByUnderlying::default();
        item.symbol = Some("GCZ6".into());
        item.exchange = Some("COMEX".into());
        item.symbol_name = Some("Gold Futures".into());
        item.instrument_type = Some("Future".into());
        item.min_qprice_change = Some(0.1);
        item.single_point_value = Some(100.0);
        item.currency = Some("USD".into());

        let parsed = instrument_from_underlying_item(&item, "COMEX", "GC").unwrap();
        assert_eq!(parsed.symbol, "GCZ6");
        assert_eq!(parsed.exchange, "COMEX");
        assert_eq!(parsed.underlying_symbol, "GC");
        assert_eq!(parsed.min_price_increment, 0.1);
        assert_eq!(parsed.contract_size, 100.0);

        item.min_qprice_change = None;
        assert!(instrument_from_underlying_item(&item, "COMEX", "GC").is_none());

        item.min_qprice_change = Some(0.1);
        item.instrument_type = Some("Future Option".into());
        assert!(instrument_from_underlying_item(&item, "COMEX", "GC").is_none());
    }

    #[test]
    fn parses_option_symbol_hints_and_matches_future_expiries() {
        assert_eq!(parse_symbol_option_hint("ESZ6 C7100"), (Some(true), Some(7100.0)));
        assert_eq!(parse_symbol_option_hint("ESZ6 P7095"), (Some(false), Some(7095.0)));
        assert_eq!(parse_symbol_option_hint("ESZ6"), (None, None));

        let mut future_info = InstrumentInfo::default();
        future_info.symbol = "ESZ6".into();
        future_info.exchange = "CME".into();
        future_info.product_code = Some("ES".into());
        future_info.tick_size = Some(0.25);
        future_info.point_value = Some(50.0);
        future_info.expiration_date = Some("20261218".into());
        let future = instrument_from_rithmic(future_info, None).unwrap();

        let mut opt_info = InstrumentInfo::default();
        opt_info.symbol = "ESZ6 C7100".into();
        opt_info.exchange = "CME".into();
        opt_info.underlying = Some("ESZ6".into());
        opt_info.product_code = Some("ES".into());
        opt_info.tick_size = Some(f64::from(future.min_price_increment));
        opt_info.point_value = Some(50.0);
        opt_info.expiration_date = Some("20261218".into());
        let option = instrument_from_rithmic(
            opt_info,
            option_contract(Some("Call"), Some(7100.0), Some("ES")),
        )
        .unwrap();
        assert!(option_matches_future(&option, &future));
    }
}
