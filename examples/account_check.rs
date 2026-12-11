use rithmic_dtc_bridge::identity::synthetic_mac;
use rithmic_rs::{LoginConfig, RithmicAccount, RithmicConfig, RithmicEnv, ConnectStrategy, RithmicOrderPlant, rti::messages::RithmicMessage};

#[tokio::main]
async fn main() {
    if let Err(error) = verify().await {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

async fn verify() -> Result<(), Box<dyn std::error::Error>> {
    let config = RithmicConfig::from_env(RithmicEnv::Demo)?;
    let plant = RithmicOrderPlant::connect(&config, ConnectStrategy::Simple).await?;
    let handle = plant.get_handle(&RithmicAccount::new("", "", ""));
    let mut login = LoginConfig::default();
    login.mac_addr = Some(vec![synthetic_mac()]);
    handle.login_with_config(login).await?;
    let list = handle.get_account_list().await?;
    let ids: Vec<_> = list.into_iter().filter_map(|r| match r.message {
        RithmicMessage::ResponseAccountList(a) if r.error.is_none() => Some([a.account_id?, a.fcm_id?, a.ib_id?]),
        _ => None,
    }).collect();
    println!("ACCOUNTS_JSON={}", serde_json::to_string(&ids)?);
    let _ = handle.disconnect().await;
    Ok(())
}
