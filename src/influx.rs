use crate::config::InfluxConfig;
use anyhow::Result;
use chrono::{DateTime, Utc};
use influxdb::{Client, InfluxDbWriteable, ReadQuery};
use log::{error, info};
use serde::Serialize;

#[derive(InfluxDbWriteable, Serialize)]
pub struct ConnectionEvent {
    pub time: DateTime<Utc>,
    #[influxdb(tag)]
    pub nickname: String,
    #[influxdb(tag)]
    pub port: u16,
    pub connected: bool,
}

pub struct InfluxManager {
    client: Client,
    config: InfluxConfig,
}

impl InfluxManager {
    pub async fn new(config: InfluxConfig) -> Result<Self> {
        let client = if let (Some(username), Some(password)) =
            (config.username.as_ref(), config.password.as_ref())
        {
            Client::new(config.url.clone(), config.database.clone()).with_auth(username, password)
        } else {
            Client::new(config.url.clone(), config.database.clone())
        };

        let manager = Self { client, config };

        // Create database if it doesn't exist
        if let Err(e) = manager.create_database_if_not_exists().await {
            error!("Errore nella creazione del database: {}", e);
        }

        Ok(manager)
    }

    async fn create_database_if_not_exists(&self) -> Result<()> {
        // First, try to connect without specifying a database
        let admin_client = if let (Some(username), Some(password)) =
            (self.config.username.as_ref(), self.config.password.as_ref())
        {
            Client::new(self.config.url.clone(), "").with_auth(username, password)
        } else {
            Client::new(self.config.url.clone(), "")
        };

        // Check if database exists
        let query = ReadQuery::new("SHOW DATABASES");
        match admin_client.query(&query).await {
            Ok(result) => {
                // Parse the result to check if our database exists
                let result_str = result.to_string();
                if result_str.contains(&format!("\"{}\"", self.config.database)) {
                    info!("Database '{}' già esistente", self.config.database);
                    return Ok(());
                }

                // Database doesn't exist, create it
                self.create_database(&admin_client).await
            }
            Err(e) => {
                error!("Errore nel controllo del database: {}", e);
                Err(anyhow::anyhow!(
                    "Impossibile verificare l'esistenza del database: {}",
                    e
                ))
            }
        }
    }

    async fn create_database(&self, admin_client: &Client) -> Result<()> {
        let create_query = format!("CREATE DATABASE \"{}\"", self.config.database);
        let query = ReadQuery::new(create_query);

        match admin_client.query(&query).await {
            Ok(_) => {
                info!("Database '{}' creato con successo", self.config.database);
                Ok(())
            }
            Err(e) => {
                error!("Errore nella creazione del database: {}", e);
                Err(anyhow::anyhow!("Impossibile creare il database: {}", e))
            }
        }
    }

    pub async fn record_heartbeat(&self, nickname: &str, port: u16) -> Result<()> {
        let event = ConnectionEvent {
            time: Utc::now(),
            nickname: nickname.to_string(),
            port,
            connected: true,
        };

        self.send_event(event).await
    }

    async fn send_event(&self, event: ConnectionEvent) -> Result<()> {
        let query = event.into_query(&self.config.measurement);

        match self.client.query(&query).await {
            Ok(_) => Ok(()),
            Err(e) => {
                error!("Errore di connessione a InfluxDB: {}", e);
                Err(anyhow::anyhow!("Errore di scrittura su InfluxDB: {}", e))
            }
        }
    }

    pub async fn health_check(&self) -> Result<()> {
        let query = ReadQuery::new("SHOW DATABASES");
        match self.client.query(&query).await {
            Ok(_) => {
                info!("Connessione a InfluxDB verificata");
                Ok(())
            }
            Err(e) => {
                error!("Errore nella connessione a InfluxDB: {}", e);
                Err(anyhow::anyhow!("InfluxDB non disponibile"))
            }
        }
    }
}
