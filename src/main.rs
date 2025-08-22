use clap::Parser;
use log::{error, info};
use std::process;

mod config;
mod game;
mod influx;
mod server;

use config::Config;
use game::GameServer;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Config file path
    #[arg(short, long, default_value = "config.toml")]
    config: String,
}

#[tokio::main]
async fn main() {
    // Inizializza il logger
    env_logger::init();

    // Parsa gli argomenti CLI
    let args = Args::parse();

    info!("Avvio del server KeepAlive...");

    // Carica la configurazione
    let config = match Config::load(&args.config) {
        Ok(config) => {
            info!("Configurazione caricata da {}", args.config);
            config
        }
        Err(e) => {
            error!("Errore nel caricamento della configurazione: {}", e);
            process::exit(1);
        }
    };

    // Crea e avvia il server di gioco
    let game_server = match GameServer::new(config).await {
        Ok(server) => server,
        Err(e) => {
            error!("Errore nella creazione del server: {}", e);
            process::exit(1);
        }
    };

    if let Err(e) = game_server.run().await {
        error!("Errore durante l'esecuzione del server: {}", e);
        process::exit(1);
    }
}
