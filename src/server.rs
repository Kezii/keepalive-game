use crate::config::ServerConfig;
use crate::influx::InfluxManager;
use anyhow::Result;
use log::{debug, error, info, trace, warn};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

/// Dimensione massima del nickname in caratteri
const MAX_NICKNAME_LENGTH: usize = 32;

pub struct GameServer {
    config: ServerConfig,
    influx_manager: Arc<InfluxManager>,
    occupied_ports: Arc<Mutex<HashMap<u16, String>>>,
}

impl GameServer {
    /// Valida un nickname per sicurezza
    /// - Massimo 32 caratteri
    /// - Solo caratteri ASCII stampabili (32-126)
    /// - Non può essere vuoto
    fn validate_nickname(nickname: &str) -> bool {
        if nickname.is_empty() || nickname.len() > MAX_NICKNAME_LENGTH {
            return false;
        }

        // Verifica che tutti i caratteri siano ASCII stampabili
        nickname.chars().all(|c| {
            let byte = c as u8;
            byte >= 32 && byte <= 126
        })
    }

    /// Legge un nickname in modo sicuro con buffer statico
    async fn read_nickname_safe(socket: &mut TcpStream, addr: SocketAddr) -> Result<String> {
        let mut buffer = [0u8; MAX_NICKNAME_LENGTH + 10]; // +10 per newline e margine

        // Legge fino al newline o fino a riempire il buffer
        let mut position = 0;
        loop {
            if position >= MAX_NICKNAME_LENGTH {
                warn!("Nickname troppo lungo ricevuto da {}: buffer pieno", addr);
                return Err(anyhow::anyhow!("Nickname troppo lungo"));
            }

            let mut byte_buffer = [0u8; 1];
            match socket.read_exact(&mut byte_buffer).await {
                Ok(_) => {
                    let byte = byte_buffer[0];
                    buffer[position] = byte;
                    position += 1;

                    if byte == b'\n' {
                        break;
                    }
                }
                Err(e) => {
                    error!("Errore nella lettura del nickname da {}: {}", addr, e);
                    return Err(e.into());
                }
            }
        }

        // Converte in stringa e valida
        let nickname = String::from_utf8_lossy(&buffer[..position])
            .trim()
            .to_string();

        if !Self::validate_nickname(&nickname) {
            debug!("Nickname non valido ricevuto da {}: '{}'", addr, nickname);
            return Err(anyhow::anyhow!("Nickname non valido"));
        }

        Ok(nickname)
    }

    pub async fn new(config: crate::config::Config) -> Result<Self> {
        let influx_manager = InfluxManager::new(config.influxdb).await?;

        Ok(Self {
            config: config.server,
            influx_manager: Arc::new(influx_manager),
            occupied_ports: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub async fn run(&self) -> Result<()> {
        info!(
            "Avvio del server su {}:{}",
            self.config.host, self.config.port_start
        );

        // Verifica connessione InfluxDB - CRITICA
        if let Err(e) = self.influx_manager.health_check().await {
            error!("InfluxDB non disponibile - server in arresto: {}", e);
            return Err(anyhow::anyhow!("InfluxDB non disponibile: {}", e));
        }

        info!("Connessione a InfluxDB verificata - server operativo");

        // Crea i listener per tutte le porte
        let mut listeners = Vec::new();

        for port_offset in 0..self.config.num_ports {
            let port = self.config.port_start + port_offset;
            let addr = format!("{}:{}", self.config.host, port);

            match TcpListener::bind(&addr).await {
                Ok(listener) => {
                    trace!("Listener attivo su {}", addr);
                    listeners.push((port, listener));
                }
                Err(e) => {
                    error!("Impossibile aprire la porta {}: {}", port, e);
                }
            }
        }

        info!("Server avviato con {} porte", listeners.len());

        // Crea un task globale per l'heartbeat di tutti i giocatori
        let heartbeat_influx_manager = self.influx_manager.clone();
        let heartbeat_occupied_ports = self.occupied_ports.clone();

        let heartbeat_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
            loop {
                interval.tick().await;

                // Legge tutte le porte occupate e invia heartbeat
                let ports_to_heartbeat = {
                    let ports = heartbeat_occupied_ports.lock().await;
                    ports.clone() // Clona per non tenere il lock
                };

                for (port, nickname) in ports_to_heartbeat {
                    if let Err(e) = heartbeat_influx_manager
                        .record_heartbeat(&nickname, port)
                        .await
                    {
                        error!(
                            "Errore nell'invio heartbeat per {} su porta {}: {}",
                            nickname, port, e
                        );
                    } else {
                        trace!("Heartbeat inviato per {} su porta {}", nickname, port);
                    }
                }
            }
        });

        // Gestisce le connessioni su tutte le porte
        let mut handles = Vec::new();

        for (port, listener) in listeners {
            let occupied_ports = self.occupied_ports.clone();

            let handle = tokio::spawn(async move {
                Self::handle_port(listener, port, occupied_ports).await;
            });

            handles.push(handle);
        }

        // Aggiunge il task di heartbeat globale
        handles.push(heartbeat_handle);

        // Attende che tutti i listener terminino
        for handle in handles {
            let _ = handle.await;
        }

        Ok(())
    }

    async fn handle_port(
        listener: TcpListener,
        port: u16,
        occupied_ports: Arc<Mutex<HashMap<u16, String>>>,
    ) {
        loop {
            match listener.accept().await {
                Ok((socket, addr)) => {
                    debug!("Nuova connessione su porta {} da {}", port, addr);

                    let occupied_ports = occupied_ports.clone();

                    tokio::spawn(async move {
                        Self::handle_connection(socket, addr, port, occupied_ports).await;
                    });
                }
                Err(e) => {
                    error!("Errore nell'accettare connessione su porta {}: {}", port, e);
                }
            }
        }
    }

    async fn handle_connection(
        mut socket: TcpStream,
        addr: SocketAddr,
        port: u16,
        occupied_ports: Arc<Mutex<HashMap<u16, String>>>,
    ) {
        // Legge il nickname dal client con protezione contro DoS
        let nickname = match Self::read_nickname_safe(&mut socket, addr).await {
            Ok(nickname) => nickname,
            Err(_) => {
                let _ = socket.write_all(b"ERR\n").await;
                return;
            }
        };

        // Verifica se la porta è già occupata
        let port_available = {
            let ports = occupied_ports.lock().await;
            !ports.contains_key(&port)
        };

        if !port_available {
            trace!(
                "Porta {} già occupata, rifiuto connessione da {}",
                port,
                nickname
            );
            return;
        }

        // Occupa la porta
        {
            let mut ports = occupied_ports.lock().await;
            ports.insert(port, nickname.clone());
            info!("Porta {} occupata da {}", port, nickname);
        }

        info!("Giocatore {} connesso alla porta {}", nickname, port);

        // Invia conferma al client
        let _ = socket.write_all(b"OK\n").await;

        // Mantiene la connessione attiva
        let mut buffer = [0; 1];
        loop {
            // Usa un timeout per rilevare meglio le disconnessioni
            match tokio::time::timeout(
                std::time::Duration::from_secs(1),
                socket.read_exact(&mut buffer),
            )
            .await
            {
                Ok(Ok(_)) => {
                    // Client invia dati, li ignoriamo ma manteniamo la connessione
                    continue;
                }
                Ok(Err(_)) => {
                    // Errore di lettura, connessione chiusa
                    break;
                }
                Err(_) => {
                    // Timeout - verifica se la connessione è ancora aperta
                    // Prova a leggere un byte per verificare lo stato della connessione
                    match socket.try_read(&mut buffer) {
                        Ok(0) => {
                            // Connessione chiusa dal client (EOF)
                            break;
                        }
                        Ok(_) => {
                            // Ci sono dati disponibili, continua
                            continue;
                        }
                        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            // Nessun dato disponibile, ma connessione ancora aperta
                            continue;
                        }
                        Err(_) => {
                            // Errore, connessione chiusa
                            break;
                        }
                    }
                }
            }
        }

        // Libera la porta
        let freed_nickname = {
            let mut ports = occupied_ports.lock().await;
            ports.remove(&port)
        };

        if let Some(occupant) = freed_nickname {
            info!("Porta {} liberata da {}", port, occupant);
        } else {
            warn!("Porta {} non occupata", port);
        }
        debug!("Giocatore disconnesso dalla porta {}", port);
    }
}
