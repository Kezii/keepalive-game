use crate::config::Config;
use crate::server::GameServer as ServerGameServer;

pub struct GameServer {
    inner: ServerGameServer,
}

impl GameServer {
    pub async fn new(config: Config) -> anyhow::Result<Self> {
        let inner = ServerGameServer::new(config).await?;
        Ok(Self { inner })
    }

    pub async fn run(&self) -> anyhow::Result<()> {
        self.inner.run().await
    }
}
