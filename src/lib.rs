use async_trait::async_trait;
use packet_core::Result as CoreResult;
use packet_transport::{
    connect_timeout, connection_failed, reconnect_failed, ReceiveAction, Result, Transport,
    TransportConfig, TransportError,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

#[cfg(windows)]
#[allow(unused_imports)]
use std::os::windows::io::AsRawSocket;

struct SendCallback(*mut (dyn FnMut(&[u8]) -> CoreResult<ReceiveAction> + Send));
unsafe impl Send for SendCallback {}
unsafe impl Sync for SendCallback {}

const DEFAULT_TCP_PORT: u16 = 8080;

#[derive(Debug, Clone)]
pub struct TcpTransportConfig {
    pub address: Option<String>,
    pub port: Option<u16>,
    pub bind_address: Option<String>,
    pub connect_timeout_ms: u64,
    pub retry_count: u32,
    pub retry_delay_ms: u64,
    pub keepalive_enabled: bool,
    pub keepalive_interval_sec: u64,
    pub keepalive_probes: u32,
    pub keepalive_probe_interval_sec: u64,
    pub max_connections: u32,
    pub nagle_enabled: bool,
}

impl Default for TcpTransportConfig {
    fn default() -> Self {
        Self {
            address: None,
            port: None,
            bind_address: None,
            connect_timeout_ms: 5000,
            retry_count: 3,
            retry_delay_ms: 1000,
            keepalive_enabled: true,
            keepalive_interval_sec: 60,
            keepalive_probes: 3,
            keepalive_probe_interval_sec: 10,
            max_connections: 100,
            nagle_enabled: false,
        }
    }
}

impl TransportConfig for TcpTransportConfig {
    fn from_options(opts: &HashMap<String, String>) -> Result<Self>
    where
        Self: Sized,
    {
        let mut config = Self::default();
        if let Some(v) = opts.get("address") {
            config.address = Some(v.clone());
        }
        if let Some(v) = opts.get("port") {
            config.port = v.parse().ok();
        }
        if let Some(v) = opts.get("bind_address") {
            config.bind_address = Some(v.clone());
        }
        config.connect_timeout_ms = opts
            .get("connect_timeout_ms")
            .and_then(|v| v.parse().ok())
            .unwrap_or(5000);
        config.retry_count = opts
            .get("retry_count")
            .and_then(|v| v.parse().ok())
            .unwrap_or(3);
        config.retry_delay_ms = opts
            .get("retry_delay_ms")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000);
        config.keepalive_enabled = opts
            .get("keepalive_enabled")
            .map(|v| v == "true")
            .unwrap_or(true);
        config.keepalive_interval_sec = opts
            .get("keepalive_interval_sec")
            .and_then(|v| v.parse().ok())
            .unwrap_or(60);
        config.keepalive_probes = opts
            .get("keepalive_probes")
            .and_then(|v| v.parse().ok())
            .unwrap_or(3);
        config.keepalive_probe_interval_sec = opts
            .get("keepalive_probe_interval_sec")
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);
        config.max_connections = opts
            .get("max_connections")
            .and_then(|v| v.parse().ok())
            .unwrap_or(100);
        config.nagle_enabled = opts
            .get("nagle_enabled")
            .map(|v| v == "true")
            .unwrap_or(false);
        Ok(config)
    }

    fn to_options(&self) -> HashMap<String, String> {
        let mut opts = HashMap::new();
        if let Some(ref addr) = self.address {
            opts.insert("address".to_string(), addr.clone());
        }
        if let Some(port) = self.port {
            opts.insert("port".to_string(), port.to_string());
        }
        if let Some(ref bind) = self.bind_address {
            opts.insert("bind_address".to_string(), bind.clone());
        }
        opts.insert(
            "connect_timeout_ms".to_string(),
            self.connect_timeout_ms.to_string(),
        );
        opts.insert("retry_count".to_string(), self.retry_count.to_string());
        opts.insert(
            "retry_delay_ms".to_string(),
            self.retry_delay_ms.to_string(),
        );
        opts.insert(
            "keepalive_enabled".to_string(),
            self.keepalive_enabled.to_string(),
        );
        opts.insert(
            "keepalive_interval_sec".to_string(),
            self.keepalive_interval_sec.to_string(),
        );
        opts.insert(
            "keepalive_probes".to_string(),
            self.keepalive_probes.to_string(),
        );
        opts.insert(
            "keepalive_probe_interval_sec".to_string(),
            self.keepalive_probe_interval_sec.to_string(),
        );
        opts.insert(
            "max_connections".to_string(),
            self.max_connections.to_string(),
        );
        opts.insert("nagle_enabled".to_string(), self.nagle_enabled.to_string());
        opts
    }
}

#[derive(Debug)]
pub enum TcpTransport {
    Client {
        stream: Option<TcpStream>,
        config: Option<TcpTransportConfig>,
    },
    Server {
        listener: Option<TcpListener>,
        config: Option<TcpTransportConfig>,
    },
}

impl TcpTransport {
    pub fn new() -> Self {
        Self::Client {
            stream: None,
            config: None,
        }
    }

    pub fn new_server() -> Self {
        Self::Server {
            listener: None,
            config: None,
        }
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        match self {
            TcpTransport::Client { stream, .. } => {
                stream.as_ref().and_then(|s| s.local_addr().ok())
            }
            TcpTransport::Server { listener, .. } => {
                listener.as_ref().and_then(|l| l.local_addr().ok())
            }
        }
    }

    pub fn target_addr(&self) -> Option<SocketAddr> {
        match self {
            TcpTransport::Client { config, .. } => {
                config.as_ref().and_then(|c| resolve_socket_addr(c).ok())
            }
            _ => None,
        }
    }

    async fn connect_client(config: &TcpTransportConfig, target: SocketAddr) -> Result<TcpStream> {
        let timeout_duration = Duration::from_millis(config.connect_timeout_ms);

        let mut last_error = None;

        for attempt in 0..=config.retry_count {
            if attempt > 0 {
                tracing::info!(
                    "TCP reconnect attempt {}/{} to {}",
                    attempt,
                    config.retry_count,
                    target
                );
                tokio::time::sleep(Duration::from_millis(config.retry_delay_ms)).await;
            }

            match timeout(timeout_duration, TcpStream::connect(target)).await {
                Ok(Ok(stream)) => {
                    tracing::info!("TCP connected to {}", target);
                    return Ok(stream);
                }
                Ok(Err(e)) => {
                    last_error = Some(e.to_string());
                    tracing::warn!("TCP connection failed to {}: {}", target, e);
                }
                Err(_) => {
                    last_error = Some(format!("timeout after {}ms", config.connect_timeout_ms));
                    tracing::warn!(
                        "TCP connection timeout to {} after {}ms",
                        target,
                        config.connect_timeout_ms
                    );
                }
            }
        }

        if config.retry_count > 0 {
            Err(reconnect_failed(
                config.retry_count,
                last_error.unwrap_or_else(|| "unknown".to_string()),
            ))
        } else {
            Err(connect_timeout(
                target.to_string(),
                config.connect_timeout_ms,
            ))
        }
    }
}

fn resolve_socket_addr(config: &TcpTransportConfig) -> Result<SocketAddr> {
    let addr = config
        .address
        .as_ref()
        .ok_or_else(|| TransportError::MissingConfig {
            field: "address".to_string(),
        })?;
    let port = config.port.unwrap_or(DEFAULT_TCP_PORT);
    format!("{}:{}", addr, port)
        .parse::<SocketAddr>()
        .map_err(|e| TransportError::InvalidConfig {
            field: "address".to_string(),
            message: e.to_string(),
        })
}

#[async_trait]
impl Transport for TcpTransport {
    type Config = TcpTransportConfig;

    async fn initialize(&mut self, config: &Self::Config) -> Result<()> {
        match self {
            TcpTransport::Client {
                stream,
                config: stored_cfg,
            } => {
                let target = resolve_socket_addr(config)?;

                let s = Self::connect_client(config, target)
                    .await
                    .map_err(|e| connection_failed(target.to_string(), e.to_string()))?;

                *stream = Some(s);
                *stored_cfg = Some(config.clone());
            }
            TcpTransport::Server {
                listener,
                config: stored_cfg,
            } => {
                let bind_addr_str = config.bind_address.as_deref().unwrap_or("0.0.0.0:0");

                let bind_addr: SocketAddr = bind_addr_str.parse::<SocketAddr>().map_err(
                    |e: std::net::AddrParseError| TransportError::InvalidConfig {
                        field: "bind_address".to_string(),
                        message: e.to_string(),
                    },
                )?;

                let l = TcpListener::bind(bind_addr)
                    .await
                    .map_err(|e| connection_failed(bind_addr.to_string(), e.to_string()))?;

                tracing::info!("TCP server listening on {}", l.local_addr()?);

                *listener = Some(l);
                *stored_cfg = Some(config.clone());
            }
        }

        Ok(())
    }

    async fn send(&mut self, data: &[u8]) -> Result<()> {
        match self {
            TcpTransport::Client { stream, config } => {
                let _retry_count = config.as_ref().map(|c| c.retry_count).unwrap_or(0);

                let s = stream.as_mut().ok_or(TransportError::NotInitialized)?;

                match s.write_all(data).await {
                    Ok(()) => Ok(()),
                    Err(e) => {
                        let err_msg = e.to_string();
                        tracing::error!("TCP send failed: {}", err_msg);
                        Err(TransportError::Send { message: err_msg })
                    }
                }
            }
            _ => Err(TransportError::InvalidConfig {
                field: "mode".to_string(),
                message: "send only available for client mode".to_string(),
            }),
        }
    }

    async fn receive(
        &mut self,
        callback: Box<dyn FnMut(&[u8]) -> CoreResult<ReceiveAction> + Send>,
    ) -> Result<()> {
        // Erase lifetime for async-safe raw pointer usage
        type ErasedFn = dyn for<'a> FnMut(&'a [u8]) -> CoreResult<ReceiveAction> + Send;
        let erased: Box<ErasedFn> = unsafe { std::mem::transmute(callback) };
        let raw = SendCallback(Box::into_raw(erased));

        match self {
            TcpTransport::Client { stream, .. } => {
                let s = stream.as_mut().ok_or(TransportError::NotInitialized)?;
                let mut buf = vec![0u8; 65535];
                loop {
                    let result = s.read(&mut buf).await;
                    match result {
                        Ok(0) => {
                            tracing::info!("TCP connection closed by peer");
                            break;
                        }
                        Ok(len) => {
                            let cb = unsafe { &mut *raw.0 };
                            if cb(&buf[..len]).is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            return Err(TransportError::Receive {
                                message: e.to_string(),
                            });
                        }
                    }
                }
            }
            TcpTransport::Server { listener, config } => {
                let l = listener.as_ref().ok_or(TransportError::NotInitialized)?;
                let server_config = config.as_ref().ok_or(TransportError::NotInitialized)?;
                let (mut stream, peer_addr) = l
                    .accept()
                    .await
                    .map_err(|e| connection_failed("accept".to_string(), e.to_string()))?;
                tracing::info!(
                    "TCP server accepted connection from {} (max: {})",
                    peer_addr,
                    server_config.max_connections
                );
                let mut buf = vec![0u8; 65535];
                loop {
                    let result = stream.read(&mut buf).await;
                    match result {
                        Ok(0) => {
                            tracing::info!("TCP client {} disconnected", peer_addr);
                            break;
                        }
                        Ok(len) => {
                            let cb = unsafe { &mut *raw.0 };
                            if cb(&buf[..len]).is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            return Err(TransportError::Receive {
                                message: e.to_string(),
                            });
                        }
                    }
                }
            }
        }

        unsafe {
            drop(Box::from_raw(raw.0));
        }
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<()> {
        match self {
            TcpTransport::Client { stream, config } => {
                if let Some(mut s) = stream.take() {
                    let _ = s.shutdown().await;
                }
                *config = None;
                tracing::info!("TCP client shutdown");
            }
            TcpTransport::Server { listener, config } => {
                *listener = None;
                *config = None;
                tracing::info!("TCP server shutdown");
            }
        }
        Ok(())
    }
}

impl Default for TcpTransport {
    fn default() -> Self {
        Self::new()
    }
}

pub fn register_tcp() {
    packet_transport::TransportRegistry::global().register::<TcpTransport>("tcp");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[test]
    fn test_tcp_transport_new() {
        let transport = TcpTransport::new();
        match transport {
            TcpTransport::Client { stream, config } => {
                assert!(stream.is_none());
                assert!(config.is_none());
            }
            _ => panic!("Expected Client mode"),
        }
    }

    #[test]
    fn test_tcp_transport_new_server() {
        let transport = TcpTransport::new_server();
        match transport {
            TcpTransport::Server { listener, config } => {
                assert!(listener.is_none());
                assert!(config.is_none());
            }
            _ => panic!("Expected Server mode"),
        }
    }

    #[tokio::test]
    async fn test_tcp_client_initialize() {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap();

        tokio::spawn(async move {
            let _ = server.accept().await;
        });

        let mut transport = TcpTransport::new();
        let config = TcpTransportConfig {
            address: Some("127.0.0.1".to_string()),
            port: Some(addr.port()),
            ..Default::default()
        };

        let result = transport.initialize(&config).await;
        assert!(result.is_ok());

        match &transport {
            TcpTransport::Client { stream, .. } => assert!(stream.is_some()),
            _ => panic!("Expected client"),
        }
    }

    #[tokio::test]
    async fn test_tcp_client_connect_timeout() {
        let mut transport = TcpTransport::new();

        let config = TcpTransportConfig {
            address: Some("192.0.2.1".to_string()),
            port: Some(9999),
            connect_timeout_ms: 100,
            retry_count: 0,
            ..Default::default()
        };

        let result = transport.initialize(&config).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(format!("{}", err).contains("timed out") || format!("{}", err).contains("failed"));
    }

    #[tokio::test]
    async fn test_tcp_server_initialize() {
        let mut transport = TcpTransport::new_server();
        let config = TcpTransportConfig {
            bind_address: Some("127.0.0.1:0".to_string()),
            ..Default::default()
        };

        let result = transport.initialize(&config).await;
        assert!(result.is_ok());

        let local_addr = transport.local_addr();
        assert!(local_addr.is_some());
    }

    #[tokio::test]
    async fn test_tcp_client_send_without_init() {
        let mut transport = TcpTransport::new();
        let result = transport.send(b"test").await;
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            TransportError::NotInitialized
        ));
    }

    #[tokio::test]
    async fn test_tcp_client_receive_without_init() {
        let mut transport = TcpTransport::new();
        let result = transport
            .receive(Box::new(|_bytes| Ok(ReceiveAction::Continue)))
            .await;
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            TransportError::NotInitialized
        ));
    }

    #[tokio::test]
    async fn test_tcp_shutdown() {
        let mut transport = TcpTransport::new();
        let result = transport.shutdown().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_tcp_roundtrip() {
        let mut server = TcpTransport::new_server();
        let server_config = TcpTransportConfig {
            bind_address: Some("127.0.0.1:0".to_string()),
            ..Default::default()
        };

        server.initialize(&server_config).await.unwrap();

        let server_addr = server.local_addr().unwrap();

        let server_handle = tokio::spawn(async move {
            let received_data = Arc::new(Mutex::new(Vec::new()));
            let received_data_clone = Arc::clone(&received_data);
            let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                server
                    .receive(Box::new(move |data| {
                        received_data_clone.lock().unwrap().extend_from_slice(data);
                        Ok(ReceiveAction::Continue)
                    }))
                    .await
            })
            .await;

            (
                result,
                Arc::try_unwrap(received_data)
                    .unwrap()
                    .into_inner()
                    .unwrap(),
            )
        });

        let mut client = TcpTransport::new();
        let client_config = TcpTransportConfig {
            address: Some("127.0.0.1".to_string()),
            port: Some(server_addr.port()),
            ..Default::default()
        };

        client.initialize(&client_config).await.unwrap();

        let test_data = b"Hello from TCP client!";
        client.send(test_data).await.unwrap();

        client.shutdown().await.unwrap();

        let (server_result, received_data) = server_handle.await.unwrap();

        assert!(server_result.is_ok());
        assert_eq!(received_data, test_data.to_vec());
    }

    #[tokio::test]
    async fn test_tcp_large_data_roundtrip() {
        let mut server = TcpTransport::new_server();
        let server_config = TcpTransportConfig {
            bind_address: Some("127.0.0.1:0".to_string()),
            ..Default::default()
        };

        server.initialize(&server_config).await.unwrap();

        let server_addr = server.local_addr().unwrap();

        let large_data: Vec<u8> = (0..4096).map(|i| (i % 256) as u8).collect();

        let server_handle = tokio::spawn(async move {
            let received_data = Arc::new(Mutex::new(Vec::new()));
            let received_data_clone = Arc::clone(&received_data);
            let result = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                server
                    .receive(Box::new(move |data| {
                        received_data_clone.lock().unwrap().extend_from_slice(data);
                        Ok(ReceiveAction::Continue)
                    }))
                    .await
            })
            .await;

            (
                result,
                Arc::try_unwrap(received_data)
                    .unwrap()
                    .into_inner()
                    .unwrap(),
            )
        });

        let mut client = TcpTransport::new();
        let client_config = TcpTransportConfig {
            address: Some("127.0.0.1".to_string()),
            port: Some(server_addr.port()),
            ..Default::default()
        };

        client.initialize(&client_config).await.unwrap();

        client.send(&large_data).await.unwrap();

        client.shutdown().await.unwrap();

        let (server_result, received_data) = server_handle.await.unwrap();

        assert!(server_result.is_ok());
        assert_eq!(received_data.len(), large_data.len());
        assert_eq!(received_data, large_data);
    }

    #[tokio::test]
    async fn test_tcp_disconnect_handling() {
        let mut server = TcpTransport::new_server();
        let server_config = TcpTransportConfig {
            bind_address: Some("127.0.0.1:0".to_string()),
            ..Default::default()
        };

        server.initialize(&server_config).await.unwrap();

        let server_addr = server.local_addr().unwrap();

        let client_handle = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(server_addr).await.unwrap();
            stream.write_all(b"Test data").await.unwrap();
            drop(stream);
        });

        let received = Arc::new(Mutex::new(false));
        let received_clone = Arc::clone(&received);
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            server
                .receive(Box::new(move |data| {
                    if !data.is_empty() {
                        *received_clone.lock().unwrap() = true;
                    }
                    Ok(ReceiveAction::Continue)
                }))
                .await
        })
        .await;

        client_handle.await.unwrap();

        assert!(result.is_ok());
        assert!(*received.lock().unwrap());
    }

    #[tokio::test]
    async fn test_tcp_connect_retry() {
        let mut transport = TcpTransport::new();

        let config = TcpTransportConfig {
            address: Some("192.0.2.1".to_string()),
            port: Some(9999),
            connect_timeout_ms: 100,
            retry_count: 2,
            retry_delay_ms: 50,
            ..Default::default()
        };

        let start = std::time::Instant::now();
        let result = transport.initialize(&config).await;
        let elapsed = start.elapsed();

        assert!(result.is_err());

        assert!(elapsed >= std::time::Duration::from_millis(100));
    }

    #[tokio::test]
    async fn test_tcp_keepalive_config() {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap();

        tokio::spawn(async move {
            let _ = server.accept().await;
        });

        let mut transport = TcpTransport::new();
        let config = TcpTransportConfig {
            address: Some("127.0.0.1".to_string()),
            port: Some(addr.port()),
            keepalive_enabled: true,
            keepalive_interval_sec: 30,
            ..Default::default()
        };

        let result = transport.initialize(&config).await;
        assert!(result.is_ok());
    }
}
