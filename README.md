# packet-transport-tcp

TCP stream transport plugin, implemented based on the `packet-transport` abstraction layer.

## Features

- Client/Server mode
- Connection timeout
- Auto-reconnect
- Keepalive

## Configuration Options

Configuration options supported by `from_options`:

| Option | Description | Default |
|--------|-------------|---------|
| `address` | Target address (client) | - |
| `port` | Target port | - |
| `bind_address` | Bind address (server mode) | - |
| `connect_timeout_ms` | Connection timeout (milliseconds) | - |
| `retry_count` | Retry count | - |
| `retry_delay_ms` | Retry interval (milliseconds) | - |
| `keepalive_enabled` | Enable Keepalive | - |
| `nagle_enabled` | Enable Nagle algorithm | - |

## Usage Example

```rust
use packet_transport::TransportRegistry;
use std::collections::HashMap;

// Register TCP plugin
packet_transport_tcp::register_tcp();

// Create TCP transport
let mut opts = HashMap::new();
opts.insert("address".to_string(), "192.168.1.1".to_string());
opts.insert("port".to_string(), "8080".to_string());

let mut transport = TransportRegistry::global()
    .create_and_init("tcp", opts)
    .await?;

// Send data
transport.send(b"Hello TCP").await?;
```

## Registration Function

Call `packet_transport_tcp::register_tcp()` to register the TCP transport plugin to the global `TransportRegistry`, with the registered name `"tcp"`.

## Related Projects

- [packet-transport](../packet-transport) — Transport abstraction layer

## License

MIT
