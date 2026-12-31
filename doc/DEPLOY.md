
# Deployment Guide

Before deploying, make sure you understand our [System Architecture](ARCHITECTURE.md).

## Prerequisites

### Hardware Requirements

Minimum:

* CPU with 2+ cores
* 4GB RAM
* 200GB (with prune) or otherwise 1TB free storage space to sync the Mainnet/Testnet
* 8 MBit/sec download Internet service

Recommended:

* Fast CPU with 4+ cores
* 8GB+ RAM
* High Performance SSD with at least 1TB of free space
* 25+ MBit/sec download Internet service

### Software Requirements

Confura can even be run without any third-party dependencies. But depending on what you plan to do with it, you will require the following:

* MySQL Server v5.7+ *(used for off-chain persistent storage)*
* Redis Server v6.2+ *(optional, used for off-chain cache)*
* InfluxDB v1.x *(optional, metrics storage)*
* Grafana v8.0.x+ *(optional, metrics dashboard)*

## Configuration

Confura loads configurations from `config.yml` or `config/config.yml` in the current directory at startup. You can use the provided [config.yml](../config/config.yml) as a starting template, which includes helpful comments to assist you in customizing it according to your needs.

If you prefer not to modify individual settings in the configuration file, you can use environment variables instead. Environment variables prefixed with `INFURA_` will override the corresponding configuration items, where the path in the config file is represented by underscores.

For example:

```shell
export INFURA_RPC_ENDPOINT=":32537"
```

This command will override the `rpc.endpoint` value in the configuration file with ":32537".

## Docker Quick Start

Use Docker Engine 25+ with BuildKit and Docker Compose 2.24+.
Compose defaults to Testnet. To override the defaults, copy
[.env.example](../.env.example) to `.env` or set the corresponding Compose
variables in your shell.

From the repository root, build and start the stack, including both indexers:

```sh
docker compose up -d
docker compose ps
```

Verify that both RPC endpoints return a hexadecimal height:

```sh
curl -sS http://127.0.0.1:22537 -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"cfx_epochNumber","params":[],"id":1}'
curl -sS http://127.0.0.1:28545 -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}'
```

Open [Grafana](http://127.0.0.1:3000) to view the Confura dashboards.

Run `docker compose down` to stop the stack and keep its data.
Use `down -v` only to discard the volumes. Use fresh volumes when switching networks.

## Upgrading

1. Back up the volumes and export custom Grafana dashboards. Provisioning can
   replace dashboards with matching UIDs. Check for a conflicting `confura_testnet` data source.
2. Run `docker compose down` with the old file. Keep the same project name to reuse the volumes.
3. Review host bindings in [.env.example](../.env.example). MySQL, InfluxDB,
   Node Managers and Virtual Filters now use internal ports only. Only Confura
   services load `.env` as a container environment file. Move any custom
   database or Grafana settings to the corresponding service.
4. Start the new stack and verify both endpoints as described above.

## Misc

### Load Balancer

To ensure that the real IP address is correctly passed to the Node Manager for consistent IP hash-based routing, configure your load balancer to overwrite the `X-Forwarded-For` (or `X-Real-IP`) header with the client address. Additionally, apply IP hash routing in the load balancer to maintain consistent client-to-RPC proxy routing.

The RPC proxy only trusts forwarded headers when the request comes from a trusted proxy network, which defaults to the loopback networks. If your load balancer connects from another address, add its address or proxy-only CIDR to `requestControl.trustedProxies` in the configuration (avoid subnets shared with ordinary clients, which would be treated as proxies); set it to an empty list to ignore the forwarded headers entirely. Only one header is read from a trusted proxy, selected by `requestControl.clientIPHeader` (`X-Forwarded-For` by default, or `X-Real-Ip`); make sure the proxy overwrites that header on every request. Requests from other addresses always use their direct remote address, so a client cannot spoof its IP with a forged header.

If you’re using Nginx, you can use the following configuration as an example:

```nginx
http {
    upstream rpc_proxy_backend {
        ip_hash;  
        ...
    }

    server {
        listen 80;

        location / {
            proxy_pass http://rpc_proxy_backend;
            proxy_set_header X-Forwarded-For $remote_addr;
            proxy_set_header X-Real-IP $remote_addr;
        }
    }
}
```

### Grafana Dashboard

After setting up InfluxDB, you can access a Grafana dashboard to visualize the collected metrics. The dashboard is pre-configured to display key metrics such as request rates, latency, and error rates.

To set up Grafana, follow these steps:

1. Configure InfluxDB as a Data Source:
- Open the Grafana web interface.
- Go to the data sources section and add InfluxDB as a data source.
- Name the data source `confura_testnet` or `confura_mainnet`, depending on your environment.

2. Import the Dashboard Configuration:
- Refer to the [Grafana Dashboard](../grafana/README.md) for the provided dashboard configuration files.
- In Grafana, go to the “Create” tab, select “Import,” and upload the JSON configuration file to set up the dashboard.

