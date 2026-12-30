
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

Use Docker Engine 25+ with BuildKit and Docker Compose 2.24+ (or recent Docker Desktop).
Run commands in the repository root. The first build needs network access to Docker Hub,
Alpine and Go module servers, plus several GB of free Docker disk space.
Both indexers start automatically. Check the storage requirements above before starting.

### Start and verify

```sh
docker compose up -d
docker compose ps
# Once both proxies are healthy, expect a hexadecimal result from each.
curl -sS http://127.0.0.1:22537 -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"cfx_epochNumber","params":[],"id":1}'
curl -sS http://127.0.0.1:28545 -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}'
```

On an empty database, each Virtual Filter initializes its schema first.
The corresponding indexer and proxy wait for its local RPC service to respond
before opening the same schema. This check does not call the upstream filter API.

The proxies and node managers use public HTTPS Testnet nodes. Each proxy routes through its
own node manager over internal gRPC (22531 or 28531). HTTP (22530 or 28530)
supports transport failure recovery and local routing snapshots. A manager reporting
no available node still follows the existing no-node policy. Proxy health checks
read the latest height, so upstream outages can make a running proxy unhealthy.

### Services and upgrades

Before upgrading, export custom Grafana dashboards and back up the volumes.
Provisioning can replace dashboards with matching UIDs. Check for conflicts with
an existing `confura_testnet` data source before starting. Run
`docker compose down` **with the old file**. Keep the same project name
(directory or `-p`) to reuse `db-data`, `influxdb-data` and `grafana-data`.

The 12 services include both indexers, MySQL, both Virtual Filters, CFX Bridge
(http://127.0.0.1:32537), InfluxDB and Grafana (http://127.0.0.1:3000).
Grafana loads the `confura_testnet` InfluxDB data source and all 12 dashboards
from [grafana](../grafana/) into the Confura folder. Select `confura_testnet` in
the Network menu. Save edits as copies to keep them across provisioning updates.
InfluxDB uses amd64 emulation on ARM. The bundled database credentials are for
local evaluation only. Indexing starts immediately and can consume substantial
bandwidth and disk space. Healthy proxies do not indicate completed indexing.

Public Testnet endpoints can reject `cfx_newFilter` and `eth_newFilter`.
For working filters set both filter node variables in `.env` to nodes that
support the filter methods. Virtual Filters still need that upstream capability.

### Configuration and maintenance

Optionally copy `.env.example` to `.env` without overwriting existing settings.
Set `INFURA_NODE_URLS` and `INFURA_NODE_ETHURLS` to your own nodes.
Log and filter groups inherit these addresses unless individually configured.
Also set the sync and bridge endpoints to the same network.
For a fresh Mainnet index set `INFURA_SYNC_ETH_FROMBLOCK=36935000` instead of
the Testnet default of `61465000`. Existing indexes resume from stored heights.
Use a fresh project and volumes when changing networks. Never mix chain histories.
Only the Confura services load the application env file. If you previously set
`GF_*` or database settings there, configure those services separately before
upgrading. The database, managers, filters and InfluxDB now use internal ports.
Container names and the network follow the Compose project name. Use
`docker compose ps` to find the new names. Logs rotate at 10 MB per file,
with up to three files per service.

RPC and Bridge bind to loopback. For remote clients, set e.g.
`CONFURA_BIND_IP=192.168.1.10` to the host's private interface and restrict access
with a firewall or authenticated reverse proxy. Grafana stays on loopback.
For multiple projects use distinct `-p` names and host ports from the example file.

```sh
docker compose up -d --build     # apply code or configuration changes
docker compose restart           # restart unchanged containers
docker compose logs --tail=60 rpc-proxy node-management
docker compose down              # stop and remove containers, keep volumes
```

Avoid `down -v` unless discarding data.
When troubleshooting, check `docker system df` and registry connectivity for
build errors, `docker compose ps -a` and service logs for startup failures,
and repeat the sample requests directly against the configured nodes for
timeouts, rate limits or rejected methods. Check host port conflicts if binding fails.

## Misc

### Load Balancer

To ensure that the real IP address is correctly passed to the Node Manager for consistent IP hash-based routing, configure your load balancer to use the `X-Forwarded-For` or `X-Real-IP` headers. Additionally, apply IP hash routing in the load balancer to maintain consistent client-to-RPC proxy routing.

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
            proxy_set_header X-Forwarded-For $http_x_forwarded_for;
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

