# CoinGecko Kafka Source Connector

A Kafka Connect source connector that polls the [CoinGecko API](https://www.coingecko.com/en/api) for cryptocurrency market data and simple price snapshots, producing Avro-serialized records into Kafka topics.

> **Infrastructure** (Docker Compose, deployment scripts, connector registration) has moved to [dataflowlab-devops](https://github.com/dataflow-lab/dataflowlab-devops).

## Features

- **Three CoinGecko endpoints** — `/coins/markets` (detailed market data), `/simple/price` (lightweight price snapshots), and `/coins/{id}` (coin metadata)
- **Avro serialization** with Schema Registry integration
- **Rate limiting** — token-bucket algorithm to stay within CoinGecko API limits
- **Automatic retries** — handles 429, 5xx, and timeout errors with backoff
- **Deduplication** — offset tracking skips records that haven't changed
- **Multi-task scaling** — distributes coins across configurable number of tasks
- **Flexible currency** — quote in USD, EUR, GBP, BTC, or any CoinGecko-supported currency

## Requirements

- Java 17+
- Apache Kafka 3.x with Kafka Connect
- Confluent Schema Registry
- CoinGecko API key ([get one here](https://www.coingecko.com/en/api/pricing))

## Quick Start

### 1. Build the connector plugin

```bash
./gradlew connectPlugin
```

This produces a ready-to-deploy plugin directory at:
```
build/connect-plugin/stitch80-kafka-connect-coingecko/
```

### 2. Deploy and register

See [dataflowlab-devops](https://github.com/dataflow-lab/dataflowlab-devops) for starting the infrastructure, deploying the plugin, and registering the connector.

## Configuration

| Property | Default | Description |
|----------|---------|-------------|
| `coingecko.api.key` | *(required)* | CoinGecko Demo or Pro API key |
| `coingecko.coin.ids` | `bitcoin,ethereum` | Comma-separated coin IDs to track |
| `coingecko.endpoints` | `markets,simple_price` | Endpoints to poll (`markets`, `simple_price`, `coin_detail`) |
| `coingecko.vs.currency` | `usd` | Quote currency for prices |
| `coingecko.topic.prefix` | `raw.coingecko` | Kafka topic name prefix |
| `coingecko.poll.interval.ms` | `60000` | Poll interval in milliseconds (min: 10000) |
| `coingecko.rate.limit.calls.per.minute` | `25` | API calls per minute (demo tier limit is 30) |
| `coingecko.markets.per.page` | `250` | Results per page for /coins/markets (max: 250) |
| `coingecko.request.timeout.ms` | `30000` | HTTP request timeout in milliseconds (min: 5000) |
| `coingecko.coin.detail.poll.interval.ms` | `3600000` | Poll interval for coin_detail endpoint (default 1h, min: 1min) |

## Kafka Topics

Records are produced to topics named by coin and endpoint:

- **Market data** — `{topic.prefix}.markets.{coinId}` (e.g., `raw.coingecko.markets.bitcoin`)
- **Simple price** — `{topic.prefix}.price.{coinId}` (e.g., `raw.coingecko.price.bitcoin`)
- **Metadata** — `{topic.prefix}.metadata` (shared topic for all coins)

Record keys are the coin symbol in uppercase (e.g., `BTC`, `ETH`). Values are Avro-encoded.

### Market Data Schema (`CoinMarketEvent`)

Includes `currentPrice`, `marketCap`, `totalVolume`, `high24h`, `low24h`, price change percentages (1h, 24h, 7d, 14d, 30d), supply data, ATH/ATL, and `ingestionTime`.

### Simple Price Schema (`CoinSimplePriceEvent`)

Includes `price`, `vol24h`, `change24h`, `marketCap`, `lastUpdatedAt`, and `ingestionTime`.

### Metadata Schema (`CoinMetadataEvent`)

Includes `coinId`, `symbol`, `name`, `category`, `genesisDate`, `website`, and `ingestionTime`.

## Development

### Project Structure

```
src/main/kotlin/com/stitch80/connect/coingecko/
├── CoinGeckoSourceConnector.kt   # Connector lifecycle & task distribution
├── CoinGeckoSourceTask.kt        # Polling loop & record production
├── CoinGeckoSourceConfig.kt      # Configuration definitions & validation
├── api/
│   ├── CoinGeckoApiClient.kt     # HTTP client with retry logic
│   └── RateLimiter.kt            # Token-bucket rate limiter
├── converter/
│   ├── MarketDataConverter.kt    # CoinMarketData → Kafka Struct
│   ├── SimplePriceConverter.kt   # CoinSimplePrice → Kafka Struct
│   └── CoinDetailConverter.kt    # CoinDetailData → Kafka Struct
└── model/
    ├── CoinMarketData.kt         # Market data model
    ├── CoinSimplePrice.kt        # Simple price model
    └── CoinDetailData.kt         # Coin detail model
```

### Running Tests

```bash
./gradlew test
```

Tests use JUnit 5, MockK, and OkHttp MockWebServer for API response simulation.

### Build Tasks

```bash
./gradlew build           # Standard build + tests
./gradlew connectJar      # Fat JAR with all runtime dependencies
./gradlew connectPlugin   # Assembled plugin directory for Kafka Connect
```
