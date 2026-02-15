# Funding Rate Aggregator

A production-ready Go microservice that aggregates funding rate data from multiple exchanges and stores analytics in NATS Key-Value storage.

## Overview

This service listens to funding rate streams from various exchanges (following the pattern `funding.<exchange>.<symbol>.rate`) and maintains rolling averages for different time periods (8h, 24h, 3d, 7d, 15d, 30d) in NATS KV storage.

### Key Features

- **Pure Business Logic**: All aggregation logic is implemented as testable pure functions
- **NATS JetStream Integration**: Subscribes to funding rate streams and stores data in KV
- **Kubernetes Ready**: Includes health check endpoints (`/health`, `/ready`)
- **Configuration Management**: Environment variable based configuration with `.env` support
- **Graceful Shutdown**: Proper signal handling and resource cleanup

## Architecture

The service follows a clean architecture pattern with clear separation of concerns:

- `internal/models`: Data structures and domain models
- `internal/logic`: Pure business logic functions (easily testable)
- `internal/config`: Configuration loading and validation
- `internal/transport`: NATS adapters and HTTP health checks
- `cmd/main.go`: Application entry point with dependency injection

## Prerequisites

- Go 1.21 or later
- NATS Server with JetStream enabled
- Access to NATS KV storage

## Configuration

### Environment Variables

The service is configured entirely through environment variables. Copy `env-example.txt` to `.env` for local development.

| Variable | Default | Description |
|----------|---------|-------------|
| `NATS_URLS` | `nats://localhost:4222` | Comma-separated NATS server URLs |
| `STREAM_SUBJECT_PATTERN` | `funding.*.*.rate` | Subject pattern for funding rate streams |
| `CONSUMER_NAME` | *(empty)* | Durable consumer name (bind to existing) |
| `CONSUMER_STREAM` | *(empty)* | Stream name where consumer exists |
| `KV_BUCKET_NAME` | `funding-rate-aggregates` | NATS KV bucket for storing aggregated data |
| `HTTP_PORT` | `8080` | Port for health check HTTP server |
| `HTTP_READ_TIMEOUT` | `10s` | HTTP server read timeout |
| `HTTP_WRITE_TIMEOUT` | `10s` | HTTP server write timeout |

### Sample Configuration

```bash
# Local development
cp env-example.txt .env

# Edit .env as needed
# NATS_URLS=nats://localhost:4222
# KV_BUCKET_NAME=funding-rate-aggregates
```

## Building

### Local Build

```bash
# Clone the repository
git clone <repository-url>
cd funding-rate-processing

# Download dependencies
go mod download

# Build the binary
go build -o bin/funding-aggregator ./cmd
```

### Docker Build

```dockerfile
FROM golang:1.21-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o funding-aggregator ./cmd

FROM alpine:latest
RUN apk --no-cache add ca-certificates
WORKDIR /root/
COPY --from=builder /app/funding-aggregator .
CMD ["./funding-aggregator"]
```

## Running

### Local Development

1. **Start NATS Server**:
   ```bash
   # Using Docker
   docker run -p 4222:4222 nats:latest -js
   ```

2. **Configure Environment**:
   ```bash
   cp env-example.txt .env
   # Edit .env if needed
   ```

3. **Run the Service**:
   ```bash
   go run ./cmd
   ```

### Production

```bash
# Using environment variables
export NATS_URLS="nats://nats-cluster:4222"
export KV_BUCKET_NAME="prod-funding-aggregates"
./bin/funding-aggregator
```

### Kubernetes Deployment

The service includes Kubernetes health check endpoints:

- **Liveness Probe**: `GET /health` - Always returns 200 if service is running
- **Readiness Probe**: `GET /ready` - Returns 200 if NATS connection is healthy

Example Kubernetes deployment:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: funding-aggregator
spec:
  replicas: 1
  template:
    spec:
      containers:
      - name: aggregator
        image: funding-aggregator:latest
        ports:
        - containerPort: 8080
        env:
        - name: NATS_URLS
          value: "nats://nats-cluster:4222"
        - name: KV_BUCKET_NAME
          value: "funding-rate-aggregates"
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /ready
            port: 8080
          initialDelaySeconds: 5
          periodSeconds: 5
```

## Testing

### Unit Tests

Run the comprehensive unit test suite:

```bash
# Run all tests
go test ./...

# Run tests with coverage
go test -cover ./...

# Run specific package tests
go test ./internal/logic

# Run tests with verbose output
go test -v ./internal/logic
```

### Test Coverage

The business logic in `internal/logic` has comprehensive test coverage including:

- Normal aggregation scenarios
- Edge cases (empty data, old data cleanup)
- Error handling (invalid inputs, mismatched exchange/symbol)
- Average calculations for different time periods

### Integration Testing

For integration testing with NATS:

1. Start NATS server with JetStream
2. Create test streams and KV buckets
3. Publish test funding rate messages
4. Verify aggregated data in KV storage

## Data Flow

1. **Message Reception**: Service subscribes to `funding.*.*.rate` streams
2. **Validation**: Subject parsed to extract exchange and symbol
3. **KV Lookup**: Check if aggregated data exists for the exchange/symbol pair
4. **Aggregation**: If data exists, calculate new averages and update historical data
5. **Storage**: Store updated aggregated data back to KV
6. **Cleanup**: Remove data points older than 30 days + buffer

### Data Model

**Input Message** (from stream `funding.<exchange>.<symbol>.rate`):
```json
{
  "rate": 0.000123,
  "interval_sec": 3600,
  "funding_time": 1705320000,
  "ts": 1705320000
}
```

*Note: Exchange and symbol are extracted from the NATS subject pattern `funding.<exchange>.<symbol>.rate`. The `ts` field contains the Unix timestamp when the rate was recorded.*

**Stored Aggregate** (in KV):
```json
{
  "exchange": "binance",
  "symbol": "BTCUSDT",
  "averages": {
    "8h": {"average": 0.000115, "count": 96, "last_update": "2024-01-15T12:00:00Z"},
    "24h": {"average": 0.000118, "count": 288, "last_update": "2024-01-15T12:00:00Z"},
    "3d": {"average": 0.000120, "count": 864, "last_update": "2024-01-15T12:00:00Z"},
    "7d": {"average": 0.000122, "count": 2016, "last_update": "2024-01-15T12:00:00Z"},
    "15d": {"average": 0.000125, "count": 4320, "last_update": "2024-01-15T12:00:00Z"},
    "30d": {"average": 0.000128, "count": 8640, "last_update": "2024-01-15T12:00:00Z"}
  },
  "data_points": [...],
  "last_updated": "2024-01-15T12:00:00Z"
}
```

## Monitoring

### Health Endpoints

- `GET /health`: Liveness probe - always returns 200 if service is running
- `GET /ready`: Readiness probe - returns 200 if NATS connection is healthy

### Logs

The service provides structured logging for:

- Service startup/shutdown
- NATS connection status
- Message processing (exchange, symbol, rate)
- Errors and warnings

### Metrics

Consider integrating with monitoring systems like Prometheus for:

- Message processing rate
- Error rates
- NATS connection health
- Memory usage
- KV operation latency

## Troubleshooting

### Common Issues

1. **NATS Connection Failed**:
   - Verify NATS server is running
   - Check `NATS_URLS` configuration
   - Ensure network connectivity

2. **KV Bucket Not Found**:
   - Service will create the bucket automatically
   - Check NATS JetStream is enabled

3. **No Messages Processed**:
   - Verify stream subjects match pattern `funding.*.*.rate`
   - Check if KV keys exist (service ignores messages for non-existent keys)
   - Ensure publishers are sending to correct subjects

4. **High Memory Usage**:
   - Historical data is limited to ~30 days
   - Monitor data point cleanup

### Debug Mode

Enable debug logging by setting environment variable:
```bash
export LOG_LEVEL=debug
```

## Contributing

1. Follow the established architecture patterns
2. Add unit tests for new business logic
3. Update documentation for configuration changes
4. Ensure all tests pass before submitting PR

## License

[Add your license information here]