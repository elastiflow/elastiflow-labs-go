# Traditional Signals: AWS VPC Flow Logs to ClickHouse via OpenTelemetry

A companion example for the blog post [Before There Was OTel, There Were Signals](post.md). This directory contains a fully runnable pipeline that reads AWS VPC Flow Logs from S3, transforms them into OTLP trace spans, and ships them to ClickHouse.

## What's in here

```
trad-signals/
├── post.md                          # The blog post
├── flowlogconnector/                # Custom OTel Collector connector (Go)
│   ├── factory.go                   # Component factory registration
│   ├── config.go                    # Config struct
│   ├── connector.go                 # Core logic: logs → traces
│   ├── fieldmap.go                  # AWS field name → OTel attribute mapping
│   ├── go.mod
│   └── go.sum
├── builder-config.yaml              # OCB builder manifest
├── otel-collector-config.yaml       # Collector pipeline config (reference)
├── Dockerfile                       # Multi-stage build for the custom collector
├── Dockerfile.seed                  # Seed image (mc + test data)
├── helm/                            # Helm chart for Kubernetes deployment
│   ├── Chart.yaml
│   ├── values.yaml
│   └── templates/
└── testdata/
    ├── vpc-flowlogs-v2.log(.gz)     # Sample v2 flow log (14 fields)
    └── vpc-flowlogs-v5.log(.gz)     # Sample v5 flow log (29 fields)
```

## Prerequisites

- **Kubernetes cluster** (local: [kind](https://kind.sigs.k8s.io/), [minikube](https://minikube.sigs.k8s.io/), or [Docker Desktop](https://docs.docker.com/desktop/kubernetes/); remote: any cluster with `kubectl` access)
- **Helm 3**
- **Docker** (for building the collector and seed images)
- **Go 1.25+** (only if building the collector locally outside Docker)

## Quick Start (Helm)

### 1. Build the container images

From the `trad-signals/` directory:

```bash
docker build -t flowlog-collector:latest .
docker build -f Dockerfile.seed -t flowlog-seed:latest .
```

If you're using **kind**, load the images into the cluster:

```bash
kind load docker-image flowlog-collector:latest
kind load docker-image flowlog-seed:latest
```

For **minikube**:

```bash
minikube image load flowlog-collector:latest
minikube image load flowlog-seed:latest
```

### 2. Install the chart

```bash
helm install trad-signals ./helm
```

This deploys four components:

| Resource | Kind | Purpose |
|----------|------|---------|
| **minio** | StatefulSet | S3-compatible object store |
| **seed** | Job | Seeds sample flow log files into MinIO, then exits |
| **clickhouse** | StatefulSet | Analytics database |
| **collector** | Deployment | Custom OTel Collector |

The collector reads the seeded flow logs from MinIO, transforms each line into an OTLP trace span, and writes them to ClickHouse. The `debug` exporter also prints every span to stdout so you can see them immediately.

### 3. Verify the data landed

Open a ClickHouse client against the running pod:

```bash
kubectl exec -it $(kubectl get pod -l "app.kubernetes.io/component=clickhouse,app.kubernetes.io/instance=trad-signals" -o jsonpath='{.items[0].metadata.name}') -- clickhouse-client
```

Then query:

```sql
SELECT
    Timestamp,
    SpanAttributes['source.address'] AS src,
    SpanAttributes['destination.address'] AS dst,
    SpanAttributes['source.port'] AS src_port,
    SpanAttributes['destination.port'] AS dst_port,
    SpanAttributes['network.transport'] AS proto,
    SpanAttributes['security.action'] AS action
FROM telemetry.flow_traces
ORDER BY Timestamp
LIMIT 20;
```

### Tear down

```bash
helm uninstall trad-signals
kubectl delete pvc -l app.kubernetes.io/instance=trad-signals
```

## Building Locally (without Kubernetes)

If you want to iterate on the connector code without rebuilding images each time.

### 1. Install the OTel Collector Builder

```bash
go install go.opentelemetry.io/collector/cmd/builder@v0.120.0
```

### 2. Build the collector

From the `trad-signals/` directory:

```bash
builder --config builder-config.yaml
```

This generates the `./build/` directory and compiles a `flowlog-collector` binary into it. The `build/` directory is a generated artifact and is safe to delete; rerun `builder --config builder-config.yaml` anytime to recreate it. The `replaces` directive in `builder-config.yaml` resolves the `flowlogconnector` module from the local directory.

### 3. Run the collector

You still need MinIO and ClickHouse running. Install the Helm chart but skip the collector:

```bash
helm install infra ./helm --set collector.image.tag=unused --set seed.enabled=true
```

Wait for the seed job to finish, then forward the required ports:

```bash
kubectl port-forward svc/trad-signals-minio 9000:9000 &
kubectl port-forward svc/trad-signals-clickhouse 8123:8123 9000:9000 &
```

Run the collector locally, pointing it at the forwarded services:

```bash
AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin \
  ./build/flowlog-collector --config otel-collector-config.yaml
```

## Helm Values

Key values you can override (see `helm/values.yaml` for the full list):

| Value | Default | Description |
|-------|---------|-------------|
| `collector.image.repository` | `flowlog-collector` | Collector container image |
| `collector.starttime` | `2026-01-01` | S3 time-range start |
| `collector.endtime` | `2026-01-02` | S3 time-range end |
| `collector.s3.region` | `us-east-1` | S3 / MinIO region |
| `collector.s3.bucket` | `my-vpc-flow-logs` | S3 bucket name |
| `collector.s3.endpoint` | (empty) | Custom S3 endpoint (used when `minio.enabled=false`) |
| `collector.clickhouse.ttl` | `0` (disabled) | ClickHouse trace TTL (e.g. `72h`) |
| `collector.aws.accessKeyId` | `minioadmin` | AWS / MinIO access key |
| `collector.aws.secretAccessKey` | `minioadmin` | AWS / MinIO secret key |
| `minio.enabled` | `true` | Deploy MinIO (disable for real S3) |
| `seed.enabled` | `true` | Run the seed job |

### Point at real S3

Disable MinIO, provide your S3 coordinates, and supply real AWS credentials:

```bash
helm install trad-signals ./helm \
  --set minio.enabled=false \
  --set seed.enabled=false \
  --set collector.s3.bucket=your-real-bucket \
  --set collector.s3.prefix=AWSLogs/YOUR_ACCOUNT/vpcflowlogs/us-east-1 \
  --set collector.s3.region=us-east-1 \
  --set collector.aws.accessKeyId=AKIA... \
  --set collector.aws.secretAccessKey=...
```

For production, use [IRSA](https://docs.aws.amazon.com/eks/latest/userguide/iam-roles-for-service-accounts.html) (EKS) or [Workload Identity](https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity) (GKE) instead of passing credentials through values.

## How the Pipeline Works

```
┌─────────────────────┐
│   S3 / MinIO        │   VPC Flow Log files (.log.gz)
│   (awss3receiver)   │   Each line → one OTLP log record
└────────┬────────────┘
         │ logs
         ▼
┌─────────────────────┐
│   flowlog connector │   Parses space-delimited text
│   (logs → traces)   │   Maps fields to span attributes
│                     │   Generates TraceID from 5-tuple hash
└────────┬────────────┘
         │ traces
         ▼
┌─────────────────────┐
│   ClickHouse        │   Stores OTLP trace spans
│   (exporter)        │   + debug exporter (stdout)
└─────────────────────┘
```

**awss3receiver** reads gzipped text files from S3. The `text_encoding` extension splits each file by newline, producing one OTLP log record per line.

**flowlog connector** receives those log records. The first line of each file is the header (`version account-id interface-id ...`), which the connector caches as field names. Every subsequent line is split by whitespace, zipped with the field names, and transformed into a trace span with:

- **TraceID**: SHA-256 hash of the 5-tuple (srcaddr, dstaddr, srcport, dstport, protocol), truncated to 16 bytes
- **Span name**: `flow_{ipVersion}_{protocol}` (e.g., `flow_ipv4_tcp`)
- **Timestamps**: `start` and `end` fields converted from epoch seconds to nanoseconds
- **Attributes**: mapped to OTel semantic convention keys where they exist (`source.address`, `destination.port`, `network.transport`) and namespaced keys for AWS-specific fields (`aws.vpc.id`, `cloud.region`)

See `flowlogconnector/fieldmap.go` for the complete mapping of all 52 AWS VPC Flow Log fields.

**clickhouseexporter** writes the spans to a `flow_traces` table in the `telemetry` database. TTL is disabled by default; set `collector.clickhouse.ttl` (e.g. `72h`) to auto-expire old data.

### Add or change field mappings

Edit `flowlogconnector/fieldmap.go`. The `fieldMapping` map controls which AWS field names become which span attribute keys, and whether the value is stored as a string or integer. After editing, rebuild the collector image.

## What This Example Doesn't Do

This is a minimal, educational pipeline. A production network observability system needs significantly more. The [ElastiFlow NetObserv collector](https://www.elastiflow.com) provides all of the following out of the box:

- **Client/server resolution** -- determines which side initiated the connection, expands to `flow.client.*` / `flow.server.*` attributes
- **Community ID** -- standardized bidirectional flow correlation (both directions of a conversation share a trace ID)
- **IANA enrichment** -- protocol 6 becomes `TCP`, port 80 becomes `http (TCP/80)`
- **ASN / GeoIP / DNS** -- resolves IPs to hostnames, autonomous systems, and geographic coordinates
- **TCP flag decoding** -- bitmask 19 becomes `["FIN", "SYN", "ACK"]` with session establishment detection
- **Multi-protocol** -- NetFlow v5/v9, IPFIX, sFlow, Azure flow logs, not just AWS
- **100+ curated OTLP attributes** aligned to OpenTelemetry semantic conventions

## Further Reading

- [Flow Semantic Convention](https://docs.mermin.dev/concepts/semantic-conventions)
- [ElastiFlow Learning Repo](https://github.com/elastiflow/learning)
- [awss3receiver documentation](https://pkg.go.dev/github.com/open-telemetry/opentelemetry-collector-contrib/receiver/awss3receiver)
- [OTel Collector Builder (ocb)](https://opentelemetry.io/docs/collector/custom-collector/)
