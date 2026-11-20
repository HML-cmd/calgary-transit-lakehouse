# Calgary Transit Lakehouse Pipeline

Data platform for Calgary Transit's GTFS Static and GTFS-Realtime feeds,
organized as a raw/Bronze/Silver/Gold lakehouse on Azure Data Lake Storage
Gen2.

## Project structure

```
dbt/                       dbt project: Silver and Gold models and tests
docker/collector/          GTFS-Realtime collector image
docker/spark/              Local Spark runtime: image, Spark and logging config
docs/adr/                  Architecture decision records
docs/contracts/            Data contracts for produced events
docs/power-bi.md           Building the Power BI reliability dashboard
grafana/provisioning/      Grafana data source, pipeline dashboard and alert rule
infra/bootstrap/           Terraform: remote-state storage
infra/                     Terraform: lake, Key Vault, budget, hard stop, Data Factory, streaming session
notebooks/                 Databricks notebook that runs the streaming jobs
src/gtfs_rt/               GTFS-Realtime collector, raw snapshot storage and replay
src/gtfs_static/           GTFS Static schemas, parsers, validators and Bronze loader
src/reporting/             Parquet export of the marts for Power BI
src/streaming/             Structured Streaming jobs (Kafka to Bronze, Silver and Gold) and backfill
tests/                     Unit tests
docker-compose.yml         Local Redpanda broker, console and collector
docker-compose.observability.yml   Prometheus, Grafana, node_exporter, cAdvisor
docker-compose.spark.yml   Local Spark container for the loaders, dbt and streaming jobs
```

## Local development

Python 3.11 and dependencies are managed with uv.

```
uv sync
uv run pytest
docker compose -f docker-compose.yml -f docker-compose.observability.yml up -d
```

The compose files share one project, so Compose lists the other files'
containers as orphans when one file is used on its own. That's expected; don't
pass `--remove-orphans`, which would remove them.

`uv sync` also installs dbt and Spark's Python packages, so editor tooling such
as dbt Power User can parse the project. Running models and Spark jobs needs
Java, so they run in the Spark container. Tests that need Spark are skipped
outside it; to run them all:

```
docker compose -f docker-compose.spark.yml run --rm spark python -m pytest
```

### Bronze and Silver tables

Spark, Delta Lake and dbt run in a container; tables are written to
`data/lakehouse/`. Download a raw GTFS Static snapshot, load it into Bronze,
then build and test the Silver models:

```
mkdir data/raw/gtfs-static/ingest_date=2026-10-26
az storage blob download --account-name stlakehm34 --container-name raw --auth-mode login --name gtfs-static/ingest_date=2026-10-26/CT_GTFS.zip --file data/raw/gtfs-static/ingest_date=2026-10-26/CT_GTFS.zip

docker compose -f docker-compose.spark.yml build
docker compose -f docker-compose.spark.yml run --rm spark python -m gtfs_static.bronze data/raw/gtfs-static/ingest_date=2026-10-26/CT_GTFS.zip
docker compose -f docker-compose.spark.yml run --rm spark dbt build --project-dir dbt --exclude stop_time_predictions+
```

The snapshot's `ingest_date` folder becomes the Bronze partition, so keep the
lake's path. The `--exclude` skips the models that need the streaming tables.
A snapshot that fails the schema, key or foreign-key checks is loaded into
Bronze but not published: the loader lists the failed checks and exits with an
error, and Silver keeps reading the last snapshot that passed.

### Realtime events

The collector polls the vehicle positions and TripUpdates feeds, saves each
new snapshot to `data/raw/gtfs-rt/` gzip-compressed, and produces one JSON
event per vehicle or trip to the topics `gtfs-rt.vehicle-positions` and
`gtfs-rt.trip-updates`. It runs until stopped and restarts with Docker. Raw
snapshots take about 0.35 GB of disk a day; the topics keep 7 days of events.

```
docker compose up -d --build collector
docker logs -f gtfs-rt-collector
docker exec redpanda-0 rpk topic consume gtfs-rt.vehicle-positions -n 1
docker compose stop collector
```

The console at http://localhost:8080 shows the topics and their messages. The
event fields are defined in [docs/contracts](docs/contracts).

### Streaming tables

The streaming jobs read both topics and keep Delta tables up to date, each
query with its own checkpoint. Both are kept in the Docker volume `streaming`,
mounted in the Spark container at `data/streaming/`, rather than in the
repository folder:

| Table | Contents |
| --- | --- |
| `bronze.rt_vehicle_positions`, `bronze.rt_trip_updates` | Every event as received, with its Kafka partition, offset and timestamp, for 7 days |
| `silver.rt_vehicle_positions`, `silver.rt_trip_updates` | Events with an event time, without repeats |
| `silver.rt_vehicle_positions_late`, `silver.rt_trip_updates_late` | Events that arrived more than 10 minutes behind the latest event time |
| `silver.rt_vehicle_positions_quarantine`, `silver.rt_trip_updates_quarantine` | Events that aren't valid JSON or break their [contract](docs/contracts)'s rules, with the reasons and the text as received |
| `silver.rt_watermarks` | The watermark each Silver batch was routed with |
| `gold.rt_vehicles_active_minutely` | Vehicles seen per minute of event time |

The jobs delete Bronze days older than 7 days once a day (`--keep-bronze-days`).
Rebuild the Spark image once for the Kafka connector, then start the jobs.
They run until stopped and resume from their checkpoints when started again.
Once the tables exist, register them so spark-sql and dbt can query them by
name while the jobs run:

```
docker compose -f docker-compose.spark.yml build
docker compose -f docker-compose.spark.yml run -d --name gtfs-rt-streaming spark python -m streaming.run
docker logs -f gtfs-rt-streaming
docker compose -f docker-compose.spark.yml run --rm spark python -m streaming.register
docker stop gtfs-rt-streaming
docker rm gtfs-rt-streaming
```

`--available-now` processes what the topics hold and stops. To see late-event
handling, replay a snapshot saved more than 10 minutes ago; its events land in
the `_late` tables:

```
docker compose run --rm collector python -m gtfs_rt.replay vehicle_positions data/raw/gtfs-rt/vehicle_positions/ingest_date=YYYY-MM-DD/<timestamp>.pb.gz --bootstrap-servers redpanda-0:9092
```

### Quality gates

To see the gates at work, inject 11 faulty events into the live topics, wait
for the next Silver batch, and check where they went:

```
docker compose -f docker-compose.spark.yml run --rm spark python -m streaming.faults inject
docker compose -f docker-compose.spark.yml run --rm spark python -m streaming.faults check <run>
```

`inject` prints the run number. `check` prints PASS for each event found in
quarantine with the expected reason and in no other Silver table. The
streaming log reports each batch's quarantined events.

### Backfill

`streaming.backfill` rebuilds past days of the streaming Silver and Gold tables
from the raw snapshots, a day at a time, overwriting those days' partitions.
Each run prints a row count and fingerprint per table and day; a rerun prints
the same ones. To build a separate copy and compare it with the live tables:

```
docker compose -f docker-compose.spark.yml run --rm spark python -m streaming.backfill --start 2026-11-19 --end 2026-11-25 --table-root data/streaming/replay --compare-with data/streaming/tables
```

Without `--table-root` it rebuilds the live tables, up to yesterday (UTC),
while the streaming jobs keep running. Then rebuild the marts with
`dbt build --project-dir dbt --full-refresh`.

### Reliability marts

dbt builds the reliability marts from the streaming Silver tables and the GTFS
Static schedule. With the streaming tables registered:

```
docker compose -f docker-compose.spark.yml run --rm spark dbt build --project-dir dbt
```

| Table | Contents |
| --- | --- |
| `gold.otp_route_daily`, `gold.otp_system_daily` | On-time performance at timepoints: 1 minute early to 5 minutes late |
| `gold.delay_route_hourly` | Delay by route and scheduled hour, at all observed stops |
| `gold.headways` | Each observed headway at a timepoint, with the scheduled one |
| `gold.headway_route_daily` | Headway regularity per route and direction: TCQSM headway adherence, excess wait, bunched and gapped shares |
| `gold.route_reliability_daily` | Per route and day: the share of scheduled trips seen in each feed, punctuality and headway regularity |

`observed_departures` is incremental: a build recomputes the latest two
service days it holds and any newer ones, and `--full-refresh` recomputes them
all. The tables built from it are small and rebuilt in full.

To query a table or its Delta history:

```
docker compose -f docker-compose.spark.yml run --rm spark spark-sql -e "DESCRIBE HISTORY silver.stops"
```

[docs/power-bi.md](docs/power-bi.md) builds the reliability dashboard in Power
BI Desktop from a Parquet export of the marts.

### Monitoring

The streaming jobs serve Prometheus metrics on port 9108, which Prometheus
scrapes as `gtfs-rt-streaming:9108`. Grafana, at http://localhost:3000, has the
**GTFS-Realtime pipeline** dashboard in the Calgary Transit folder:

- Ingestion lag: how far Silver is behind the city's feed, from the feed's
  header time to Silver, through the collector, Redpanda and both queries.
- Each query's batch duration, and events routed on time, late or to
  quarantine.

The SLA is an ingestion lag of at most 5 minutes. The **Ingestion lag over
SLA** alert fires when a feed stays over it for 5 minutes, or when Grafana gets
no lag at all, which means the jobs are down. Its state is under Alerting in
Grafana; no notifications are sent, since there's no mail server set up.

## Azure infrastructure

All resources are in `northcentralus` and tagged
`project = calgary-transit-lakehouse`.

| Resource group | Contents |
| --- | --- |
| `rg-tfstate` | Terraform state storage `sttfstatehm34`; delete lock |
| `rg-lake` | ADLS Gen2 account `stlakehm34` with `raw`, `bronze`, `silver` and `gold` containers; Key Vault `kv-ctlake-hm34`; delete lock |
| `rg-guardrails` | Cost alert and hard-stop action groups; hard-stop Logic App `logic-hard-stop` |
| `rg-ingest` | Data Factory `adf-ctlake-hm34` with a weekly pipeline that copies the GTFS Static zip into `raw`; tagged `hard_stop = delete` |
| `rg-stream` | Only during a streaming session: Event Hubs namespace `evhns-ctlake-hm34` and Databricks workspace `dbw-ctlake-hm34`; tagged `hard_stop = delete` |

At subscription scope: a monthly budget of CAD 10 and a custom role that
lets the hard stop read and delete resource groups.

Both storage accounts accept Entra ID only; shared keys are disabled. Data
Factory reaches the lake with its managed identity, which can write only to
`raw`.
Resource groups tagged `hard_stop = delete` are deleted when actual monthly
spend reaches the budget.

### Deploying

Requires Terraform 1.16, the Azure CLI, and the Owner role on the
subscription. Storage account and Key Vault names are globally unique, so
change them in the `.tf` files to deploy into another subscription.

```
az login
az provider register --namespace Microsoft.Storage --wait
az provider register --namespace Microsoft.EventHub --wait
az provider register --namespace Microsoft.Databricks --wait
az provider register --namespace Microsoft.Compute --wait
az provider register --namespace Microsoft.Network --wait

cd infra/bootstrap
terraform init
terraform apply

cd ..
cp terraform.tfvars.example terraform.tfvars   # set alert_email
terraform init
terraform apply
```

The `CanNotDelete` locks block `terraform destroy` on `rg-tfstate` and
`rg-lake` until they are removed.

The ingestion pipeline runs every Monday at 15:00 UTC and writes to
`raw/gtfs-static/ingest_date=YYYY-MM-DD/`. To run it once:

```
az rest --method post --url "https://management.azure.com/subscriptions/<subscription-id>/resourceGroups/rg-ingest/providers/Microsoft.DataFactory/factories/adf-ctlake-hm34/pipelines/pl_ingest_gtfs_static/createRun?api-version=2018-06-01"
```

### Streaming session

Event Hubs and Databricks bill by the hour while they exist, so they're
created for a session and removed after it (ADR 12). Start one, and send a
second stream of events to Event Hubs from a collector that saves no raw
snapshots:

```
cd infra
terraform apply -var streaming_session=true
$env:EVENTHUBS_CONNECTION_STRING = terraform output -raw eventhubs_send_connection_string
$bootstrap = terraform output -raw eventhubs_bootstrap_servers
docker run -d --name gtfs-rt-collector-cloud -e EVENTHUBS_CONNECTION_STRING calgary-transit-lakehouse-collector:local python -m gtfs_rt.collect --bootstrap-servers $bootstrap --sasl-password-env EVENTHUBS_CONNECTION_STRING --no-raw
```

Put the listen key in a Databricks secret scope:

```
$workspace = terraform output -raw databricks_workspace_url
$token = az account get-access-token --resource 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d --query accessToken -o tsv
$headers = @{ Authorization = "Bearer $token" }
Invoke-RestMethod -Method Post -Uri "https://$workspace/api/2.0/secrets/scopes/create" -Headers $headers -ContentType application/json -Body (@{ scope = "ctlake" } | ConvertTo-Json)
Invoke-RestMethod -Method Post -Uri "https://$workspace/api/2.0/secrets/put" -Headers $headers -ContentType application/json -Body (@{ scope = "ctlake"; key = "eventhubs-listen"; string_value = (terraform output -raw eventhubs_listen_connection_string) } | ConvertTo-Json)
```

In the workspace, link GitHub under Settings > Linked accounts, add this
repository as a Git folder, and create a single-node cluster: Databricks
Runtime 15.4 LTS, `Standard_D4s_v3`, dedicated access mode, terminating after
30 idle minutes. Open `notebooks/stream_gtfs_rt.py`, attach the cluster and
run it. Afterwards, remove everything:

```
docker rm -f gtfs-rt-collector-cloud
terraform apply
```

### Cost model

| Resource | Billed by | Idle cost |
| --- | --- | --- |
| Storage accounts | GB stored and operations | Near zero; `raw` grows about 10 MB a week |
| Key Vault (Standard) | Operations | Zero |
| Logic App (Consumption) | Action executions; the request trigger isn't polled | Zero |
| Data Factory | Activity and trigger runs; copy time in DIU-hours | CAD 1.13 a month per pipeline with no runs; each weekly run costs under CAD 0.01 |
| Action groups | Notifications sent | Zero |
| Budget, locks, roles, provider registrations | Not billed | Zero |
| Event Hubs Standard, Databricks workspace | Hours they exist, plus cluster VM and Databricks unit hours | Zero between sessions; about CAD 1.10 an hour during one |

Data Factory rates are CAD list prices for `northcentralus`, checked
2026-10-20. Both measured runs, a 15-second and a 90-second copy at 4 DIUs,
billed 0.0167 DIU-hours of copying at CAD 0.3541 per DIU-hour, plus
orchestration at CAD 1.4166 per 1,000 activity runs.

Actual spend is tracked in Cost Management, filtered by the `project` tag.

## Architecture decisions

See [docs/adr](docs/adr).

## License

Apache License 2.0. See LICENSE.
