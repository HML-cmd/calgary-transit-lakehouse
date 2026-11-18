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
grafana/provisioning/      Grafana data source provisioning
infra/bootstrap/           Terraform: remote-state storage
infra/                     Terraform: lake, Key Vault, budget, hard stop, Data Factory
src/gtfs_rt/               GTFS-Realtime collector, TripUpdates capture and Bronze loader
src/gtfs_static/           GTFS Static schemas, parsers, validators and Bronze loader
tests/                     Unit tests
docker-compose.yml         Local Redpanda broker, console and collector
docker-compose.observability.yml   Prometheus, Grafana, node_exporter, cAdvisor
docker-compose.spark.yml   Local Spark container for the Bronze loader and dbt
```

## Local development

Python 3.11 and dependencies are managed with uv.

```
uv sync
uv run pytest
docker compose -f docker-compose.yml -f docker-compose.observability.yml up -d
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
lake's path. The `--exclude` skips the models that need realtime snapshots.

### On-time performance

The Gold marts compare TripUpdates predictions with the schedule. Capture
snapshots for a while (one a minute is about 54 MB an hour), load the day into
Bronze, then build:

```
docker compose -f docker-compose.spark.yml run --rm spark python -m gtfs_rt.capture --minutes 60
docker compose -f docker-compose.spark.yml run --rm spark python -m gtfs_rt.bronze data/raw/gtfs-rt/trip_updates/ingest_date=2026-11-07
docker compose -f docker-compose.spark.yml run --rm spark dbt build --project-dir dbt
```

Snapshots are filed by their UTC date; load each `ingest_date` folder the
capture wrote. `gold.otp_system_daily` and `gold.otp_route_daily` give on-time
performance at timepoints (1 minute early to 5 minutes late);
`gold.delay_route_hourly` gives delay by route and hour.

### Realtime events

The collector polls the vehicle positions and TripUpdates feeds, saves each
new snapshot to `data/raw/gtfs-rt/`, and produces one JSON event per vehicle
or trip to the topics `gtfs-rt.vehicle-positions` and `gtfs-rt.trip-updates`.
It runs until stopped and restarts with Docker; expect about 2 GB of disk a
day, raw snapshots and topics together.

```
docker compose up -d --build collector
docker logs -f gtfs-rt-collector
docker exec redpanda-0 rpk topic consume gtfs-rt.vehicle-positions -n 1
docker compose stop collector
```

The console at http://localhost:8080 shows the topics and their messages. The
event fields are defined in [docs/contracts](docs/contracts). The collector
writes TripUpdates in the layout `gtfs_rt.capture` uses, so a day it collected
can be loaded into Bronze and the on-time performance marts as above.

To query a table or its Delta history:

```
docker compose -f docker-compose.spark.yml run --rm spark spark-sql -e "DESCRIBE HISTORY silver.stops"
```

## Azure infrastructure

All resources are in `northcentralus` and tagged
`project = calgary-transit-lakehouse`.

| Resource group | Contents |
| --- | --- |
| `rg-tfstate` | Terraform state storage `sttfstatehm34`; delete lock |
| `rg-lake` | ADLS Gen2 account `stlakehm34` with `raw`, `bronze`, `silver` and `gold` containers; Key Vault `kv-ctlake-hm34`; delete lock |
| `rg-guardrails` | Cost alert and hard-stop action groups; hard-stop Logic App `logic-hard-stop` |
| `rg-ingest` | Data Factory `adf-ctlake-hm34` with a weekly pipeline that copies the GTFS Static zip into `raw`; tagged `hard_stop = delete` |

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

### Cost model

| Resource | Billed by | Idle cost |
| --- | --- | --- |
| Storage accounts | GB stored and operations | Near zero; `raw` grows about 10 MB a week |
| Key Vault (Standard) | Operations | Zero |
| Logic App (Consumption) | Action executions; the request trigger isn't polled | Zero |
| Data Factory | Activity and trigger runs; copy time in DIU-hours | CAD 1.13 a month per pipeline with no runs; each weekly run costs under CAD 0.01 |
| Action groups | Notifications sent | Zero |
| Budget, locks, roles, provider registrations | Not billed | Zero |

Data Factory rates are CAD list prices for `northcentralus`, checked
2026-10-20. Both measured runs, a 15-second and a 90-second copy at 4 DIUs,
billed 0.0167 DIU-hours of copying at CAD 0.3541 per DIU-hour, plus
orchestration at CAD 1.4166 per 1,000 activity runs.

Actual spend is tracked in Cost Management, filtered by the `project` tag.

## Architecture decisions

See [docs/adr](docs/adr).

## License

Apache License 2.0. See LICENSE.
