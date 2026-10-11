# Calgary Transit Lakehouse Pipeline

Data platform for Calgary Transit's GTFS Static and GTFS-Realtime feeds,
organized as a raw/Bronze/Silver/Gold lakehouse on Azure Data Lake Storage
Gen2.

## Project structure

```
docs/adr/                  Architecture decision records
docs/contracts/            Data contracts for produced records
grafana/provisioning/      Grafana data source provisioning
infra/bootstrap/           Terraform: remote-state storage
infra/                     Terraform: lake, Key Vault, budget, hard stop
src/gtfs_static/           GTFS Static schemas, parsers and validators
tests/                     Unit tests
docker-compose.yml         Local Redpanda broker and console
docker-compose.observability.yml   Prometheus, Grafana, node_exporter, cAdvisor
```

## Local development

Python 3.11 and dependencies are managed with uv.

```
uv sync
uv run pytest
docker compose -f docker-compose.yml -f docker-compose.observability.yml up -d
```

## Azure infrastructure

All resources are in `northcentralus` and tagged
`project = calgary-transit-lakehouse`.

| Resource group | Contents |
| --- | --- |
| `rg-tfstate` | Terraform state storage `sttfstatehm34`; delete lock |
| `rg-lake` | ADLS Gen2 account `stlakehm34` with `raw`, `bronze`, `silver` and `gold` containers; Key Vault `kv-ctlake-hm34`; delete lock |
| `rg-guardrails` | Cost alert and hard-stop action groups; hard-stop Logic App `logic-hard-stop` |

At subscription scope: a monthly budget of CAD 10 and a custom role that
lets the hard stop read and delete resource groups.

Both storage accounts accept Entra ID only; shared keys are disabled.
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

### Cost model

| Resource | Billed by | Idle cost |
| --- | --- | --- |
| Storage accounts | GB stored and operations | Near zero while empty |
| Key Vault (Standard) | Operations | Zero |
| Logic App (Consumption) | Action executions; the request trigger isn't polled | Zero |
| Action groups | Notifications sent | Zero |
| Budget, locks, roles, provider registrations | Not billed | Zero |

Actual spend is tracked in Cost Management, filtered by the `project` tag.

## Architecture decisions

See [docs/adr](docs/adr).

## License

Apache License 2.0. See LICENSE.
