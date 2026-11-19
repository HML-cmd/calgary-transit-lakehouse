# 12. Streaming sessions on Event Hubs and Databricks

- Status: Accepted
- Date: 2026-11-18

## Context

The streaming jobs (ADR 11) run locally against Redpanda. They also need to run
on Azure Databricks with checkpoints in cloud storage. Databricks in Azure
can't reach the broker on the developer's machine, and the monthly budget is
CAD 10 (ADR 6).

Prices for `northcentralus`, from the Azure retail prices API on 2026-11-18,
in CAD:

| Resource | Rate |
| --- | --- |
| Event Hubs Standard throughput unit | 0.0421 an hour |
| Event Hubs Standard Kafka endpoint | 0.1263 an hour |
| Databricks Premium all-purpose DBU | 0.7721 per DBU-hour |
| Standard_D4s_v3 VM (4 vCPU, 16 GB) | 0.2807 an hour |
| NAT gateway | 0.0632 an hour, plus 0.0632 per GB |

The subscription allows 6 vCPUs in the region and none in the Dv5 families;
the Dv3 family allows 4. Azure refuses trial-tier Databricks workspaces on
Azure for Students subscriptions, and the Standard tier is retired, so the
workspace is Premium. Event Hubs Basic has no Kafka endpoint. A Databricks workspace on its default
network gets a NAT gateway, billed for as long as the workspace exists: about
CAD 46 a month.

## Decision

- Event Hubs Standard (one throughput unit) is the cloud broker, with one
  event hub per topic under the local topic names. A second collector sends to
  it with a send-only key and saves no raw snapshots, since the local
  collector already does.
- A Premium Databricks workspace runs `notebooks/stream_gtfs_rt.py`
  from a Git folder of the repository, on a single-node Runtime 15.4 LTS
  cluster of one `Standard_D4s_v3`, which fits the quota. It reads Event Hubs with a listen-only key kept in a Databricks
  secret scope. Tables are Unity Catalog managed tables in the workspace
  catalog; checkpoints are in a Unity Catalog volume.
- Both live in `rg-stream`, created only while the Terraform variable
  `streaming_session` is true. A session is: apply with it true, run, collect
  evidence, apply with it false. `rg-stream` is tagged for the hard stop.
- Sessions are kept for when the pipeline needs showing in Azure; development
  and testing stay local.

## Consequences

- A two-hour session costs about CAD 2.20: Databricks units 1.16 (0.75 an
  hour for this VM), the VM 0.56, Event Hubs 0.34, the NAT gateway 0.13, plus
  a little for data and storage. Left running, Event Hubs alone
  would cost about CAD 122 a month.
- The workspace, its tables and its checkpoints are deleted with `rg-stream`
  after each session. The local run keeps the long-lived tables.
- Event Hubs Standard takes only uncompressed Kafka batches, so the cloud
  collector sends without compression.
- Event Hubs keys are shared-access keys, while the storage accounts accept
  Entra ID only (ADR 5); the Kafka protocol needs them. They exist only
  during a session.
