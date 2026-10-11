# 4. One ADLS Gen2 account with four zone containers

- Status: Accepted
- Date: 2026-10-11

## Context

The lake follows a medallion layout. Two facts shape it:

- The GTFS-Realtime endpoint only serves the current snapshot. A past snapshot
  can't be downloaded again.
- The vehicle positions contract defines Bronze as decoded records, so the
  original protobuf bytes sit before Bronze.

## Decision

One StorageV2 account, `stlakehm34`:

- Hierarchical namespace enabled. It can't be enabled after creation.
- Locally redundant storage (LRS), Hot tier.
- Four containers: `raw`, `bronze`, `silver`, `gold`.
- Blob and container soft delete kept for 7 days.

## Consequences

- `raw` keeps source files byte for byte, so decoding can be rerun after a
  bug. Ingestion writes to `raw`, not to `bronze`.
- One container per zone allows access and lifecycle rules per zone.
- LRS keeps three copies in one datacenter. A datacenter loss would lose data
  that can't be fetched again; accepted for this project's cost limits.
- Blob versioning is not available with a hierarchical namespace, so soft
  delete is the recovery mechanism. Deleted data stays billable for 7 days.
