# 7. Batch ingestion of GTFS Static with Azure Data Factory

- Status: Accepted
- Date: 2026-10-20

## Context

Calgary publishes GTFS Static as one zip, `CT_GTFS.zip` (about 10 MB), at a
stable download URL that redirects to the current upload. Updates are
irregular, and the feed has no `feed_info.txt`, so there is no feed version to
compare between downloads.

The zip has to reach the lake on a schedule without a machine running locally.
Earlier decisions constrain how: no service principals with secrets (ADR 5),
resources in `northcentralus` (ADR 3), and a CAD 10 monthly budget (ADR 6).

Many medallion layouts land ingested files directly in Bronze. In this lake,
Bronze holds decoded records and source bytes go to `raw` (ADR 4).

## Decision

- Azure Data Factory `adf-ctlake-hm34` in its own resource group, `rg-ingest`.
  Terraform rebuilds both, so the group is tagged `hard_stop = delete`.
- One pipeline, `pl_ingest_gtfs_static`, with one Copy activity that copies
  the zip as Binary from the HTTP connector to the ADLS Gen2 connector on the
  Azure integration runtime. No Mapping Data Flows, which run on a Spark
  cluster, and no managed virtual network, which bills activities at higher
  rates.
- The landing step writes to `raw` at
  `gtfs-static/ingest_date=YYYY-MM-DD/CT_GTFS.zip`, dated by the run in UTC.
  Decoding into Bronze is a separate, later step.
- The factory authenticates with its system-assigned managed identity, which
  holds Storage Blob Data Contributor on the `raw` container only.
- A schedule trigger runs the pipeline every Monday at 15:00 UTC.

## Consequences

- Verified: a manual run copied 10,039,995 bytes, and the landed blob's
  SHA-256 matched a direct download. The identity's only role assignment is
  scoped to `raw`. The trigger reads back as `Started` in `UTC`.
- ADF reports data consistency verification as unsupported for an HTTP
  source, so byte-for-byte checks are manual.
- With no feed version to compare, every run stores a snapshot even when the
  feed hasn't changed: about 10 MB a week.
- A rerun on the same UTC day overwrites that day's snapshot.
- Each run costs under CAD 0.01 (see the README cost model). A pipeline with
  no runs in a month is billed anyway; the weekly trigger avoids that charge.
- azurerm 5.9 has no typed resources for ADF's HTTP connector or for a Binary
  dataset on ADLS Gen2, so those are written as ADF JSON.
  `infra/gtfs_static_ingest.tf` says why each one is custom.
- If the hard stop deletes `rg-ingest`, `terraform apply` rebuilds it with a
  new identity and role assignment. Landed data in `rg-lake` is unaffected.
