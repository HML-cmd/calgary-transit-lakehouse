# 2. Store Terraform state in Azure Storage

- Status: Accepted
- Date: 2026-10-11

## Context

State maps configuration to real resources and stores every attribute the
provider returns in plaintext, including secrets such as storage account keys
and the hard-stop trigger's callback URL. Local state is lost with the laptop,
which would leave billing resources that Terraform no longer tracks.

Options considered:

| Option | Trade-off |
| --- | --- |
| Local file | No setup; single point of failure; secrets on disk |
| Azure Storage | Survives laptop loss, blob-lease locking; needs a bootstrap config |
| HCP Terraform | No bootstrap; adds a second credential and a third-party vendor |

## Decision

Use the `azurerm` backend: container `tfstate` in storage account
`sttfstatehm34`, authenticated with Entra ID (`use_azuread_auth = true`).
The account is created by a separate config, `infra/bootstrap`, which keeps
its own small state locally because a config can't store its state in storage
it creates.

The state account has shared keys disabled, blob versioning on, 7-day
container soft delete, and a `CanNotDelete` lock on its resource group.

## Consequences

- Reading or writing state requires the Storage Blob Data Contributor role.
  Owner alone is not enough.
- Versioning allows rolling back a corrupted state write.
- Container soft delete recovers a deleted `tfstate` container for 7 days.
  Verified: a deleted test container was still listed with
  `--include-deleted`.
- The bootstrap's local state is gitignored. If it is lost, its five
  resources still exist and can be re-imported.
- `Microsoft.Storage` must be registered on the subscription before the
  bootstrap runs.
- Destroying the state account requires removing the lock first, by design.
