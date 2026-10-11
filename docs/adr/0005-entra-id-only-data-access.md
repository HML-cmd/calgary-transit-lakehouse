# 5. Entra ID-only access to stored data

- Status: Accepted
- Date: 2026-10-11

## Context

A storage account key grants full access to every container and bypasses role
assignments, and Terraform records it in state. The Owner role covers the
control plane only; it doesn't grant access to blobs or secrets.

The university tenant blocks app registrations, so service principals with
client secrets aren't available. Managed identities are.

Private endpoints would hide the public endpoints but need a virtual network
and add hourly cost.

## Decision

- Shared key access is disabled on both storage accounts, and the provider
  uses Entra ID for storage data-plane calls (`storage_use_azuread = true`).
- Key Vault uses RBAC authorization, not access policies.
- Data access is granted by role assignments scoped to a single resource:
  Storage Blob Data Contributor on the lake and Key Vault Secrets Officer on
  the vault.
- Public endpoints stay enabled. Identity, not network, is the perimeter.
- Secret values are never written by Terraform.

## Consequences

- Verified: key authentication is rejected with
  `KeyBasedAuthenticationNotPermitted`; write, read and delete through Entra
  ID succeed; Terraform refreshes the lake with no changes.
- Tools that only support account keys can't be used. Non-human access uses
  managed identities with their own scoped roles.
- The endpoints are reachable from the internet, so a stolen Entra token with
  a data role could be used. Accepted for a single-developer project.
