# 1. Use Terraform for infrastructure as code

- Status: Accepted
- Date: 2026-10-11

## Context

All Azure resources must be defined as code so the environment can be
rebuilt, reviewed and destroyed predictably. The two realistic options were
Bicep (Azure-native, no state file) and Terraform (multi-cloud, keeps a state
file, larger ecosystem).

## Decision

Use Terraform 1.16 with the `hashicorp/azurerm` provider 5.x. Versions are
pinned by `required_version`, provider constraints and the committed
`.terraform.lock.hcl` files.

## Consequences

- Terraform state has to be stored and protected. See ADR 2.
- azurerm 5.0 (July 2026) removed properties that most examples still use,
  such as `storage_account_name` on `azurerm_storage_container`, and stopped
  registering resource providers by default. Syntax is taken from the 5.x
  registry docs, not from tutorials.
- Every change goes through `terraform plan`, so the exact effect is reviewed
  before it is applied.
