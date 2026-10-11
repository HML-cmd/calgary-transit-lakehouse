# 3. Deploy all resources to North Central US

- Status: Accepted
- Date: 2026-10-11

## Context

The subscription is Azure for Students. Its `sys.regionrestriction` policy
only allows resources in `northcentralus`, `mexicocentral`, `swedencentral`,
`norwayeast` and `denmarkeast`. Resource groups are not restricted, so the
policy only surfaces when a resource is created. `canadacentral` is not
allowed.

A region is hard to change later: storage can't be moved, and services that
exchange data should share a region to avoid transfer charges.

## Decision

Deploy every resource to `northcentralus`.

## Consequences

- It is the closest allowed region to Calgary.
- Data is stored in the United States. The source feeds are public Calgary
  open data, so there is no residency requirement.
- Some Azure services restrict student subscriptions to their own region
  lists. Azure Automation's list has no overlap with this policy. See ADR 6.
