# 6. Budget alerts and a tag-driven hard stop

- Status: Accepted
- Date: 2026-10-11

## Context

Spending must be capped from the first deployment. The subscription has a
USD 100 credit for 12 months, but billing is in CAD. Azure budgets only send
alerts; they don't stop spending, and cost data can lag by up to a day.

Azure Automation runbooks are the usual way to act on a budget alert. For
student subscriptions, Automation accounts are limited to `eastus`, `eastus2`,
`westus`, `northeurope`, `southeastasia` and `japanwest`, and none of those is
allowed by the subscription's region policy (ADR 3).

## Decision

- A monthly subscription budget of CAD 10.
- 50% and 80% of actual spend, and 100% of forecast, email the owner.
- 100% of actual spend emails the owner and triggers the hard stop.
- The hard stop is a Consumption Logic App with a request trigger. Using its
  managed identity, it lists resource groups tagged `hard_stop = delete` and
  deletes them. Resource groups opt in through the tag.
- The identity holds a custom role with two actions: read and delete resource
  groups.
- `CanNotDelete` locks protect the lake and the state resource groups.

## Consequences

- Verified: triggering the workflow deleted a tagged test resource group,
  including the storage account inside it, while the lake stayed intact.
- The link from the budget to the action group can't be tested without real
  spend.
- Because of the reporting lag, the hard stop fires after the money is spent.
- The role can delete any unlocked resource group. Only the tag filter and the
  locks prevent misuse.
- The trigger's callback URL is a secret stored in state (see ADR 2).
- The Logic App costs nothing while idle because its trigger isn't polled.
- If the credit runs out, Azure disables the whole subscription. That remains
  the final backstop.
