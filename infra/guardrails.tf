# The provider's resource_providers_to_register setting left this unregistered
# on a real apply, so registration is managed as a resource instead.
# Destroying it unregisters Insights for the whole subscription.
resource "azurerm_resource_provider_registration" "insights" {
  name = "Microsoft.Insights"
}

resource "azurerm_resource_group" "guardrails" {
  name     = "rg-guardrails"
  location = local.location
  tags     = local.tags
}

resource "azurerm_monitor_action_group" "cost_alerts" {
  name                = "ag-cost-alerts"
  resource_group_name = azurerm_resource_group.guardrails.name
  short_name          = "costalerts"
  tags                = local.tags

  depends_on = [azurerm_resource_provider_registration.insights]

  email_receiver {
    name                    = "owner"
    email_address           = var.alert_email
    use_common_alert_schema = true
  }
}

# Cost data lags up to a day, so these alerts trail actual spend.
resource "azurerm_consumption_budget_subscription" "monthly" {
  name            = "budget-monthly"
  subscription_id = data.azurerm_subscription.current.id
  amount          = 10
  time_grain      = "Monthly"

  time_period {
    # Must be the first of a month; changing it replaces the budget.
    start_date = "2026-10-01T00:00:00Z"
  }

  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      operator       = "GreaterThanOrEqualTo"
      threshold      = notification.value
      threshold_type = "Actual"
      contact_groups = [azurerm_monitor_action_group.cost_alerts.id]
    }
  }

  notification {
    operator       = "GreaterThanOrEqualTo"
    threshold      = 100
    threshold_type = "Forecasted"
    contact_groups = [azurerm_monitor_action_group.cost_alerts.id]
  }
}
