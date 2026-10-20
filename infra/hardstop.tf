# Azure Automation would be the usual runbook host, but no region is allowed by
# both this subscription's region policy and Automation's student-subscription
# region list, so the hard stop runs as a Consumption Logic App instead. Its
# request trigger isn't polled, so it costs nothing while idle.

locals {
  arm_auth = {
    type     = "ManagedServiceIdentity"
    audience = "https://management.azure.com/"
  }
}

resource "azurerm_logic_app_workflow" "hard_stop" {
  name                = "logic-hard-stop"
  resource_group_name = azurerm_resource_group.guardrails.name
  location            = azurerm_resource_group.guardrails.location
  tags                = local.tags

  identity {
    type = "SystemAssigned"
  }

  depends_on = [azurerm_resource_provider_registration.this["Microsoft.Logic"]]
}

# The callback URL embeds a signature, so it lands in state; state access is
# Entra ID only.
resource "azurerm_logic_app_trigger_http_request" "budget_alert" {
  name         = "budget-alert"
  logic_app_id = azurerm_logic_app_workflow.hard_stop.id
  schema       = jsonencode({})
}

resource "azurerm_logic_app_action_custom" "list_groups" {
  name         = "List_tagged_groups"
  logic_app_id = azurerm_logic_app_workflow.hard_stop.id

  body = jsonencode({
    type = "Http"
    inputs = {
      method         = "GET"
      uri            = "https://management.azure.com${data.azurerm_subscription.current.id}/resourcegroups?api-version=2021-04-01&$filter=tagName%20eq%20'hard_stop'%20and%20tagValue%20eq%20'delete'"
      authentication = local.arm_auth
    }
    runAfter = {}
  })
}

resource "azurerm_logic_app_action_custom" "delete_groups" {
  name         = "Delete_each_group"
  logic_app_id = azurerm_logic_app_workflow.hard_stop.id

  body = jsonencode({
    type    = "Foreach"
    foreach = "@body('List_tagged_groups')?['value']"
    actions = {
      Delete_group = {
        type = "Http"
        inputs = {
          method         = "DELETE"
          uri            = "https://management.azure.com@{items('Delete_each_group')?['id']}?api-version=2021-04-01"
          authentication = local.arm_auth
        }
        runAfter = {}
      }
    }
    runAfter = {
      List_tagged_groups = ["Succeeded"]
    }
  })

  depends_on = [azurerm_logic_app_action_custom.list_groups]
}

resource "azurerm_monitor_action_group" "hard_stop" {
  name                = "ag-hard-stop"
  resource_group_name = azurerm_resource_group.guardrails.name
  short_name          = "hardstop"
  tags                = local.tags

  depends_on = [azurerm_resource_provider_registration.this["Microsoft.Insights"]]

  logic_app_receiver {
    name                    = "delete-tagged-groups"
    resource_id             = azurerm_logic_app_workflow.hard_stop.id
    callback_url            = azurerm_logic_app_trigger_http_request.budget_alert.callback_url
    use_common_alert_schema = true
  }
}

# Least privilege: can list and delete resource groups, nothing else.
resource "azurerm_role_definition" "hard_stop" {
  name        = "Hard Stop Resource Group Deleter"
  scope       = data.azurerm_subscription.current.id
  description = "Reads and deletes resource groups. Used by the hard-stop workflow."

  permissions {
    actions = [
      "Microsoft.Resources/subscriptions/resourceGroups/read",
      "Microsoft.Resources/subscriptions/resourceGroups/delete",
    ]
  }

  assignable_scopes = [data.azurerm_subscription.current.id]
}

resource "azurerm_role_assignment" "hard_stop" {
  scope              = data.azurerm_subscription.current.id
  role_definition_id = azurerm_role_definition.hard_stop.role_definition_resource_id
  principal_id       = azurerm_logic_app_workflow.hard_stop.identity[0].principal_id
}
