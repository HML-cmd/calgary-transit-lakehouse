# Event Hubs and a Databricks workspace for a streaming session. Both bill by
# the hour whether used or not (the workspace through the NAT gateway Databricks
# adds to its managed network), so they exist only while
# streaming_session = true. Turn it on for a session and off afterwards.

variable "streaming_session" {
  description = "Create the Event Hubs namespace and Databricks workspace for a streaming session."
  type        = bool
  default     = false
}

locals {
  stream_count  = var.streaming_session ? 1 : 0
  stream_topics = toset(["gtfs-rt.vehicle-positions", "gtfs-rt.trip-updates"])
}

resource "azurerm_resource_group" "stream" {
  count    = local.stream_count
  name     = "rg-stream"
  location = local.location
  # Rebuildable from this config, so it opts in to the budget hard stop.
  tags = merge(local.tags, { hard_stop = "delete" })
}

resource "azurerm_eventhub_namespace" "stream" {
  count               = local.stream_count
  name                = "evhns-ctlake-hm34"
  resource_group_name = azurerm_resource_group.stream[0].name
  location            = azurerm_resource_group.stream[0].location
  # Basic has no Kafka endpoint. One throughput unit is 1 MB/s in.
  sku                 = "Standard"
  capacity            = 1
  minimum_tls_version = "1.2"
  # Kafka clients authenticate with SAS connection strings.
  local_authentication_enabled = true
  tags                         = local.tags
}

# An event hub is a Kafka topic, under the same names as the local broker's.
resource "azurerm_eventhub" "topics" {
  for_each          = var.streaming_session ? local.stream_topics : toset([])
  name              = each.key
  namespace_id      = azurerm_eventhub_namespace.stream[0].id
  partition_count   = 3
  message_retention = 1
}

resource "azurerm_eventhub_namespace_authorization_rule" "collector" {
  count               = local.stream_count
  name                = "collector-send"
  namespace_name      = azurerm_eventhub_namespace.stream[0].name
  resource_group_name = azurerm_resource_group.stream[0].name
  send                = true
  listen              = false
  manage              = false
}

resource "azurerm_eventhub_namespace_authorization_rule" "databricks" {
  count               = local.stream_count
  name                = "databricks-listen"
  namespace_name      = azurerm_eventhub_namespace.stream[0].name
  resource_group_name = azurerm_resource_group.stream[0].name
  send                = false
  listen              = true
  manage              = false
}

resource "azurerm_databricks_workspace" "stream" {
  count               = local.stream_count
  name                = "dbw-ctlake-hm34"
  resource_group_name = azurerm_resource_group.stream[0].name
  location            = azurerm_resource_group.stream[0].location
  # The trial tier isn't offered to Azure for Students subscriptions, and
  # Standard is retired.
  sku                         = "premium"
  managed_resource_group_name = "rg-stream-databricks"
  tags                        = local.tags
}

output "eventhubs_bootstrap_servers" {
  value = var.streaming_session ? "${azurerm_eventhub_namespace.stream[0].name}.servicebus.windows.net:9093" : null
}

output "eventhubs_send_connection_string" {
  value     = var.streaming_session ? azurerm_eventhub_namespace_authorization_rule.collector[0].primary_connection_string : null
  sensitive = true
}

output "eventhubs_listen_connection_string" {
  value     = var.streaming_session ? azurerm_eventhub_namespace_authorization_rule.databricks[0].primary_connection_string : null
  sensitive = true
}

output "databricks_workspace_url" {
  value = var.streaming_session ? azurerm_databricks_workspace.stream[0].workspace_url : null
}
