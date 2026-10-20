resource "azurerm_resource_group" "ingest" {
  name     = "rg-ingest"
  location = local.location
  # Rebuildable from this config, so it opts in to the budget hard stop.
  tags = merge(local.tags, { hard_stop = "delete" })
}

resource "azurerm_data_factory" "ingest" {
  name                = "adf-ctlake-hm34"
  resource_group_name = azurerm_resource_group.ingest.name
  location            = azurerm_resource_group.ingest.location
  tags                = local.tags

  identity {
    type = "SystemAssigned"
  }

  depends_on = [azurerm_resource_provider_registration.this["Microsoft.DataFactory"]]
}
