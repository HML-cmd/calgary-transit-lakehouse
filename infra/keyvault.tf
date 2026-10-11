resource "azurerm_key_vault" "main" {
  name                = "kv-ctlake-hm34"
  resource_group_name = azurerm_resource_group.lake.name
  location            = azurerm_resource_group.lake.location
  tenant_id           = data.azurerm_subscription.current.tenant_id
  sku_name            = "standard"
  # Fixed at creation; 7 is the minimum.
  soft_delete_retention_days = 7
  # Off while iterating: once on it can't be disabled, and a destroyed vault's
  # name stays reserved for the full retention period.
  purge_protection_enabled   = false
  rbac_authorization_enabled = true
  tags                       = local.tags

  depends_on = [azurerm_resource_provider_registration.this["Microsoft.KeyVault"]]
}
