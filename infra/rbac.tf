# Owner covers the control plane only. With shared keys disabled, data-plane
# access to the lake and the vault exists only through these roles. They are
# granted to whoever runs terraform apply.
data "azurerm_client_config" "current" {}

resource "azurerm_role_assignment" "operator_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.current.object_id
}

resource "azurerm_role_assignment" "operator_secrets" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}
