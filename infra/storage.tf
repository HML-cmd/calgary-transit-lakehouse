resource "azurerm_resource_group" "lake" {
  name     = "rg-lake"
  location = local.location
  tags     = local.tags
}

# Blocks deletion of the lake and vault by anyone, including Owner and the
# hard-stop Logic App. Remove the lock deliberately before any intended
# destroy.
resource "azurerm_management_lock" "lake" {
  name       = "do-not-delete"
  scope      = azurerm_resource_group.lake.id
  lock_level = "CanNotDelete"
}

resource "azurerm_storage_account" "lake" {
  name                     = "stlakehm34"
  resource_group_name      = azurerm_resource_group.lake.name
  location                 = azurerm_resource_group.lake.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  # Hierarchical namespace can't be enabled after creation.
  is_hns_enabled                  = true
  shared_access_key_enabled       = false
  default_to_oauth_authentication = true
  tags                            = local.tags

  blob_properties {
    # Short windows: deleted data stays billable for the whole period.
    delete_retention_policy {
      days = 7
    }
    container_delete_retention_policy {
      days = 7
    }
  }
}

resource "azurerm_storage_container" "zones" {
  for_each           = toset(["raw", "bronze", "silver", "gold"])
  name               = each.key
  storage_account_id = azurerm_storage_account.lake.id
}
