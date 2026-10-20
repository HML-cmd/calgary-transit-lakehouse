# Creates the remote-state backend for infra/. Uses local state because a
# config can't store its state in a container it creates itself.

terraform {
  required_version = "~> 1.16"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.9"
    }
  }
}

provider "azurerm" {
  features {}
  storage_use_azuread = true
}

locals {
  location = "northcentralus"
  tags = {
    project    = "calgary-transit-lakehouse"
    managed_by = "terraform"
  }
}

data "azurerm_client_config" "current" {}

resource "azurerm_resource_group" "tfstate" {
  name     = "rg-tfstate"
  location = local.location
  tags     = local.tags
}

resource "azurerm_management_lock" "tfstate" {
  name       = "do-not-delete"
  scope      = azurerm_resource_group.tfstate.id
  lock_level = "CanNotDelete"
}

resource "azurerm_storage_account" "tfstate" {
  name                            = "sttfstatehm34"
  resource_group_name             = azurerm_resource_group.tfstate.name
  location                        = azurerm_resource_group.tfstate.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  shared_access_key_enabled       = false
  default_to_oauth_authentication = true
  tags                            = local.tags

  blob_properties {
    # Keeps prior state versions so a bad write can be rolled back.
    versioning_enabled = true

    # The resource group lock doesn't block data-plane deletes, and deleting a
    # container deletes every version in it.
    container_delete_retention_policy {
      days = 7
    }
  }
}

resource "azurerm_storage_container" "tfstate" {
  name               = "tfstate"
  storage_account_id = azurerm_storage_account.tfstate.id
}

# Owner is control-plane only; the backend's Entra ID auth needs a data role.
resource "azurerm_role_assignment" "tfstate_blob" {
  scope                = azurerm_storage_account.tfstate.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.current.object_id
}
