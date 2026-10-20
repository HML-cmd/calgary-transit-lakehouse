terraform {
  required_version = "~> 1.16"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.9"
    }
  }

  # Created by infra/bootstrap. Backend blocks can't read variables.
  backend "azurerm" {
    resource_group_name  = "rg-tfstate"
    storage_account_name = "sttfstatehm34"
    container_name       = "tfstate"
    key                  = "infra.tfstate"
    use_azuread_auth     = true
  }
}

provider "azurerm" {
  features {}
  # The lake account has shared keys disabled, so storage data-plane calls
  # must use Entra ID.
  storage_use_azuread = true
}

locals {
  # The subscription's region policy only allows northcentralus, mexicocentral,
  # swedencentral, norwayeast and denmarkeast.
  location = "northcentralus"
  tags = {
    project    = "calgary-transit-lakehouse"
    managed_by = "terraform"
  }
}

data "azurerm_subscription" "current" {}

# The provider's resource_providers_to_register setting left these unregistered
# on a real apply, so registration is managed as resources instead. Destroying
# one unregisters that namespace for the whole subscription.
resource "azurerm_resource_provider_registration" "this" {
  for_each = toset(["Microsoft.DataFactory", "Microsoft.Insights", "Microsoft.KeyVault", "Microsoft.Logic"])
  name     = each.key
}

moved {
  from = azurerm_resource_provider_registration.insights
  to   = azurerm_resource_provider_registration.this["Microsoft.Insights"]
}
