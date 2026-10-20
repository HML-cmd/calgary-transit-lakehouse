# Ingestion only writes source files, so the factory gets no access beyond raw.
resource "azurerm_role_assignment" "adf_raw" {
  scope                = azurerm_storage_container.zones["raw"].id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_data_factory.ingest.identity[0].principal_id
  # Skips the Entra ID lookup, which can fail while a new identity replicates.
  principal_type = "ServicePrincipal"
}

# azurerm_data_factory_linked_service_web creates the Web Table connector, which
# parses HTML tables; file copies need the HTTP connector.
resource "azurerm_data_factory_linked_custom_service" "calgary_http" {
  name            = "ls_calgary_http"
  data_factory_id = azurerm_data_factory.ingest.id
  type            = "HttpServer"

  type_properties_json = jsonencode({
    url                               = "https://data.calgary.ca/"
    authenticationType                = "Anonymous"
    enableServerCertificateValidation = true
  })
}

resource "azurerm_data_factory_linked_service_data_lake_storage_gen2" "lake" {
  name                 = "ls_lake"
  data_factory_id      = azurerm_data_factory.ingest.id
  url                  = azurerm_storage_account.lake.primary_dfs_endpoint
  use_managed_identity = true
}

# Custom datasets: the typed Binary dataset has no ADLS Gen2 location, and its
# HTTP location requires path and filename, which ADF doesn't document for HTTP.
resource "azurerm_data_factory_custom_dataset" "gtfs_static_http" {
  name            = "ds_gtfs_static_http"
  data_factory_id = azurerm_data_factory.ingest.id
  type            = "Binary"

  linked_service {
    name = azurerm_data_factory_linked_custom_service.calgary_http.name
  }

  # Redirects to the current upload's file ID, which changes with each release.
  type_properties_json = jsonencode({
    location = {
      type        = "HttpServerLocation"
      relativeUrl = "download/npk7-z3bj/application%2Fzip"
    }
  })
}

resource "azurerm_data_factory_custom_dataset" "gtfs_static_raw" {
  name            = "ds_gtfs_static_raw"
  data_factory_id = azurerm_data_factory.ingest.id
  type            = "Binary"

  linked_service {
    name = azurerm_data_factory_linked_service_data_lake_storage_gen2.lake.name
  }

  parameters = {
    folder = ""
  }

  type_properties_json = jsonencode({
    location = {
      type       = "AzureBlobFSLocation"
      fileSystem = azurerm_storage_container.zones["raw"].name
      folderPath = { value = "@dataset().folder", type = "Expression" }
      fileName   = "CT_GTFS.zip"
    }
  })
}

resource "azurerm_data_factory_pipeline" "ingest_gtfs_static" {
  name            = "pl_ingest_gtfs_static"
  data_factory_id = azurerm_data_factory.ingest.id
  concurrency     = 1

  activities_json = jsonencode([
    {
      name      = "CopyGtfsStatic"
      type      = "Copy"
      dependsOn = []
      # Caps billed time if the source hangs.
      policy = {
        timeout                = "0.00:10:00"
        retry                  = 0
        retryIntervalInSeconds = 30
        secureInput            = false
        secureOutput           = false
      }
      typeProperties = {
        source = {
          type          = "BinarySource"
          storeSettings = { type = "HttpReadSettings", requestMethod = "GET" }
        }
        sink = {
          type          = "BinarySink"
          storeSettings = { type = "AzureBlobFSWriteSettings" }
        }
        enableStaging = false
      }
      inputs = [{
        referenceName = azurerm_data_factory_custom_dataset.gtfs_static_http.name
        type          = "DatasetReference"
      }]
      outputs = [{
        referenceName = azurerm_data_factory_custom_dataset.gtfs_static_raw.name
        type          = "DatasetReference"
        parameters = {
          # Run date in UTC; a rerun on the same day overwrites that day's file.
          folder = {
            value = "@concat('gtfs-static/ingest_date=', formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd'))"
            type  = "Expression"
          }
        }
      }]
    }
  ])
}

# UTC, like the ingest_date folder. Left unset, ADF stores an empty time zone,
# which its docs don't define. The feed is published irregularly; weekly keeps
# billed runs low.
resource "azurerm_data_factory_trigger_schedule" "weekly_gtfs_static" {
  name            = "tr_weekly_gtfs_static"
  data_factory_id = azurerm_data_factory.ingest.id
  frequency       = "Week"
  interval        = 1
  start_time      = "2026-10-20T00:00:00Z"
  time_zone       = "UTC"

  schedule {
    days_of_week = ["Monday"]
    hours        = [15]
    minutes      = [0]
  }

  pipeline {
    name = azurerm_data_factory_pipeline.ingest_gtfs_static.name
  }
}
