locals {
  layers = ["landing", "bronze", "staging", "intermediate", "marts"]

  schemas = {
    for pair in setproduct(var.environments, local.layers) :
    "${pair[0]}_${pair[1]}" => { env = pair[0], layer = pair[1] }
  }

  # One grant per (schema of the env, deployer of that env).
  deployer_schema_grants = {
    for key, s in local.schemas : key => {
      schema    = key
      principal = var.deployers[s.env]
    } if contains(keys(var.deployers), s.env)
  }

  marts_grants = {
    for pair in setproduct(var.environments, var.marts_readers) :
    "${pair[0]}/${pair[1]}" => { env = pair[0], principal = pair[1] }
  }
}

resource "databricks_schema" "this" {
  for_each = local.schemas

  catalog_name = var.catalog
  name         = each.key
  comment      = "OSS Pulse ${each.value.layer} layer (${each.value.env}). Managed by Terraform."
  properties = {
    project = "oss-pulse"
    env     = each.value.env
    layer   = each.value.layer
  }
}

# Raw hourly GH Archive files: /Volumes/<catalog>/<env>_landing/gharchive/
resource "databricks_volume" "landing" {
  for_each = var.environments

  catalog_name = var.catalog
  schema_name  = databricks_schema.this["${each.key}_landing"].name
  name         = "gharchive"
  volume_type  = "MANAGED"
  comment      = "Raw GH Archive .json.gz files (${each.key})."
}

# Auto Loader checkpoints: /Volumes/<catalog>/<env>_bronze/checkpoints/
resource "databricks_volume" "checkpoints" {
  for_each = var.environments

  catalog_name = var.catalog
  schema_name  = databricks_schema.this["${each.key}_bronze"].name
  name         = "checkpoints"
  volume_type  = "MANAGED"
  comment      = "Auto Loader checkpoints for bronze (${each.key})."
}

# Deployers (e.g. the GitHub Actions service principal for prod) own their env only.
# databricks_grant is non-authoritative: it never revokes other principals' grants.
# One USE_CATALOG grant per principal (deployers and marts readers): two grant
# resources on the same catalog/principal pair would overwrite each other.
resource "databricks_grant" "catalog_usage" {
  for_each = setunion(toset(values(var.deployers)), var.marts_readers)

  catalog    = var.catalog
  principal  = each.value
  privileges = ["USE_CATALOG"]
}

moved {
  from = databricks_grant.deployer_catalog
  to   = databricks_grant.catalog_usage
}

resource "databricks_grant" "deployer_schema" {
  for_each = local.deployer_schema_grants

  schema     = databricks_schema.this[each.value.schema].id
  principal  = each.value.principal
  privileges = ["ALL_PRIVILEGES"]
}

# Non-authoritative grants: only adds read access on marts, never revokes others.
resource "databricks_grant" "marts_read" {
  for_each = local.marts_grants

  schema     = databricks_schema.this["${each.value.env}_marts"].id
  principal  = each.value.principal
  privileges = ["USE_SCHEMA", "SELECT"]
}
