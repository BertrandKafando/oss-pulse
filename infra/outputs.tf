output "schemas" {
  description = "Fully qualified schema names."
  value       = sort([for s in databricks_schema.this : s.id])
}

output "landing_volume_paths" {
  description = "Landing volume path per environment."
  value       = { for env, v in databricks_volume.landing : env => "/Volumes/${v.catalog_name}/${v.schema_name}/${v.name}" }
}
