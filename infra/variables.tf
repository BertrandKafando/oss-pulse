variable "databricks_host" {
  description = "Workspace URL, e.g. https://dbc-xxxx.cloud.databricks.com"
  type        = string
}

variable "catalog" {
  description = "Unity Catalog catalog holding every environment (isolated by schema prefix)."
  type        = string
  default     = "workspace"
}

variable "environments" {
  description = "Schema prefixes, one per environment."
  type        = set(string)
  default     = ["dev", "prod"]

  validation {
    condition     = alltrue([for e in var.environments : contains(["dev", "prod"], e)])
    error_message = "Environments must be dev and/or prod."
  }
}

variable "deployers" {
  description = <<-EOT
    Principal that deploys and runs the jobs of each environment, keyed by env.
    For a service principal use its application ID, e.g. { prod = "e3cbe1e2-..." }.
    It gets USE_CATALOG on the catalog and ALL_PRIVILEGES on that env's schemas only.
  EOT
  type        = map(string)
  default     = {}

  validation {
    condition     = alltrue([for e in keys(var.deployers) : contains(["dev", "prod"], e)])
    error_message = "deployers keys must be dev and/or prod."
  }
}

variable "marts_readers" {
  description = "Principals (users or groups) granted read access to <env>_marts."
  type        = set(string)
  default     = []
}
