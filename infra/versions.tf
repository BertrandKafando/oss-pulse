terraform {
  required_version = ">= 1.6"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.80"
    }
  }

  # Local state, git-ignored. Never commit terraform.tfstate (AGENTS.md §9).
  # Move to a remote backend before CD runs `terraform apply` from GitHub Actions.
}

# Auth: `databricks auth login` profile locally (DATABRICKS_CONFIG_PROFILE),
# DATABRICKS_HOST + DATABRICKS_TOKEN in CI.
provider "databricks" {
  host = var.databricks_host
}
