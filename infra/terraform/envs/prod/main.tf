module "stack" {
  source = "../dev"

  project_id        = var.project_id
  region            = var.region
  zone              = var.zone
  environment       = var.environment
  api_image         = var.api_image
  ui_image          = var.ui_image
  db_user_password  = var.db_user_password
  anthropic_api_key = var.anthropic_api_key
  openfigi_api_key  = var.openfigi_api_key
  finnhub_api_key   = var.finnhub_api_key
  github_repository = var.github_repository
  allowed_origin    = var.allowed_origin

  # Prod-specific sizing
  cloud_sql_tier                   = "db-custom-2-7680"
  cloud_sql_availability           = "REGIONAL"
  cloud_sql_disk_size              = 50
  cloud_sql_deletion_protection    = true
  cloud_sql_point_in_time_recovery = true
  api_max_instances                = 10
  ui_max_instances                 = 5
  vm_machine_type                  = "e2-standard-4"
}
