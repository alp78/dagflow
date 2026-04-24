locals {
  prefix = "${var.environment}-dagflow"
  labels = { environment = var.environment, app = "dagflow" }

  database_names = [
    "dagflow",
    "dagflow_control",
    "dagster",
    "dagflow_security_shareholder",
  ]

  db_user = "dagflow"

  db_host = module.cloud_sql.private_ip != null ? module.cloud_sql.private_ip : module.cloud_sql.public_ip
  db_url  = "postgresql://${local.db_user}:${var.db_user_password}@${local.db_host}:5432"

  api_env = {
    APP_ENV                      = var.environment
    DATABASE_URL                 = "${local.db_url}/dagflow"
    DIRECT_DATABASE_URL          = "${local.db_url}/dagflow"
    CONTROL_DATABASE_URL         = "${local.db_url}/dagflow_control"
    CONTROL_DIRECT_DATABASE_URL  = "${local.db_url}/dagflow_control"
    WORKFLOW_DATABASE_URLS       = "security_shareholder=${local.db_url}/dagflow_security_shareholder"
    WORKFLOW_DIRECT_DATABASE_URLS = "security_shareholder=${local.db_url}/dagflow_security_shareholder"
    BUSINESS_TIMEZONE            = "UTC"
    AUTH_PROVIDER                = var.environment == "prod" ? "entra" : "local"
    AUTH_COOKIE_SECURE           = "true"
    ALLOWED_ORIGINS              = var.allowed_origin
    DAGSTER_PG_URL               = "${local.db_url}/dagster"
  }

  ui_env = {
    VITE_API_BASE_URL = module.api_service.uri
  }
}

# --- Networking ---

module "networking" {
  source         = "../../modules/networking"
  project_id     = var.project_id
  region         = var.region
  network_name   = "${local.prefix}-vpc"
  connector_name = "${local.prefix}-vpc-conn"
}

# --- Service Accounts ---

module "app_service_account" {
  source       = "../../modules/service_account"
  project_id   = var.project_id
  account_id   = "${local.prefix}-app"
  display_name = "Dagflow ${var.environment} app service account"
}

module "dagster_service_account" {
  source       = "../../modules/service_account"
  project_id   = var.project_id
  account_id   = "${local.prefix}-dagster"
  display_name = "Dagflow ${var.environment} Dagster service account"
}

# --- IAM Bindings ---

module "app_iam_artifact_registry" {
  source     = "../../modules/iam"
  project_id = var.project_id
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${module.app_service_account.email}"
}

module "app_iam_cloudsql" {
  source     = "../../modules/iam"
  project_id = var.project_id
  role       = "roles/cloudsql.client"
  member     = "serviceAccount:${module.app_service_account.email}"
}

module "app_iam_secrets" {
  source     = "../../modules/iam"
  project_id = var.project_id
  role       = "roles/secretmanager.secretAccessor"
  member     = "serviceAccount:${module.app_service_account.email}"
}

module "app_iam_storage" {
  source     = "../../modules/iam"
  project_id = var.project_id
  role       = "roles/storage.objectAdmin"
  member     = "serviceAccount:${module.app_service_account.email}"
}

module "dagster_iam_artifact_registry" {
  source     = "../../modules/iam"
  project_id = var.project_id
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${module.dagster_service_account.email}"
}

module "dagster_iam_cloudsql" {
  source     = "../../modules/iam"
  project_id = var.project_id
  role       = "roles/cloudsql.client"
  member     = "serviceAccount:${module.dagster_service_account.email}"
}

module "dagster_iam_secrets" {
  source     = "../../modules/iam"
  project_id = var.project_id
  role       = "roles/secretmanager.secretAccessor"
  member     = "serviceAccount:${module.dagster_service_account.email}"
}

module "dagster_iam_storage" {
  source     = "../../modules/iam"
  project_id = var.project_id
  role       = "roles/storage.objectAdmin"
  member     = "serviceAccount:${module.dagster_service_account.email}"
}

# --- Artifact Registry ---

module "artifact_registry" {
  source        = "../../modules/artifact_registry"
  project_id    = var.project_id
  location      = var.region
  repository_id = "${local.prefix}-images"
}

# --- Cloud SQL ---

module "cloud_sql" {
  source = "../../modules/cloud_sql_postgres"

  project_id             = var.project_id
  region                 = var.region
  instance_name          = "${local.prefix}-sql"
  database_names         = local.database_names
  db_user_name           = local.db_user
  db_user_password       = var.db_user_password
  tier                   = var.cloud_sql_tier
  availability_type      = var.cloud_sql_availability
  disk_size_gb           = var.cloud_sql_disk_size
  deletion_protection    = var.cloud_sql_deletion_protection
  point_in_time_recovery = var.cloud_sql_point_in_time_recovery
  private_network        = module.networking.network_self_link
  max_connections        = 200
  labels                 = local.labels

  depends_on = [module.networking]
}

# --- GCS Buckets ---

module "raw_bucket" {
  source      = "../../modules/gcs_bucket"
  project_id  = var.project_id
  location    = var.region
  bucket_name = "${local.prefix}-raw"
}

module "export_bucket" {
  source      = "../../modules/gcs_bucket"
  project_id  = var.project_id
  location    = var.region
  bucket_name = "${local.prefix}-export"
}

# --- Secret Manager ---

module "secrets" {
  source     = "../../modules/secret_manager"
  project_id = var.project_id
  labels     = local.labels
  secret_ids = [
    "${local.prefix}-db-password",
    "${local.prefix}-anthropic-api-key",
    "${local.prefix}-openfigi-api-key",
    "${local.prefix}-finnhub-api-key",
  ]
  secret_values = {
    "${local.prefix}-db-password"       = var.db_user_password
    "${local.prefix}-anthropic-api-key" = var.anthropic_api_key
    "${local.prefix}-openfigi-api-key"  = var.openfigi_api_key
    "${local.prefix}-finnhub-api-key"   = var.finnhub_api_key
  }
}

# --- Cloud Run: API ---

module "api_service" {
  source                = "../../modules/cloud_run_service"
  project_id            = var.project_id
  location              = var.region
  service_name          = "${local.prefix}-api"
  image                 = var.api_image
  service_account_email = module.app_service_account.email
  container_port        = 8000
  cpu                   = var.api_cpu
  memory                = var.api_memory
  min_instances         = 0
  max_instances         = var.api_max_instances
  vpc_connector         = module.networking.vpc_connector_id
  labels                = local.labels
  env                   = local.api_env

  secret_env = {
    ANTHROPIC_API_KEY = {
      secret  = "${local.prefix}-anthropic-api-key"
      version = "latest"
    }
  }
}

# --- Cloud Run: UI ---

module "ui_service" {
  source                = "../../modules/cloud_run_service"
  project_id            = var.project_id
  location              = var.region
  service_name          = "${local.prefix}-ui"
  image                 = var.ui_image
  service_account_email = module.app_service_account.email
  container_port        = 3000
  cpu                   = "0.5"
  memory                = "256Mi"
  min_instances         = 0
  max_instances         = var.ui_max_instances
  labels                = local.labels
  env                   = local.ui_env
}

# --- Dagster VM ---

module "dagster_vm" {
  source                = "../../modules/dagster_vm"
  project_id            = var.project_id
  zone                  = var.zone
  instance_name         = "${local.prefix}-dagster"
  machine_type          = var.vm_machine_type
  service_account_email = module.dagster_service_account.email
  artifact_registry_url = module.artifact_registry.repository_url
  labels                = local.labels
}

# --- Workload Identity Federation ---

module "wif" {
  source            = "../../modules/workload_identity_federation"
  project_id        = var.project_id
  pool_id           = "${local.prefix}-gh-pool"
  provider_id       = "${local.prefix}-gh"
  display_name      = "Dagflow ${var.environment} GitHub OIDC"
  github_repository = var.github_repository
  service_account_ids = [
    module.app_service_account.id,
    module.dagster_service_account.id,
  ]
}
