variable "project_id" {
  type = string
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "zone" {
  type    = string
  default = "us-central1-a"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "api_image" {
  type = string
}

variable "ui_image" {
  type = string
}

variable "db_user_password" {
  type      = string
  sensitive = true
}

variable "anthropic_api_key" {
  type      = string
  sensitive = true
  default   = ""
}

variable "openfigi_api_key" {
  type      = string
  sensitive = true
  default   = ""
}

variable "finnhub_api_key" {
  type      = string
  sensitive = true
  default   = ""
}

variable "github_repository" {
  type = string
}

variable "allowed_origin" {
  type    = string
  default = "https://dagflow-dev.example.com"
}

# --- Env-specific sizing (overridden by test/prod) ---

variable "cloud_sql_tier" {
  type    = string
  default = "db-custom-1-3840"
}

variable "cloud_sql_availability" {
  type    = string
  default = "ZONAL"
}

variable "cloud_sql_disk_size" {
  type    = number
  default = 20
}

variable "cloud_sql_deletion_protection" {
  type    = bool
  default = false
}

variable "cloud_sql_point_in_time_recovery" {
  type    = bool
  default = false
}

variable "api_cpu" {
  type    = string
  default = "1"
}

variable "api_memory" {
  type    = string
  default = "1Gi"
}

variable "api_max_instances" {
  type    = number
  default = 3
}

variable "ui_max_instances" {
  type    = number
  default = 2
}

variable "vm_machine_type" {
  type    = string
  default = "e2-standard-2"
}
