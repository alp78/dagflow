variable "project_id" {
  type = string
}

variable "pool_id" {
  type = string
}

variable "provider_id" {
  type = string
}

variable "display_name" {
  type = string
}

variable "github_repository" {
  type = string
}

variable "service_account_ids" {
  type        = list(string)
  description = "Service account resource IDs to grant WIF impersonation"
  default     = []
}
