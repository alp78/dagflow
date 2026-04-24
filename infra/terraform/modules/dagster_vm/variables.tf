variable "project_id" {
  type = string
}

variable "zone" {
  type = string
}

variable "instance_name" {
  type = string
}

variable "machine_type" {
  type    = string
  default = "e2-standard-2"
}

variable "boot_image" {
  type    = string
  default = "projects/cos-cloud/global/images/family/cos-stable"
}

variable "disk_size_gb" {
  type    = number
  default = 50
}

variable "service_account_email" {
  type = string
}

variable "subnetwork" {
  type    = string
  default = ""
}

variable "assign_external_ip" {
  type    = bool
  default = true
}

variable "artifact_registry_url" {
  type        = string
  description = "Artifact Registry URL, e.g. us-central1-docker.pkg.dev/project/repo"
}

variable "env_file_content" {
  type        = string
  description = "Content for the .env file used by docker compose on the VM"
  sensitive   = true
  default     = ""
}

variable "labels" {
  type    = map(string)
  default = {}
}
