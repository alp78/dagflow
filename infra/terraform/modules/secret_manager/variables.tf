variable "project_id" {
  type = string
}

variable "secret_ids" {
  type        = list(string)
  description = "List of secret IDs to create"
}

variable "secret_values" {
  type        = map(string)
  description = "Map of secret_id to secret value"
  sensitive   = true
}

variable "labels" {
  type    = map(string)
  default = {}
}
