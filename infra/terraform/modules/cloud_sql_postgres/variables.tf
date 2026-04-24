variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "instance_name" {
  type = string
}

variable "database_names" {
  type        = list(string)
  description = "List of databases to create on the instance"
}

variable "db_user_name" {
  type = string
}

variable "db_user_password" {
  type      = string
  sensitive = true
}

variable "database_version" {
  type    = string
  default = "POSTGRES_16"
}

variable "tier" {
  type    = string
  default = "db-custom-1-3840"
}

variable "availability_type" {
  type    = string
  default = "ZONAL"
}

variable "disk_size_gb" {
  type    = number
  default = 20
}

variable "deletion_protection" {
  type    = bool
  default = true
}

variable "private_network" {
  type    = string
  default = ""
}

variable "authorized_networks" {
  type = list(object({
    name = string
    cidr = string
  }))
  default = []
}

variable "backup_enabled" {
  type    = bool
  default = true
}

variable "point_in_time_recovery" {
  type    = bool
  default = false
}

variable "max_connections" {
  type    = number
  default = 200
}

variable "labels" {
  type    = map(string)
  default = {}
}
