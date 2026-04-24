variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "network_name" {
  type    = string
  default = "dagflow-vpc"
}

variable "connector_name" {
  type    = string
  default = "dagflow-vpc-connector"
}

variable "connector_cidr" {
  type    = string
  default = "10.8.0.0/28"
}

variable "connector_min_throughput" {
  type    = number
  default = 200
}

variable "connector_max_throughput" {
  type    = number
  default = 300
}

variable "private_services_cidr" {
  type    = string
  default = "10.64.0.0/20"
}
