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
  default = "test"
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
  default = "https://dagflow-test.example.com"
}
