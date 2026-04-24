resource "google_sql_database_instance" "this" {
  name                = var.instance_name
  database_version    = var.database_version
  project             = var.project_id
  region              = var.region
  deletion_protection = var.deletion_protection

  settings {
    tier              = var.tier
    availability_type = var.availability_type
    disk_type         = "PD_SSD"
    disk_size         = var.disk_size_gb
    disk_autoresize   = true

    ip_configuration {
      ipv4_enabled    = var.private_network == "" ? true : false
      private_network = var.private_network != "" ? var.private_network : null

      dynamic "authorized_networks" {
        for_each = var.authorized_networks
        content {
          name  = authorized_networks.value.name
          value = authorized_networks.value.cidr
        }
      }
    }

    backup_configuration {
      enabled                        = var.backup_enabled
      point_in_time_recovery_enabled = var.point_in_time_recovery
      start_time                     = "03:00"
    }

    database_flags {
      name  = "max_connections"
      value = tostring(var.max_connections)
    }

    user_labels = var.labels
  }
}

resource "google_sql_database" "dbs" {
  for_each = toset(var.database_names)
  name     = each.value
  instance = google_sql_database_instance.this.name
  project  = var.project_id
}

resource "google_sql_user" "this" {
  name     = var.db_user_name
  instance = google_sql_database_instance.this.name
  project  = var.project_id
  password = var.db_user_password
}
