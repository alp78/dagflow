output "network_id" {
  value = google_compute_network.this.id
}

output "network_name" {
  value = google_compute_network.this.name
}

output "network_self_link" {
  value = google_compute_network.this.self_link
}

output "vpc_connector_id" {
  value = google_vpc_access_connector.this.id
}

output "private_services_connection" {
  value = google_service_networking_connection.private.id
}
