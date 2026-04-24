locals {
  startup_script = <<-SCRIPT
    #!/usr/bin/env bash
    set -euo pipefail

    WORK_DIR=/opt/dagflow

    # Container-Optimized OS has Docker pre-installed.
    # Install docker compose plugin.
    if ! docker compose version &>/dev/null; then
      mkdir -p /usr/local/lib/docker/cli-plugins
      curl -fsSL "https://github.com/docker/compose/releases/latest/download/docker-compose-linux-$(uname -m)" \
        -o /usr/local/lib/docker/cli-plugins/docker-compose
      chmod +x /usr/local/lib/docker/cli-plugins/docker-compose
    fi

    # Authenticate with Artifact Registry
    gcloud auth configure-docker "$(echo '${var.artifact_registry_url}' | cut -d/ -f1)" --quiet

    mkdir -p "$WORK_DIR"

    # Write env file if provided
    if [ -n '${var.env_file_content}' ]; then
      cat > "$WORK_DIR/.env" <<'ENVEOF'
    ${var.env_file_content}
    ENVEOF
    fi

    # Pull latest images and restart
    cd "$WORK_DIR"
    if [ -f docker-compose.yml ]; then
      docker compose pull
      docker compose up -d --remove-orphans
    fi
  SCRIPT
}

resource "google_compute_instance" "this" {
  name         = var.instance_name
  project      = var.project_id
  zone         = var.zone
  machine_type = var.machine_type
  tags         = ["dagflow", "dagster"]
  labels       = var.labels

  boot_disk {
    initialize_params {
      image = var.boot_image
      size  = var.disk_size_gb
      type  = "pd-ssd"
    }
  }

  network_interface {
    network    = "default"
    subnetwork = var.subnetwork != "" ? var.subnetwork : null

    dynamic "access_config" {
      for_each = var.assign_external_ip ? [1] : []
      content {}
    }
  }

  metadata = {
    enable-oslogin = "TRUE"
    startup-script = local.startup_script
  }

  service_account {
    email  = var.service_account_email
    scopes = ["cloud-platform"]
  }
}
