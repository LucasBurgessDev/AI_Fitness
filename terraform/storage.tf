resource "google_storage_bucket" "pipeline_bucket" {
  name                        = var.bucket
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = false

  depends_on = [google_project_service.apis["storage.googleapis.com"]]
}

resource "google_storage_bucket_iam_member" "sa_object_admin" {
  bucket = google_storage_bucket.pipeline_bucket.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${var.sa_email}"
}

resource "google_artifact_registry_repository" "health_jobs" {
  repository_id = "health-jobs"
  format        = "DOCKER"
  location      = var.region

  # Every deploy stores a new build, and storage is charged for. Keep the ten newest of
  # each image, which includes the one that's running, and delete the rest. A keep rule
  # always beats a delete rule.
  cleanup_policies {
    id     = "keep-ten-newest"
    action = "KEEP"
    most_recent_versions {
      keep_count = 10
    }
  }
  cleanup_policies {
    id     = "delete-the-rest"
    action = "DELETE"
    condition {
      tag_state             = "ANY"
      package_name_prefixes = ["cycling-coach", "garmin-fitness-daily"] # only this app's own builds
    }
  }

  depends_on = [google_project_service.apis["artifactregistry.googleapis.com"]]
}
