# Cloud path for the final milestone:
#   GCS bucket  = data lake for the untouched daily CSV files (source of truth)
#   BigQuery    = warehouse with the curated tables (the other tables are in elt.tf)
#   Service account for the Airflow pipeline, least privilege
#
# Not managed here on purpose: the service-account key. A key created by
# Terraform would be stored in plain text in the state file. Create it with
# gcloud instead (see README, "Create the cloud resources").

locals {
  bucket_name = coalesce(var.bucket_name, "${var.project_id}-sbb-raw")
  labels = {
    project = "on-time"
    managed = "terraform"
  }
}

# ---------------------------------------------------------------------------
# APIs
# ---------------------------------------------------------------------------
resource "google_project_service" "apis" {
  for_each = toset([
    "storage.googleapis.com",
    "bigquery.googleapis.com",
    "iam.googleapis.com",
  ])
  service            = each.value
  disable_on_destroy = false
}

# ---------------------------------------------------------------------------
# GCS: raw data lake
# Object layout: raw/ist-daten/operating_day=YYYY-MM-DD/YYYY-MM-DD_istdaten.csv
# (Hive-style prefix → one folder per operating day, easy to list/backfill.)
# ---------------------------------------------------------------------------
resource "google_storage_bucket" "raw" {
  name                        = local.bucket_name
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.allow_destroy
  labels                      = local.labels

  # ~650 MB per day ≈ 20 GB per month. Raw files are read once by the daily
  # run and afterwards only for reprocessing, so move them to cheaper
  # storage classes as they age instead of deleting the source of truth.
  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }
  lifecycle_rule {
    condition {
      age = 365
    }
    action {
      type          = "SetStorageClass"
      storage_class = "ARCHIVE"
    }
  }

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------------------
# BigQuery: warehouse
# ---------------------------------------------------------------------------
resource "google_bigquery_dataset" "warehouse" {
  dataset_id                 = var.dataset_id
  location                   = var.region
  description                = "On Time? - curated Ist-Daten tables for Central Switzerland punctuality."
  delete_contents_on_destroy = var.allow_destroy
  labels                     = local.labels

  depends_on = [google_project_service.apis]
}

# Partitioning: by operating day (DAY). Every pipeline run writes exactly one
# operating day, so a rerun replaces the rows of a single partition (DELETE +
# INSERT in one transaction, see sql/bigquery/), and every analyst query
# filters on a date range, so BigQuery only scans the days it needs.
#
# Clustering: stop_id first, then linien_text. The typical query is "this
# stop (and line) over a period", so blocks for one stop are read together
# inside each partition.
resource "google_bigquery_table" "fact_stop_event" {
  dataset_id          = google_bigquery_dataset.warehouse.dataset_id
  table_id            = "fact_stop_event"
  description         = "One journey x one stop x one operating day. Cleaned, typed, with delays."
  schema              = file("${path.module}/schemas/fact_stop_event.json")
  clustering          = ["stop_id", "linien_text"]
  deletion_protection = !var.allow_destroy
  labels              = local.labels

  time_partitioning {
    type  = "DAY"
    field = "betriebstag"
  }

  # The fact table grows by ~5k rows per day; forcing a partition filter
  # protects against accidental full-table scans.
  require_partition_filter = true
}

resource "google_bigquery_table" "mart_punctuality" {
  dataset_id          = google_bigquery_dataset.warehouse.dataset_id
  table_id            = "mart_punctuality"
  description         = "Stop x line x hour x operating day. Re-aggregate on_time_pct as SUM(on_time_trips) / SUM(trips_with_delay)."
  schema              = file("${path.module}/schemas/mart_punctuality.json")
  clustering          = ["stop_id", "linien_text"]
  deletion_protection = !var.allow_destroy
  labels              = local.labels

  time_partitioning {
    type  = "DAY"
    field = "betriebstag"
  }
}

# ---------------------------------------------------------------------------
# Service account for the pipeline (Airflow): least privilege
# ---------------------------------------------------------------------------
resource "google_service_account" "pipeline" {
  account_id   = "sbb-pipeline"
  display_name = "On Time? pipeline (Airflow)"

  depends_on = [google_project_service.apis]
}

# Write/read raw files - only in this bucket.
resource "google_storage_bucket_iam_member" "pipeline_raw" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}

# Write tables - only in this dataset.
resource "google_bigquery_dataset_iam_member" "pipeline_warehouse" {
  dataset_id = google_bigquery_dataset.warehouse.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

# Run load/query jobs (jobs are project-level in BigQuery).
resource "google_project_iam_member" "pipeline_jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}
