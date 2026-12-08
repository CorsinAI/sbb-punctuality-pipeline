output "bucket_name" {
  description = "Raw-data bucket (set GCS_BUCKET in .env to this)."
  value       = google_storage_bucket.raw.name
}

output "dataset_id" {
  description = "BigQuery dataset (set BQ_DATASET in .env to this)."
  value       = google_bigquery_dataset.warehouse.dataset_id
}

output "pipeline_service_account" {
  description = "Service account for Airflow; create its key with gcloud (see README)."
  value       = google_service_account.pipeline.email
}
