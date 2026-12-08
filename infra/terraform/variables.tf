variable "project_id" {
  description = "GCP project ID (e.g. sbb-punctuality-123456)."
  type        = string
}

variable "region" {
  description = "Location for the bucket and the BigQuery dataset. europe-west6 = Zurich: data stays in Switzerland, and GCS -> BigQuery loads need both in the same location."
  type        = string
  default     = "europe-west6"
}

variable "bucket_name" {
  description = "Name of the raw-data bucket (globally unique). Defaults to <project_id>-sbb-raw."
  type        = string
  default     = null
}

variable "dataset_id" {
  description = "BigQuery dataset for the curated tables."
  type        = string
  default     = "sbb_punctuality"
}

variable "allow_destroy" {
  description = "If true, `terraform destroy` also deletes bucket objects and table data. Keep false unless tearing the project down."
  type        = bool
  default     = false
}
