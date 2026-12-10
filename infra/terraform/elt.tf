# Cloud ELT path (DAG cloud_daily): external tables over the data lake, staging,
# dimensions and DQ results. Bucket, dataset, fact, mart and the service account
# are defined in main.tf.

locals {
  lake_prefix = "gs://${google_storage_bucket.raw.name}/raw/ist-daten"

  # Tables written by sql/bigquery/*.sql and src/cloud/bq_dq.py.
  elt_tables = {
    stg_stop_event = {
      description = "One journey x one stop x one operating day. Our stops only, values as text."
      partitioned = true
      clustering  = ["stop_id"]
    }
    dim_stop = {
      description = "Dimension: one stop."
      partitioned = false
      clustering  = null
    }
    dim_line = {
      description = "Dimension: one operator + product + line."
      partitioned = false
      clustering  = null
    }
    dim_date = {
      description = "Dimension: one calendar day."
      partitioned = false
      clustering  = null
    }
    dq_check_result = {
      description = "One data-quality check x one operating day (latest run wins)."
      partitioned = true
      clustering  = null
    }
  }
}

resource "google_bigquery_table" "elt" {
  for_each = local.elt_tables

  dataset_id          = google_bigquery_dataset.warehouse.dataset_id
  table_id            = each.key
  description         = each.value.description
  schema              = file("${path.module}/schemas/${each.key}.json")
  clustering          = each.value.clustering
  deletion_protection = !var.allow_destroy
  labels              = local.labels

  dynamic "time_partitioning" {
    for_each = each.value.partitioned ? [1] : []
    content {
      type  = "DAY"
      field = "betriebstag"
    }
  }
}

# Stop list: the CSV in the repo is the only source, Terraform uploads changes.
resource "google_storage_bucket_object" "stops" {
  name         = "ref/stops_central_ch.csv"
  bucket       = google_storage_bucket.raw.name
  source       = "${path.module}/../../seeds/stops_central_ch.csv"
  content_type = "text/csv"
}

resource "google_bigquery_table" "ref_stops_ext" {
  dataset_id          = google_bigquery_dataset.warehouse.dataset_id
  table_id            = "ref_stops_ext"
  description         = "External table over the stop list in the data lake."
  deletion_protection = false
  labels              = local.labels

  external_data_configuration {
    source_format = "CSV"
    source_uris   = ["gs://${google_storage_bucket.raw.name}/${google_storage_bucket_object.stops.name}"]
    autodetect    = false
    schema        = file("${path.module}/schemas/dim_stop.json")
    csv_options {
      quote             = "\""
      skip_leading_rows = 1
    }
  }
}

# BigQuery may refuse a Hive-partitioned external table while no file matches.
# This header-only file (zero rows) lets `terraform apply` work on an empty lake.
resource "google_storage_bucket_object" "lake_header" {
  name         = "raw/ist-daten/operating_day=2000-01-01/header_only.csv"
  bucket       = google_storage_bucket.raw.name
  content      = "${join(";", [for c in jsondecode(file("${path.module}/schemas/raw_ist_daten.json")) : c.name])}\n"
  content_type = "text/csv"
}

# The raw CSV files as a table. All columns are STRING: typing happens in SQL with
# SAFE. functions, so one odd value cannot make a file unreadable. operating_day
# comes from the folder name.
resource "google_bigquery_table" "raw_ist_daten_ext" {
  dataset_id          = google_bigquery_dataset.warehouse.dataset_id
  table_id            = "raw_ist_daten_ext"
  description         = "External table over the raw Ist-Daten CSV files: one source line, all of Switzerland."
  deletion_protection = false
  labels              = local.labels

  external_data_configuration {
    source_format = "CSV"
    source_uris   = ["${local.lake_prefix}/*"]
    autodetect    = false
    schema        = file("${path.module}/schemas/raw_ist_daten.json")

    # Lines with a wrong field count are skipped; above this number a query fails.
    # ingest_to_gcs.py counts and quarantines them, bq_dq.py checks the share.
    max_bad_records = 1000

    csv_options {
      field_delimiter   = ";"
      quote             = "\""
      encoding          = "UTF-8"
      skip_leading_rows = 1
      allow_jagged_rows = false
    }

    hive_partitioning_options {
      mode                     = "CUSTOM"
      source_uri_prefix        = "${local.lake_prefix}/{operating_day:DATE}"
      require_partition_filter = true # a day is ~650 MB
    }
  }

  depends_on = [google_storage_bucket_object.lake_header]
}
