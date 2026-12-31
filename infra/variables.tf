variable "project_id" {
  type        = string
  description = "Personal GCP Project ID"
}

variable "billing_account_id" {
  type        = string
  description = "GCP Free Trial Billing Account ID"
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "alert_email" {
  type        = string
  description = "Personal email for budget and monitoring alerts"
}

variable "budget_amount_usd" {
  type    = number
  default = 50
}

variable "raw_retention_days" {
  type    = number
  default = 7
}
