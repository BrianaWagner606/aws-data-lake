variable "aws_region"    { default = "us-east-1" }
variable "environment"   { default = "dev" }
variable "project_name"  { default = "data-lake" }
variable "alert_email"   { description = "Email for Glue job failure alerts" }
