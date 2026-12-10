variable "counter" {
  default = "fwd"
}

# Specify either forward or reprocessing. When this is set to "reprocessing"
# PCM will disable all timers upon provisioning. Otherwise, they are enabled at start up.
variable "cluster_type" {
  default = "forward"
}

variable "clear_s3_aws_es" {
  default = false
}

variable "private_key_file" {
  default = "~/.ssh/operasds-ops-fwd.pem"
}

variable "keypair_name" {
  default = "operasds-ops-fwd"
}

##### Bucket Names #########
variable "docker_registry_bucket" {
  default = "opera-ops-cc-fwd"
}

variable "dataset_bucket" {
  default = "opera-ops-rs-fwd"
}

variable "code_bucket" {
  default = "opera-ops-cc-fwd"
}

variable "lts_bucket" {
  default = "opera-ops-lts-fwd"
}

variable "triage_bucket" {
  default = "opera-ops-triage-fwd"
}

variable "isl_bucket" {
  default = "opera-ops-isl-fwd"
}

variable "osl_bucket" {
  default = "opera-ops-osl-fwd"
}

variable "es_snapshot_bucket" {
  default = "opera-ops-es-bucket"
}

variable "trace" {
  default = "opera-ops-fwd"
}

variable "grq_aws_es_host" {
  default = ""
}

variable "grq_aws_es_port" {
  default = 443
}

variable "duplicates_cronjob_enable" {
  type    = bool
  default = true
}

variable "hlsl30_query_timer_trigger_window" {
  default = 720
}

variable "hlss30_query_timer_trigger_window" {
  default = 720
}

variable "slcs1a_query_timer_trigger_window" {
  default = 720
}

variable "slcs1c_query_timer_trigger_window" {
  default = 720
}

variable "slcs1d_query_timer_trigger_window" {
  default = 720
}

# mozart vars
variable "mozart" {
  type = map(string)
  default = {
    name          = "mozart"
    instance_type = "r7g.4xlarge"
    root_dev_size = 2000
    private_ip    = "100.104.82.20"
    public_ip     = ""
  }
}

# metrics vars
variable "metrics" {
  type = map(string)
  default = {
    name          = "metrics"
    instance_type = "r7g.4xlarge"
    root_dev_size = 2000
    private_ip    = "100.104.82.11"
    public_ip     = ""
  }
}

# grq vars
variable "grq" {
  type = map(string)
  default = {
    name          = "grq"
    instance_type = "r7g.4xlarge"
    root_dev_size = 2000
    private_ip    = "100.104.82.12"
    public_ip     = ""
  }
}

# factotum vars
variable "factotum" {
  type = map(string)
  default = {
    name          = "factotum"
    instance_type = "r7g.8xlarge"
    root_dev_size = 500
    data          = "/data"
    data_dev      = "/dev/xvdb"
    data_dev_size = 400
    private_ip    = "100.104.82.13"
    publicc_ip    = ""
  }
}

# Smoke test
variable "run_smoke_test" {
  type    = bool
  default = false
}

variable "cnm_accountability_reporting" {
  type = object({
    enabled     = bool,
    sender      = string,
    recipients  = list(string),
    cc          = optional(list(string), []),
    bcc         = optional(list(string), []),
    days_back   = optional(number, 1)
    window_size = optional(number, 1)
    schedule    = optional(string, "cron(0 0 * * ? *)")
  })

  default = {
    enabled    = true
    sender     = "opera-sds-ops@jpl.nasa.gov"
    recipients = ["opera-sds-ops@jpl.nasa.gov"]
  }
}

variable "ops_reporting" {
  type = object({
    enabled     = bool,
    sender      = string,
    recipients  = list(string),
    cc          = optional(list(string), []),
    bcc         = optional(list(string), []),
    schedule    = optional(string, "0 8 * * *")
    # Run in the early morning Pacific time so that the reports are ready when the operators check in the morning
    # rather than end of day
  })

  default = {
    enabled = true
    sender = "opera-sds-ops@jpl.nasa.gov"
    recipients = ["opera-sds-ops-pst-reporting@jpl.nasa.gov"]
  }
}

variable "podaac_cnm_r_subscription" {
  type = object({
    set_primary_filter = bool
    secondary_subscription_target = optional(string)
  })
  default = {
    set_primary_filter: true
    secondary_subscription_target: null
  }
}
