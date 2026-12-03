variable "project" {
  default = "opera"
  type    = string
  validation {
    condition     = var.project == "opera"
    error_message = "The project must be 'opera'."
  }
}

variable "venue" {
  default = "ci"
}

variable "profile" {
  #default = "saml"
  #int
  default = "saml-pub"
}

variable "verdi_release" {
  type    = string
}

variable "registry_release" {
  default = "2"
}

variable "logstash_release" {
  default = "7.16.3"
}

variable "pge_snapshots_date" {
  default = ""
}

variable "pge_releases" {
  type = map(string)
  default = {
    "dswx_hls" = "1.0.4"
    "cslc_s1"  = "2.1.4"
    "rtc_s1"   = "2.1.5"
    "dswx_s1"  = "3.0.5"
    "disp_s1"  = "3.0.14"
    "dswx_ni"  = "4.0.0"
    "dist_s1"  = "6.0.3"
    "tropo"    = "3.0.0-rc.1.0-tropo"
    "disp_ni"  = "6.0.0-rc.1.1"
    "cal_disp" = "7.0.0-er.2.0"
  }
}

variable "private_key_file" {
}

variable "keypair_name" {
  #default = "operasds-int-cluster-1"
}

variable "shared_credentials_file" {
  default = "~/.aws/credentials"
}

variable "az" {
  default = "us-west-2a"
}

variable "region" {
  default = "us-west-2"
}

variable "public_verdi_security_group_id" {
}

variable "private_verdi_security_group_id" {
}

variable "pcm_verdi_role" {
  default = {
    name = "am-pcm-dev-verdi-role" # For all venues other than dev, use "am-pcm-verdi-role" instead
    path = "/"
  }
}

variable "verdi" {
  type = map(string)
  default = {
    name = "verdi"
    instance_type = "t3.medium"
    device_name = "/dev/sda1"
    device_size = 50
    docker_device_name = "/dev/sdf"
    docker_device_size = 25
    private_ip = ""
    public_ip = ""
  }
}

variable "asg_use_role" {
  default = "true"
}

variable "public_asg_vpc" {
}

variable "private_asg_vpc" {
}

variable "subnet_id" {
}

variable "artifactory_base_url" {
  default = "https://artifactory-fn.jpl.nasa.gov/artifactory"
}

variable "artifactory_repo" {
  default = "general-develop"
#  default = "general"
}

variable "artifactory_mirror_url" {
  default = "s3://opera-pcm-registry-bucket/pcm/artifactory_mirror"
}

variable "docker_user" {
  default = ""
}

variable "docker_pwd" {
  default = ""
}

variable "verdi_ami_version" {
  type = string
  # The verdi AMI line of the instance that bakes the snapshot. Keep it equal to
  # the "autoscale" entry of default_ami_versions in modules/common: the volume
  # holds a Docker data directory, so it is baked with the Docker version the
  # workers run. The AMI does not ship the directories the file provisioners
  # need (see the mkdir in main.tf).
  default = "v6.20.d"
}

variable "use_s3_uri_structure" {
  default = true
}

variable "artifactory_fn_user" {
  default = ""
}

variable "artifactory_fn_api_key" {
  default = ""
}

variable "ssm_account_id" {
}

variable "operator_alarm_email" {
  type        = string
  description = "Email to subscribe to CloudWatch alarms"
  default     = null
}
