locals {
  counter                        = var.counter != "" ? var.counter : random_id.counter.hex
  default_dataset_bucket         = "${var.project}-${var.environment}-rs-fwd-${var.venue}"
  dataset_bucket                 = var.dataset_bucket != "" ? var.dataset_bucket : local.default_dataset_bucket
  default_code_bucket            = "${var.project}-${var.environment}-cc-fwd-${var.venue}"
  code_bucket                    = var.code_bucket != "" ? var.code_bucket : local.default_code_bucket
  default_osl_bucket             = "${var.project}-${var.environment}-osl-fwd-${var.venue}"
  osl_bucket                     = var.osl_bucket != "" ? var.osl_bucket : local.default_osl_bucket
  default_triage_bucket          = "${var.project}-${var.environment}-triage-fwd-${var.venue}"
  triage_bucket                  = var.triage_bucket != "" ? var.triage_bucket : local.default_triage_bucket
  default_lts_bucket             = "${var.project}-${var.environment}-lts-fwd-${var.venue}"
  lts_bucket                     = var.lts_bucket != "" ? var.lts_bucket : local.default_lts_bucket
  clear_s3_aws_es                = var.clear_s3_aws_es
  key_name                       = var.keypair_name != "" ? var.keypair_name : split(".", basename(var.private_key_file))[0]
  sns_count                      = var.po_daac_cnm_r_event_trigger == "sns" ? 1 : 0
  sqs_count                      = var.asf_daac_cnm_r_event_trigger == "sqs" ? 1 : 0
  cnm_r_kinesis_count            = 0
  lambda_repo                    = "${var.artifactory_base_url}/${var.artifactory_repo}/gov/nasa/jpl/${var.project}/sds/pcm/lambda"
  po_daac_delivery_event_type    = split(":", var.po_daac_delivery_proxy)[2]
  po_daac_delivery_region        = split(":", var.po_daac_delivery_proxy)[3]
  po_daac_delivery_account       = split(":", var.po_daac_delivery_proxy)[4]
  po_daac_delivery_resource_name = split(":", var.po_daac_delivery_proxy)[5]

  asf_daac_delivery_event_type    = split(":", var.asf_daac_delivery_proxy)[2]
  asf_daac_delivery_region        = split(":", var.asf_daac_delivery_proxy)[3]
  asf_daac_delivery_account       = split(":", var.asf_daac_delivery_proxy)[4]
  asf_daac_delivery_resource_name = split(":", var.asf_daac_delivery_proxy)[5]
  asf_daac_proxy_cnm_r_sns_count  = var.environment == "dev" && var.venue != "int" && local.sqs_count == 1 ? 1 : 0

  pge_artifactory_dev_url     = "${var.artifactory_base_url}/general-develop/gov/nasa/jpl/${var.project}/sds/pge"
  pge_artifactory_release_url = "${var.artifactory_base_url}/general/gov/nasa/jpl/${var.project}/sds/pge"

  # refer to job spec file extension
  #  accountability_report_job_type    = "accountability_report"
  hlsl30_query_job_type            = "hlsl30_query"
  hlss30_query_job_type            = "hlss30_query"
  batch_query_job_type             = "batch_query"
  slcs1a_query_job_type            = "slcs1a_query"
  slcs1c_query_job_type            = "slcs1c_query"
  slcs1d_query_job_type            = "slcs1d_query"
  slc_ionosphere_download_job_type = "slc_download_ionosphere"
  rtc_query_job_type               = "rtc_query"
  rtc_for_dist_query_job_type      = "rtc_for_dist_query"
  cslc_query_job_type              = "cslc_query"

  gcov_catalog_ingest_job_type = "gcov_catalog_ingest"
  gslc_catalog_ingest_job_type = "gslc_catalog_ingest"
  dswx_ni_eval_job_type        = "dswx_ni_mgrs_evaluator"

  rtc_catalog_ingest_job_type = "rtc_catalog_ingest"
  dswx_s1_eval_job_type        = "dswx_s1_mgrs_evaluator"

  gunw_catalog_ingest_job_type = "gunw_catalog_ingest"

  use_s3_uri_structure = var.use_s3_uri_structure
  # Always https. Self-hosted GRQ OpenSearch is HTTPS-only on v6.0+ AMIs (DIT
  # mandatory). The HTTP fallback was for v5.x AMIs which we no longer support.
  grq_es_url = "https://${var.grq_aws_es ? var.grq_aws_es_host : aws_instance.grq.private_ip}:${var.grq_aws_es ? var.grq_aws_es_port : 9200}"

  # FQDN subdomain for the AMI-baked TLS cert SAN list. The v6.0+ AMI's
  # localhost cert is issued for both <instance-id>.<fqdn_subdomain>.awsw2.
  # jpl.nasa.gov and <Name-tag>.<fqdn_subdomain>.awsw2.jpl.nasa.gov, so any
  # *_FQDN value we write to ~/.sds/config must use that form (not bare IP)
  # or python TLS verify rejects on hostname mismatch (CertificateError).
  # Pattern matches SWOT (cluster_provisioning/modules/common/main.tf).
  fqdn_subdomain = "${var.project}sds-${var.environment}"

  cnm_response_queue_name = {
    "dev"  = "${var.project}-dev-daac-cnm-response"
    "int"  = "${var.project}-int-daac-cnm-response"
    "test" = "${var.project}-test-daac-cnm-response"
    "ops"  = "${var.project}-ops-daac-cnm-response"
  }
  cnm_response_dl_queue_name = {
    "dev"  = "${var.project}-dev-daac-cnm-response-dead-letter-queue"
    "int"  = "${var.project}-int-daac-cnm-response-dead-letter-queue"
    "test" = "${var.project}-test-daac-cnm-response-dead-letter-queue"
    "ops"  = "${var.project}-ops-daac-cnm-response-dead-letter-queue"
  }

  e_misfire_metric_alarm_name = "${var.project}-${var.venue}-${local.counter}-event-misfire"
  enable_query_timer          = var.cluster_type == "reprocessing" ? false : true
  enable_download_timer       = false

  delete_old_job_catalog = true
  asf_aws_account_ids    = var.asf_aws_account_ids
  podaac_aws_account_ids = var.podaac_aws_account_ids

  ami_versions          = length(var.ami_versions) != 0 ? var.ami_versions : var.default_ami_versions # tflint-ignore: terraform_unused_declarations
  ami_names             = { for role, key in { mozart = "mozart", metrics = "metrics", grq = "grq", factotum = "factotum", verdi = "autoscale" } : role => replace(replace(var.ami_name_pattern, "{role}", role), "{version}", local.ami_versions[key]) }
  default_verdi_ssm_arn = "arn:aws:ssm:${var.region}:${var.ssm_account_id}:parameter/iems/pcm/verdi/${local.ami_versions["autoscale"]}"
  verdi_ssm_arn         = var.use_cluster_verdi_ssm == true ? "resolve:ssm:arn:aws:ssm:${var.region}:${var.aws_account_id}:parameter/iems/pcm/verdi/${var.project}-${var.venue}-${local.counter}/${local.ami_versions["autoscale"]}" : "resolve:ssm:${local.default_verdi_ssm_arn}"
  es_cluster_mode       = var.grq_aws_es == false ? var.es_cluster_mode : false
  es_identifier         = local.es_cluster_mode == true ? "${var.venue}-${local.counter}" : null
  use_mozart_es         = false

  trace = contains(["ops", "pst", "int"], var.venue) ? var.trace : "${var.project}-${var.venue}-${var.counter}"
}

resource "null_resource" "create_cluster_verdi_ssm" {
  provisioner "local-exec" {
    command = <<EOT
    set -ex
    if [ "${var.use_cluster_verdi_ssm}" = true ]; then
      VERDI_AMI=$(aws ssm get-parameter --name "${local.default_verdi_ssm_arn}" --with-decryption --query "Parameter.Value" --output text) || exit 1
      aws ssm put-parameter --region ${var.region} --name "/iems/pcm/verdi/${var.project}-${var.venue}-${local.counter}/${local.ami_versions["autoscale"]}" --data-type 'aws:ec2:image' --type 'String' --value $${VERDI_AMI} --overwrite || exit 1
    fi
    EOT
  }
}

resource "null_resource" "download_lambdas" {
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_cnm_r_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_harikiri_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_e-misfire_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_report_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_data-subscriber-download_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_data-subscriber-query_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_data-subscriber-download-slc-ionosphere_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_batch-query_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_cnm_accountability_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_catalog-ingest_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_grq-on-demand_handler_package_name}-${var.lambda_package_release}.zip"
  }
  provisioner "local-exec" {
    command = "curl -H \"X-JFrog-Art-Api:${var.artifactory_fn_api_key}\" -O ${local.lambda_repo}/${var.lambda_package_release}/${var.lambda_opensearch_shards_monitor_package_name}-${var.lambda_package_release}.zip"
  }
}

resource "null_resource" "check_ebs_snapshot_exists" {
  provisioner "local-exec" {
    command = <<EOT
#!/bin/bash
set -e

# Check if AWS credentials are available
if ! aws sts get-caller-identity --region ${var.region} >/dev/null 2>&1; then
    echo "Skipping EBS snapshot check: AWS credentials not configured or profile not available."
    exit 0
fi

# Define the tags
REGISTRY="2"
VERDI="${var.hysds_release}"
LOGSTASH="7.16.3"
VERDI_AMI="${local.ami_versions["autoscale"]}"

# Use AWS_PROFILE if set, otherwise use default credentials
AWS_CMD="aws"
if [ -n "$${AWS_PROFILE:-}" ]; then
    echo "Using AWS profile: $${AWS_PROFILE}"
fi

SNAPSHOT_ID=$($${AWS_CMD} ec2 describe-snapshots \
    --region ${var.region} \
    --owner-ids self \
    --filters "Name=tag:Registry,Values=$REGISTRY" \
              "Name=tag:Verdi,Values=$VERDI" \
              "Name=tag:Logstash,Values=$LOGSTASH" \
              "Name=tag:VerdiAmi,Values=$VERDI_AMI" \
    --query "Snapshots[0].SnapshotId" \
    --output text 2>/dev/null || echo "None")

if [ -z "$SNAPSHOT_ID" ] || [ "$SNAPSHOT_ID" = "None" ]; then
    echo "No EBS snapshot is tagged Verdi=$VERDI, Registry=$REGISTRY, Logstash=$LOGSTASH, VerdiAmi=$VERDI_AMI."
    echo "Bake one for this HySDS release on the $VERDI_AMI verdi AMI with the ebs-snapshot root."
    exit 1
else
    echo "EBS Snapshot Exists (ID: $SNAPSHOT_ID)"
fi
EOT
  }
}

resource "null_resource" "is_po_daac_cnm_r_event_trigger_value_valid" {
  count = contains(var.cnm_r_event_trigger_values_list, var.po_daac_cnm_r_event_trigger) ? 0 : "ERROR: Invalid po_daac_cnm_r_event_trigger value"
}

resource "null_resource" "is_asf_daac_cnm_r_event_trigger_value_valid" {
  count = contains(var.cnm_r_event_trigger_values_list, var.asf_daac_cnm_r_event_trigger) ? 0 : "ERROR: Invalid asf_daac_cnm_r_event_trigger value"
}

resource "null_resource" "is_cluster_type_valid" {
  count = contains(var.valid_cluster_type_values, var.cluster_type) ? 0 : "ERROR: cluster_type must be one of the following: ${var.valid_cluster_type_values}"
}

resource "random_id" "counter" {
  byte_length = 2
}


######################
# sns
######################

# SNS Topic that the operator will subscribe to. All failed event messages
# should be sent here
resource "aws_sns_topic" "operator_notify" {
  name = "${var.project}-${var.venue}-${local.counter}-operator-notify"
}

resource "aws_sns_topic_policy" "operator_notify" {
  arn    = aws_sns_topic.operator_notify.arn
  policy = data.aws_iam_policy_document.operator_notify.json
}

data "aws_iam_policy_document" "operator_notify" {
  policy_id = "__default_policy_ID"
  statement {
    actions = [
      "SNS:Publish",
      "SNS:RemovePermission",
      "SNS:SetTopicAttributes",
      "SNS:DeleteTopic",
      "SNS:ListSubscriptionsByTopic",
      "SNS:GetTopicAttributes",
      "SNS:Receive",
      "SNS:AddPermission",
      "SNS:Subscribe"
    ]

    effect = "Allow"
    principals {
      type = "AWS"
      identifiers = [
        "arn:aws:iam::${var.aws_account_id}:root"
      ]
    }

    resources = [
      aws_sns_topic.operator_notify.arn
    ]
    sid = "__default_statement_ID"
  }

  statement {
    sid    = "CloudWatch_Alarm_Pub"
    effect = "Allow"

    actions = ["sns:Publish"]

    principals {
      identifiers = ["cloudwatch.amazonaws.com"]
      type = "Service"
    }

    resources = [
      aws_sns_topic.operator_notify.arn
    ]
  }
}

######################
# sqs
######################
resource "aws_sqs_queue" "harikiri_queue" {
  name                       = "${var.project}-${var.venue}-${local.counter}-queue"
  delay_seconds              = 0
  max_message_size           = 2048
  message_retention_seconds  = 86400
  receive_wait_time_seconds  = 0
  visibility_timeout_seconds = 600
}

resource "aws_sqs_queue_policy" "queue_policy" {
  queue_url = aws_sqs_queue.harikiri_queue.id

  policy = <<POLICY
{
  "Version": "2012-10-17",
  "Id": "harikirisqspolicy",
  "Statement": [
    {
      "Sid": "First",
      "Effect": "Allow",
      "Principal": {
          "AWS": "arn:aws:iam::${var.aws_account_id}:role/${var.asg_role}"
      },
      "Action": [
          "SQS:SendMessage",
          "SQS:GetQueueUrl"
      ],
      "Resource": "${aws_sqs_queue.harikiri_queue.arn}"
    }
  ]
}
POLICY
}

resource "aws_sqs_queue" "cnm_response_dead_letter_queue" {
  name                      = "${var.project}-${var.venue}-${local.counter}-daac-cnm-response-dead-letter-queue"
  message_retention_seconds = 1209600
}

resource "aws_sqs_queue" "cnm_response" {
  name = var.use_daac_cnm_r == true ? "${var.project}-${var.cnm_r_venue}-daac-cnm-response" : "${var.project}-${var.venue}-${local.counter}-daac-cnm-response"
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.cnm_response_dead_letter_queue.arn
    maxReceiveCount     = 2
  })
  visibility_timeout_seconds = 300
  receive_wait_time_seconds  = 10
  #sqs_managed_sse_enabled    = true

  depends_on = [
    aws_sqs_queue.cnm_response_dead_letter_queue
  ]
}

data "aws_sqs_queue" "cnm_response" {
  name = aws_sqs_queue.cnm_response.name
}

resource "aws_lambda_event_source_mapping" "sqs_cnm_response" {
  count            = local.sqs_count
  event_source_arn = var.use_daac_cnm_r == true ? var.cnm_r_sqs_arn[var.cnm_r_venue] : aws_sqs_queue.cnm_response.arn
  function_name    = aws_lambda_function.sqs_cnm_response_handler.arn
}

data "aws_iam_policy_document" "cnm_response" {
  policy_id = "SQSDefaultPolicy"
  statement {
    actions = [
      "SQS:SendMessage"
    ]
    effect = "Allow"
    principals {
      type = "AWS"
      identifiers = [for a in concat(var.asf_aws_account_ids, [var.aws_account_id]) : "arn:aws:iam::${a}:root"]
    }
    resources = [
      data.aws_sqs_queue.cnm_response.arn
    ]
    sid = "Sid1571258347580"
  }
}

resource "aws_sqs_queue_policy" "cnm_response" {
  queue_url = data.aws_sqs_queue.cnm_response.url
  policy    = data.aws_iam_policy_document.cnm_response.json
}

######################
# lambda
######################
resource "aws_lambda_function" "harikiri_lambda" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_harikiri_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to terminate & decrement instances from their ASG"
  function_name = "${var.project}-${var.venue}-${local.counter}-harikiri-autoscaling"
  role          = var.lambda_role_arn
  handler       = "lambda_function.lambda_handler"
  runtime       = "python3.12"
  timeout       = 600
}

resource "aws_cloudwatch_log_group" "harikiri_lambda" {
  name              = "/aws/lambda/${var.project}-${var.venue}-${local.counter}-harikiri-autoscaling"
  retention_in_days = var.lambda_log_retention_in_days
}


resource "aws_lambda_event_source_mapping" "harikiri_queue_event_source_mapping" {
  batch_size       = 1
  enabled          = true
  event_source_arn = aws_sqs_queue.harikiri_queue.arn
  function_name    = aws_lambda_function.harikiri_lambda.arn
}

data "aws_subnets" "lambda_vpc" {
  filter {
    name   = "vpc-id"
    values = [var.lambda_vpc]
  }
}




#####################################
# sds config  QUEUE block generation
#####################################
resource "null_resource" "destroy_es_snapshots" {
  # This needs to be done before the ES cluster machines are destroyed
  depends_on = [aws_instance.mozart, aws_instance.metrics, aws_instance.mozart]

  triggers = {
    private_key_file           = var.private_key_file
    mozart_pvt_ip              = aws_instance.mozart.private_ip
    grq_aws_es                 = var.grq_aws_es
    es_snapshot_destroy_action = var.es_snapshot_destroy_action
    project                    = var.project
    venue                      = var.venue
    counter                    = var.counter
    es_snapshot_bucket         = var.es_snapshot_bucket
    grq_es_url                 = "https://${var.grq_aws_es ? var.grq_aws_es_host : aws_instance.grq.private_ip}:${var.grq_aws_es ? var.grq_aws_es_port : 9200}"
    clear_s3_aws_es            = var.clear_s3_aws_es
  }

  connection {
    type        = "ssh"
    host        = self.triggers.mozart_pvt_ip
    user        = "hysdsops"
    private_key = file(self.triggers.private_key_file)
  }

  provisioner "remote-exec" {
    when = destroy
    inline = [
      "while [ ! -f /var/lib/cloud/instance/boot-finished ]; do echo 'Waiting for cloud-init...'; sleep 5; done",
      "set -ex",
      "source ~/.bash_profile",
      "# Skip ES snapshot purging for ops environment to protect production data",
      "if [ \"${self.triggers.es_snapshot_destroy_action}\" = \"purge\" ]; then",
      "  # Purging is for development venues only. An ops venue reaching this branch means the",
      "  # destroy action was misconfigured, and the archive it would delete is not reproducible.",
      "  case \"${self.triggers.venue}\" in ops*) echo Refusing to purge ES snapshots for an ops venue; exit 1;; esac",
      "  echo Purging ES snapshots...",
      "  aws s3 rm --recursive s3://${self.triggers.es_snapshot_bucket}/${self.triggers.project}-${self.triggers.venue}-${self.triggers.counter}",
      "  if [ \"${self.triggers.grq_aws_es}\" = true ]; then",
      "    # Both the current pair of policies and the single policy older clusters were built",
      "    # with; a missing one is not an error worth aborting a destroy over.",
      "    ~/mozart/bin/snapshot_es_data.py --es-url ${self.triggers.grq_es_url} delete-lifecycle --policy-id hourly-snapshot-grq || true",
      "    ~/mozart/bin/snapshot_es_data.py --es-url ${self.triggers.grq_es_url} delete-lifecycle --policy-id hourly-snapshot-mozart-metrics || true",
      "    ~/mozart/bin/snapshot_es_data.py --es-url ${self.triggers.grq_es_url} delete-lifecycle --policy-id hourly-snapshot || true",
      "    ~/mozart/bin/snapshot_es_data.py --es-url ${self.triggers.grq_es_url} delete-all-snapshots --repository grq-snapshot-repo",
      "    ~/mozart/bin/snapshot_es_data.py --es-url ${self.triggers.grq_es_url} delete-repository --repository grq-snapshot-repo",
      "  fi",
      "elif [ \"${self.triggers.es_snapshot_destroy_action}\" = \"create-new\" ]; then",
      "  echo Snapshotting essential ES indices before cluster teardown...",
      "  ~/mozart/bin/snapshot_es_data.py --es-url ${self.triggers.grq_es_url} create-snapshot --repository snapshot-repo --snapshot ${lower("${self.triggers.project}-${self.triggers.venue}-${self.triggers.counter}_teardown_snapshot_${timestamp()}")} --wait --index-pattern \"*,-.*,-jobs_accountability_catalog*\"",
      "elif [ \"${self.triggers.es_snapshot_destroy_action}\" = \"leave\" ]; then",
      "  echo Skipping ES snapshot cleanup",
      "else",
      "  echo Unrecognized option \"${self.triggers.es_snapshot_destroy_action}\"",
      "  exit 1",
      "fi"
    ]
  }
}

locals {
  rs_fwd_lifecycle_lookup_default_val = {
    days    = var.rs_fwd_bucket_expiration_default
    enabled = true
  }

  rs_fwd_lifecycle_rules_base = [
    {
      "Expiration" : {
        "Days" : lookup(var.rs_fwd_bucket_expiration_base_rules, "inputs", local.rs_fwd_lifecycle_lookup_default_val).days
      },
      "ID" : "RS Bucket Inputs Deletion",
      "Filter" : {
        "Prefix": "inputs/"
      },
      "Status" : lookup(var.rs_fwd_bucket_expiration_base_rules, "inputs", local.rs_fwd_lifecycle_lookup_default_val).enabled ? "Enabled" : "Disabled"
    },
    {
      "Expiration" : {
        "Days" : lookup(var.rs_fwd_bucket_expiration_base_rules, "tmp", local.rs_fwd_lifecycle_lookup_default_val).days
      },
      "ID" : "RS Bucket tmp Deletion",
      "Filter" : {
        "Prefix": "tmp/"
      },
      "Status" : lookup(var.rs_fwd_bucket_expiration_base_rules, "tmp", local.rs_fwd_lifecycle_lookup_default_val).enabled ? "Enabled" : "Disabled"
    }
  ]

  # jsonencode then jsondecode on reference, otherwise terraform will error over mismatched types
  rs_fwd_lifecycle_product_basic_rules = !var.rs_fwd_bucket_expire_products_with_tag ? jsonencode([
    {
      Expiration = {
        Days = var.rs_fwd_bucket_expiration_default
      },
      ID = "RS Bucket Products Deletion"
      Filter = {
        Prefix = "products/"
      }
      Status = "Enabled"
    }
  ]) : jsonencode([
    {
      Expiration = {
        Days = var.rs_fwd_bucket_expiration_default
      }
      ID = "RS Bucket Products Deletion"
      Filter = {
        And = {
          Prefix = "products/"
          Tags   = [
            {
              Key   = "ready_to_rolloff"
              Value = "true"
            }
          ]
        }
      }
      Status = "Enabled"
    }
  ])

  # jsonencode then jsondecode on reference, otherwise terraform will error over mismatched types
  rs_fwd_lifecycle_product_specific_rules = !var.rs_fwd_bucket_expire_products_with_tag ? jsonencode([
    for k, v in var.rs_fwd_bucket_expiration_product_rules : {
      Expiration = {
        Days = v.days
      }
      ID     = "RS Bucket Products Deletion ${k}"
      Filter = {
        Prefix = "products/${k}/"
      }
      Status = v.enabled ? "Enabled" : "Disabled"
    }]) : jsonencode([
      for k, v in var.rs_fwd_bucket_expiration_product_rules : {
      Expiration = {
        Days = v.days
      }
      ID     = "RS Bucket Products Deletion ${k}"
      Filter = {
        And = {
          Prefix = "products/${k}/"
          Tags   = [
            {
              Key   = "ready_to_rolloff"
              Value = "true"
            }
          ]
        }
      }
      Status = v.enabled ? "Enabled" : "Disabled"
    }])

  rs_fwd_lifecycle_rules = concat(
    local.rs_fwd_lifecycle_rules_base,
    jsondecode(var.rs_fwd_bucket_expiration_product_rule_type == "basic" ? local.rs_fwd_lifecycle_product_basic_rules : local.rs_fwd_lifecycle_product_specific_rules)
  )

  rs_fwd_lifecycle_configuration_json = jsonencode({
    Rules = local.rs_fwd_lifecycle_rules
  })
}

resource "null_resource" "rs_fwd_add_lifecycle_rule" {
  depends_on = [local.rs_fwd_lifecycle_configuration_json, aws_instance.mozart]

  connection {
    type        = "ssh"
    host        = aws_instance.mozart.private_ip
    user        = "hysdsops"
    private_key = file(var.private_key_file)
  }

  # this makes it re-run every time
  triggers = {
    always_run = timestamp()
  }

  provisioner "remote-exec" {
    inline = [
      "set -x",
      "aws s3api put-bucket-lifecycle-configuration --bucket ${local.dataset_bucket} --lifecycle-configuration '${local.rs_fwd_lifecycle_configuration_json}'"
    ]
  }

}

resource "aws_lambda_function" "sns_cnm_response_handler" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_cnm_r_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to process CNM Response messages"
  function_name = "${var.project}-${var.venue}-${local.counter}-daac-sns-cnm_response-handler"
  handler       = "lambda_function.lambda_handler"
  timeout       = 300
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  environment {
    variables = {
      "EVENT_TRIGGER" = "sns"
      "JOB_TYPE"      = var.cnm_r_handler_job_type
      "JOB_RELEASE"   = contains(["ops", "pst", "int"], var.venue) ? var.product_delivery_branch : var.pcm_branch
      "JOB_QUEUE"     = var.cnm_r_job_queue
      "MOZART_URL"    = "https://${aws_instance.mozart.private_ip}/mozart"
      "PRODUCT_TAG"   = "true"
    }
  }
}

resource "aws_lambda_function" "sqs_cnm_response_handler" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_cnm_r_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to process CNM Response messages"
  function_name = "${var.project}-${var.venue}-${local.counter}-daac-sqs-cnm_response-handler"
  handler       = "lambda_function.lambda_handler"
  timeout       = 300
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  environment {
    variables = {
      "EVENT_TRIGGER" = "sqs"
      "JOB_TYPE"      = var.cnm_r_handler_job_type
      "JOB_RELEASE"   = contains(["ops", "pst", "int"], var.venue) ? var.product_delivery_branch : var.pcm_branch
      "JOB_QUEUE"     = var.cnm_r_job_queue
      "MOZART_URL"    = "https://${aws_instance.mozart.private_ip}/mozart"
      "PRODUCT_TAG"   = "true"
    }
  }
}

resource "aws_cloudwatch_log_group" "sns_cnm_response_handler" {
  name              = "/aws/lambda/${var.project}-${var.venue}-${local.counter}-daac-sns-cnm_response-handler"
  retention_in_days = var.lambda_log_retention_in_days
}

resource "aws_cloudwatch_log_group" "sqs_cnm_response_handler" {
  name              = "/aws/lambda/${var.project}-${var.venue}-${local.counter}-daac-sqs-cnm_response-handler"
  retention_in_days = var.lambda_log_retention_in_days
}

resource "aws_sns_topic" "cnm_response" {
  name = var.use_daac_cnm_r == true ? "${var.project}-${var.cnm_r_venue}-daac-cnm-response" : "${var.project}-${var.venue}-${local.counter}-daac-cnm-response"
}

data "aws_sns_topic" "cnm_response" {
  name = aws_sns_topic.cnm_response.name
}

resource "aws_sns_topic_policy" "cnm_response" {
  arn    = aws_sns_topic.cnm_response.arn
  policy = data.aws_iam_policy_document.sns_topic_policy.json
}

data "aws_iam_policy_document" "sns_topic_policy" {
  policy_id = "__default_policy_ID"
  statement {
    actions = [
      "SNS:Publish",
      "SNS:SetTopicAttributes",
      "SNS:ListSubscriptionsByTopic",
      "SNS:GetTopicAttributes",
      "SNS:Receive",
      "SNS:Subscribe"
    ]
    effect = "Allow"
    principals {
      type        = "AWS"
      identifiers = [for a in concat(var.podaac_aws_account_ids, [var.aws_account_id]) : "arn:aws:iam::${a}:root"]
    }
    resources = [
      aws_sns_topic.cnm_response.arn
    ]
    sid = "__default_statement_ID"
  }
}

resource "aws_sns_topic_subscription" "lambda_cnm_r_handler_subscription" {
  topic_arn = aws_sns_topic.cnm_response.arn
  protocol  = "lambda"
  endpoint  = aws_lambda_function.sns_cnm_response_handler.arn

  filter_policy = var.podaac_cnm_r_subscription.set_primary_filter ? jsonencode({ "trace" : [local.trace] }) : null
}

data "aws_sns_topic" "secondary_cnmr_topic" {
  name  = var.podaac_cnm_r_subscription.secondary_subscription_target
  count = var.podaac_cnm_r_subscription.secondary_subscription_target != null ? 1 : 0
}

# Slight worry: FWD cluster will need to be up if we're doing this. How should we work this out?
resource "aws_sns_topic_subscription" "secondary_cnmr_topic_subscription" {
  count = var.podaac_cnm_r_subscription.secondary_subscription_target != null ? 1 : 0

  endpoint  = aws_lambda_function.sns_cnm_response_handler.arn
  protocol  = "lambda"
  topic_arn = data.aws_sns_topic.secondary_cnmr_topic[0].arn

  filter_policy = jsonencode({
    "trace" : [
      {
        "exists" : false
      },
      local.trace
    ]
  })
}

resource "aws_lambda_permission" "allow_sns_cnm_r" {
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.sns_cnm_response_handler.function_name
  principal     = "sns.amazonaws.com"
  statement_id  = "ID-1"
  source_arn    = aws_sns_topic.cnm_response.arn
}

resource "aws_lambda_permission" "allow_secondary_sns_cnm_r" {
  count = var.podaac_cnm_r_subscription.secondary_subscription_target != null ? 1 : 0

  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.sns_cnm_response_handler.function_name
  principal     = "sns.amazonaws.com"
  statement_id  = "ID-2"
  source_arn    = data.aws_sns_topic.secondary_cnmr_topic[0].arn
}

resource "aws_kinesis_stream" "cnm_response" {
  count       = local.cnm_r_kinesis_count
  name        = "${var.project}-${var.venue}-${local.counter}-daac-cnm-response"
  shard_count = 1
}

resource "aws_lambda_event_source_mapping" "kinesis_event_source_mapping" {
  count             = local.cnm_r_kinesis_count
  event_source_arn  = aws_kinesis_stream.cnm_response[count.index].arn
  function_name     = aws_lambda_function.sns_cnm_response_handler.arn
  starting_position = "TRIM_HORIZON"
}

# The snapshot holds the Docker data directory the workers start from, and its
# layout follows the verdi AMI it was baked on: a snapshot from another AMI line
# can leave the workers unable to start verdi. So besides the release tags, the
# snapshot must be tagged with the verdi AMI version the workers launch from.
# With no match the plan fails here.
data "aws_ebs_snapshot" "docker_verdi_registry" {
  most_recent = true

  filter {
    name   = "tag:Verdi"
    values = [var.hysds_release]
  }
  filter {
    name   = "tag:Registry"
    values = ["2"]
  }
  filter {
    name   = "tag:Logstash"
    values = ["7.16.3"]
  }
  filter {
    name   = "tag:VerdiAmi"
    values = [local.ami_versions["autoscale"]]
  }
}


#####################################
# Fetch the latest AMIs
#####################################
data "aws_ami" "mozart_ami" {
  most_recent = true
  owners      = ["${var.ssm_account_id}"]

  filter {
    name = "name"
    # TODO: undo this kludge once hostname resolution issue in AMI is resolved
    values = [local.ami_names["mozart"]]
    # values = ["OL8 All-project mozart v4.24 - 230919"]  # elasticsearch
    # values = ["OL8 All-project mozart v5.3 - 231026"]  # opensearch
  }

  filter {
    name   = "architecture"
    values = [local.mozart_arch]
  }
}

data "aws_ami" "metrics_ami" {
  most_recent = true
  owners      = ["${var.ssm_account_id}"]

  filter {
    name = "name"
    # TODO: undo this kludge once hostname resolution issue in AMI is resolved
    values = [local.ami_names["metrics"]]
    # values = ["OL8 All-project metrics v4.16 - 230829"]  # elasticsearch
    # values = ["OL8 All-project metrics v5.3 - 231027"]  # opensearch
  }

  filter {
    name   = "architecture"
    values = [local.metrics_arch]
  }
}

data "aws_ami" "grq_ami" {
  most_recent = true
  owners      = ["${var.ssm_account_id}"]

  filter {
    name = "name"
    # TODO: undo this kludge once hostname resolution issue in AMI is resolved
    values = [local.ami_names["grq"]]
    # values = ["OL8 All-project grq v4.17 - 230829"]  # elasticsearch
    # values = ["OL8 All-project grq v5.2 - 231027"]  # opensearch
  }

  filter {
    name   = "architecture"
    values = [local.grq_arch]
  }
}

data "aws_ami" "factotum_ami" {
  most_recent = true
  owners      = ["${var.ssm_account_id}"]

  filter {
    name = "name"
    # TODO: undo this kludge once hostname resolution issue in AMI is resolved
    values = [local.ami_names["factotum"]]
    # values = ["OL8 All-project factotum v4.16 - 230816"]  # elasticsearch
    # values = ["OL8 All-project factotum v5.3 - 231025"]  # opensearch
  }

  filter {
    name   = "architecture"
    values = [local.factotum_arch]
  }
}

data "aws_ami" "autoscale_ami" {
  most_recent = true
  owners      = ["${var.ssm_account_id}"]

  filter {
    name = "name"
    # TODO: undo this kludge once hostname resolution issue in AMI is resolved
    values = [local.ami_names["verdi"]]
    # values = ["OL8 All-project verdi v4.16 patchdate - 230816"]  # elasticsearch
    # values = ["OL8 All-project verdi v5.3 patchdate - 231027"]  # opensearch
  }

  # Worker pools run x86_64. The 6.20 verdi line publishes both architectures
  # under one version, so the name filter alone would pick whichever is newer.
  filter {
    name   = "architecture"
    values = ["x86_64"]
  }
}
