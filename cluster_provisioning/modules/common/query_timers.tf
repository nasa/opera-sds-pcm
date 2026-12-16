locals {
  hlsl30_query_timer_trigger_frequency        = "rate(${var.hlsl30_query_timer_trigger_frequency} minutes)"
  hlss30_query_timer_trigger_frequency        = "rate(${var.hlss30_query_timer_trigger_frequency} minutes)"
  slcs1a_query_timer_trigger_frequency        = "rate(${var.slcs1a_query_timer_trigger_frequency} minutes)"
  slcs1c_query_timer_trigger_frequency        = "rate(${var.slcs1c_query_timer_trigger_frequency} minutes)"
  slcs1d_query_timer_trigger_frequency        = "rate(${var.slcs1d_query_timer_trigger_frequency} minutes)"
  cslc_query_timer_trigger_frequency          = "rate(${var.cslc_query_timer_trigger_frequency} minutes)"
  rtc_for_dist_query_timer_trigger_frequency  = "rate(${var.rtc_for_dist_query_timer_trigger_frequency} minutes)"
  gcov_catalog_ingest_timer_trigger_frequency = "rate(${var.gcov_catalog_ingest_trigger_frequency} minutes)"
  gslc_catalog_ingest_timer_trigger_frequency = "rate(${var.gslc_catalog_ingest_trigger_frequency} minutes)"
  gunw_catalog_ingest_timer_trigger_frequency = "rate(${var.gunw_catalog_ingest_trigger_frequency} minutes)"
  rtc_catalog_ingest_trigger_frequency        = "rate(${var.rtc_catalog_ingest_trigger_frequency} minutes)"

  hlsl30_query_timer_trigger_window       = "rate(${var.hlsl30_query_timer_trigger_window} minutes)"
  hlss30_query_timer_trigger_window       = "rate(${var.hlss30_query_timer_trigger_window} minutes)"
  slcs1a_query_timer_trigger_window       = "rate(${var.slcs1a_query_timer_trigger_window} minutes)"
  slcs1c_query_timer_trigger_window       = "rate(${var.slcs1c_query_timer_trigger_window} minutes)"
  slcs1d_query_timer_trigger_window       = "rate(${var.slcs1d_query_timer_trigger_window} minutes)"
  cslc_query_timer_trigger_window         = "rate(${var.cslc_query_timer_trigger_window} minutes)"
  rtc_for_dist_query_timer_trigger_window = "rate(${var.rtc_for_dist_query_timer_trigger_window} minutes)"
}

# Resources to provision the Data Subscriber timers
resource "aws_lambda_function" "hlsl30_query_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_data-subscriber-query_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a job that will query HLSL30 data."
  function_name = "${var.project}-${var.venue}-${local.counter}-hlsl30-query-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_URL" : "https://${aws_instance.mozart.private_ip}/mozart",
      "JOB_QUEUE" : "opera-job_worker-hls_data_query",
      "JOB_TYPE" : local.hlsl30_query_job_type,
      "JOB_RELEASE" : var.pcm_branch,
      "MINUTES" : local.hlsl30_query_timer_trigger_window,
      "PROVIDER" : var.hls_provider,
      "ENDPOINT" : "OPS",
      "TRANSFER_PROTOCOL" : "AUTO",
      "DOWNLOAD_JOB_QUEUE" : var.queues.opera-job_worker-hls_data_download.name,
      "CHUNK_SIZE" : "1",
      "MAX_REVISION" : "1000",
      "SMOKE_RUN" : "false",
      "DRY_RUN" : "false",
      "NO_SCHEDULE_DOWNLOAD" : "false",
      "USE_TEMPORAL" : "false",
      # set either or, but not both TEMPORAL_START_DATETIME and TEMPORAL_START_DATETIME_MARGIN_DAYS
      "TEMPORAL_START_DATETIME" : "",
      "TEMPORAL_START_DATETIME_MARGIN_DAYS" : "30",
      "REVISION_START_DATETIME_MARGIN_MINS" : "0"
    }
  }
}
resource "aws_cloudwatch_log_group" "hlsl30_query_timer" {
  name              = "/aws/lambda/${aws_lambda_function.hlsl30_query_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "hlsl30_query_timer" {
  name                = "${aws_lambda_function.hlsl30_query_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Data Subscriber Timer Lambda"
  schedule_expression = local.hlsl30_query_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "hlsl30_query_timer" {
  rule       = aws_cloudwatch_event_rule.hlsl30_query_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.hlsl30_query_timer.arn
  depends_on = [null_resource.setup_trigger_rules]
}
resource "aws_lambda_permission" "hlsl30_query_timer" {
  statement_id  = aws_cloudwatch_event_rule.hlsl30_query_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.hlsl30_query_timer.arn
  function_name = aws_lambda_function.hlsl30_query_timer.function_name
}


resource "aws_lambda_function" "hlss30_query_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_data-subscriber-query_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a job that will query HLSS30 data"
  function_name = "${var.project}-${var.venue}-${local.counter}-hlss30-query-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_URL" : "https://${aws_instance.mozart.private_ip}/mozart",
      "JOB_QUEUE" : "opera-job_worker-hls_data_query",
      "JOB_TYPE" : local.hlss30_query_job_type,
      "JOB_RELEASE" : var.pcm_branch,
      "PROVIDER" : var.hls_provider,
      "ENDPOINT" : "OPS",
      "MINUTES" : local.hlss30_query_timer_trigger_window,
      "DOWNLOAD_JOB_QUEUE" : var.queues.opera-job_worker-hls_data_download.name,
      "CHUNK_SIZE" : "1",
      "MAX_REVISION" : "1000",
      "SMOKE_RUN" : "false",
      "DRY_RUN" : "false",
      "NO_SCHEDULE_DOWNLOAD" : "false",
      "USE_TEMPORAL" : "false",
      # set either or, but not both TEMPORAL_START_DATETIME and TEMPORAL_START_DATETIME_MARGIN_DAYS
      "TEMPORAL_START_DATETIME" : "",
      "TEMPORAL_START_DATETIME_MARGIN_DAYS" : "30",
      "REVISION_START_DATETIME_MARGIN_MINS" : "0"
    }
  }
}
resource "aws_cloudwatch_log_group" "hlss30_query_timer" {
  name              = "/aws/lambda/${aws_lambda_function.hlss30_query_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "hlss30_query_timer" {
  name                = "${aws_lambda_function.hlss30_query_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Data Subscriber Timer Lambda"
  schedule_expression = local.hlss30_query_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "hlss30_query_timer" {
  rule       = aws_cloudwatch_event_rule.hlss30_query_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.hlss30_query_timer.arn
  depends_on = [null_resource.setup_trigger_rules]
}
resource "aws_lambda_permission" "hlss30_query_timer" {
  statement_id  = aws_cloudwatch_event_rule.hlss30_query_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.hlss30_query_timer.arn
  function_name = aws_lambda_function.hlss30_query_timer.function_name
}

resource "aws_lambda_function" "slcs1a_query_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_data-subscriber-query_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a job that will query Sentinel SLC 1A data."
  function_name = "${var.project}-${var.venue}-${local.counter}-slcs1a-query-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_URL" : "https://${aws_instance.mozart.private_ip}/mozart",
      "JOB_QUEUE" : "opera-job_worker-slc_data_query",
      "JOB_TYPE" : local.slcs1a_query_job_type,
      "JOB_RELEASE" : var.pcm_branch,
      "MINUTES" : local.slcs1a_query_timer_trigger_window,
      "PROVIDER" : var.slc_provider,
      "ENDPOINT" : "OPS",
      "DOWNLOAD_JOB_QUEUE" : var.queues.opera-job_worker-slc_data_download.name,
      "CHUNK_SIZE" : "1",
      "MAX_REVISION" : "1000",
      "SMOKE_RUN" : "false",
      "DRY_RUN" : "false",
      "NO_SCHEDULE_DOWNLOAD" : "false",
      "BOUNDING_BOX" : ""
      "USE_TEMPORAL" : "false",
      # set either or, but not both TEMPORAL_START_DATETIME and TEMPORAL_START_DATETIME_MARGIN_DAYS
      "TEMPORAL_START_DATETIME" : "",
      "TEMPORAL_START_DATETIME_MARGIN_DAYS" : "30",
      "REVISION_START_DATETIME_MARGIN_MINS" : "0"
    }
  }
}
resource "aws_cloudwatch_log_group" "slcs1a_query_timer" {
  name              = "/aws/lambda/${aws_lambda_function.slcs1a_query_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "slcs1a_query_timer" {
  name                = "${aws_lambda_function.slcs1a_query_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Data Subscriber Timer Lambda"
  schedule_expression = local.slcs1a_query_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "slcs1a_query_timer" {
  rule       = aws_cloudwatch_event_rule.slcs1a_query_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.slcs1a_query_timer.arn
  depends_on = [null_resource.setup_trigger_rules]
}
resource "aws_lambda_permission" "slcs1a_query_timer" {
  statement_id  = aws_cloudwatch_event_rule.slcs1a_query_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.slcs1a_query_timer.arn
  function_name = aws_lambda_function.slcs1a_query_timer.function_name
}

resource "aws_lambda_function" "slcs1c_query_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_data-subscriber-query_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a job that will query Sentinel SLC 1C data."
  function_name = "${var.project}-${var.venue}-${local.counter}-slcs1c-query-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_URL" : "https://${aws_instance.mozart.private_ip}/mozart",
      "JOB_QUEUE" : "opera-job_worker-slc_data_query",
      "JOB_TYPE" : local.slcs1c_query_job_type,
      "JOB_RELEASE" : var.pcm_branch,
      "MINUTES" : local.slcs1c_query_timer_trigger_window,
      "PROVIDER" : var.slc_provider,
      "ENDPOINT" : "OPS",
      "DOWNLOAD_JOB_QUEUE" : var.queues.opera-job_worker-slc_data_download.name,
      "CHUNK_SIZE" : "1",
      "MAX_REVISION" : "1000",
      "SMOKE_RUN" : "false",
      "DRY_RUN" : "false",
      "NO_SCHEDULE_DOWNLOAD" : "false",
      "BOUNDING_BOX" : ""
      "USE_TEMPORAL" : "false",
      # set either or, but not both TEMPORAL_START_DATETIME and TEMPORAL_START_DATETIME_MARGIN_DAYS
      "TEMPORAL_START_DATETIME" : "",
      "TEMPORAL_START_DATETIME_MARGIN_DAYS" : "30",
      "REVISION_START_DATETIME_MARGIN_MINS" : "0"
    }
  }
}
resource "aws_cloudwatch_log_group" "slcs1c_query_timer" {
  name              = "/aws/lambda/${aws_lambda_function.slcs1c_query_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "slcs1c_query_timer" {
  name                = "${aws_lambda_function.slcs1c_query_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Data Subscriber Timer Lambda"
  schedule_expression = local.slcs1c_query_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "slcs1c_query_timer" {
  rule       = aws_cloudwatch_event_rule.slcs1c_query_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.slcs1c_query_timer.arn
  depends_on = [null_resource.setup_trigger_rules]
}
resource "aws_lambda_permission" "slcs1c_query_timer" {
  statement_id  = aws_cloudwatch_event_rule.slcs1c_query_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.slcs1c_query_timer.arn
  function_name = aws_lambda_function.slcs1c_query_timer.function_name
}

resource "aws_lambda_function" "slcs1d_query_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_data-subscriber-query_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a job that will query Sentinel SLC 1D data."
  function_name = "${var.project}-${var.venue}-${local.counter}-slcs1d-query-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30      
  environment {
    variables = {
      "MOZART_URL" : "https://${aws_instance.mozart.private_ip}/mozart",
      "JOB_QUEUE" : "opera-job_worker-slc_data_query",
      "JOB_TYPE" : local.slcs1d_query_job_type,
      "JOB_RELEASE" : var.pcm_branch,
      "MINUTES" : local.slcs1d_query_timer_trigger_window,
      "PROVIDER" : var.slc_provider,
      "ENDPOINT" : "OPS",
      "DOWNLOAD_JOB_QUEUE" : var.queues.opera-job_worker-slc_data_download.name,
      "CHUNK_SIZE" : "1",
      "MAX_REVISION" : "1000",
      "SMOKE_RUN" : "false",
      "DRY_RUN" : "false",
      "NO_SCHEDULE_DOWNLOAD" : "false",
      "BOUNDING_BOX" : ""
      "USE_TEMPORAL" : "false",
      # set either or, but not both TEMPORAL_START_DATETIME and TEMPORAL_START_DATETIME_MARGIN_DAYS
      "TEMPORAL_START_DATETIME" : "",
      "TEMPORAL_START_DATETIME_MARGIN_DAYS" : "30",
      "REVISION_START_DATETIME_MARGIN_MINS" : "0"
    }
  }
}
resource "aws_cloudwatch_log_group" "slcs1d_query_timer" {
  name              = "/aws/lambda/${aws_lambda_function.slcs1d_query_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "slcs1d_query_timer" {
  name                = "${aws_lambda_function.slcs1d_query_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Data Subscriber Timer Lambda"
  schedule_expression = local.slcs1d_query_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "slcs1d_query_timer" {
  rule       = aws_cloudwatch_event_rule.slcs1d_query_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.slcs1d_query_timer.arn
  depends_on = [null_resource.setup_trigger_rules]
}
resource "aws_lambda_permission" "slcs1d_query_timer" {
  statement_id  = aws_cloudwatch_event_rule.slcs1d_query_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.slcs1d_query_timer.arn
  function_name = aws_lambda_function.slcs1d_query_timer.function_name
}


resource "aws_lambda_function" "slc_ionosphere_download_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_data-subscriber-download-slc-ionosphere_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a job that will download ionosphere correction files for SLC products."
  function_name = "${var.project}-${var.venue}-${local.counter}-slc-ionosphere-download-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_URL" : "https://${aws_instance.mozart.private_ip}/mozart",
      "JOB_QUEUE" : "opera-job_worker-slc_data_download_ionosphere",
      "JOB_TYPE" : local.slc_ionosphere_download_job_type,
      "JOB_RELEASE" : var.pcm_branch
      "QUERY_START_DATETIME_OFFSET_HOURS" : "40" # Plus QUERY_END offset
      "QUERY_END_DATETIME_OFFSET_HOURS" : "12"   # 36h is the expected maximum latency for ionosphere availability for a *current* SLC product
    }
  }
}
resource "aws_cloudwatch_log_group" "slc_ionosphere_download_timer" {
  name              = "/aws/lambda/${aws_lambda_function.slc_ionosphere_download_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "slc_ionosphere_download_timer" {
  name                = "${aws_lambda_function.slc_ionosphere_download_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Data Subscriber Ionosphere Download Timer Lambda"
  schedule_expression = var.slc_ionosphere_download_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "slc_ionosphere_download_timer" {
  rule       = aws_cloudwatch_event_rule.slc_ionosphere_download_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.slc_ionosphere_download_timer.arn
  depends_on = [null_resource.setup_trigger_rules]
}
resource "aws_lambda_permission" "slc_ionosphere_download_timer" {
  statement_id  = aws_cloudwatch_event_rule.slc_ionosphere_download_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.slc_ionosphere_download_timer.arn
  function_name = aws_lambda_function.slc_ionosphere_download_timer.function_name
}


resource "aws_lambda_function" "cslc_query_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_data-subscriber-query_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a job that will query CSLC data."
  function_name = "${var.project}-${var.venue}-${local.counter}-cslc-query-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_URL" : "https://${aws_instance.mozart.private_ip}/mozart",
      "JOB_QUEUE" : "opera-job_worker-cslc_data_query",
      "JOB_TYPE" : local.cslc_query_job_type,
      "JOB_RELEASE" : var.pcm_branch,
      "MINUTES" : local.cslc_query_timer_trigger_window,
      "CSLC_PROCESSING_K" : "15",
      "CSLC_PROCESSING_M" : "6",
      "GRACE_MINS" : "120",
      "PROVIDER" : var.rtc_provider, # CSLC and RTC use the same provider
      "ENDPOINT" : "OPS",
      "DOWNLOAD_JOB_QUEUE" : var.queues.opera-job_worker-cslc_data_download.name,
      "CHUNK_SIZE" : "1",
      "MAX_REVISION" : "1000",
      "SMOKE_RUN" : "false",
      "DRY_RUN" : "false",
      "NO_SCHEDULE_DOWNLOAD" : "false",
      "BOUNDING_BOX" : ""
      "USE_TEMPORAL" : "false",
      # set either or, but not both TEMPORAL_START_DATETIME and TEMPORAL_START_DATETIME_MARGIN_DAYS
      "TEMPORAL_START_DATETIME" : "",
      "TEMPORAL_START_DATETIME_MARGIN_DAYS" : "30",
      "REVISION_START_DATETIME_MARGIN_MINS" : "0"
    }
  }
}
resource "aws_cloudwatch_log_group" "cslc_query_timer" {
  name              = "/aws/lambda/${aws_lambda_function.cslc_query_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "cslc_query_timer" {
  name                = "${aws_lambda_function.cslc_query_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Data Subscriber Timer Lambda"
  schedule_expression = local.cslc_query_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "cslc_query_timer" {
  rule       = aws_cloudwatch_event_rule.cslc_query_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.cslc_query_timer.arn
  depends_on = [null_resource.setup_trigger_rules]
}
resource "aws_lambda_permission" "cslc_query_timer" {
  statement_id  = aws_cloudwatch_event_rule.cslc_query_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.cslc_query_timer.arn
  function_name = aws_lambda_function.cslc_query_timer.function_name
}

resource "aws_lambda_function" "rtc_for_dist_query_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_data-subscriber-query_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a job that will query RTC data for DIST-S1 production."
  function_name = "${var.project}-${var.venue}-${local.counter}-rtc_for_dist-query-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_URL" : "https://${aws_instance.mozart.private_ip}/mozart",
      "JOB_QUEUE" : "opera-job_worker-rtc_for_dist_data_query",
      "JOB_TYPE" : local.rtc_for_dist_query_job_type,
      "JOB_RELEASE" : var.pcm_branch,
      "MINUTES" : local.rtc_for_dist_query_timer_trigger_window,
      "PROVIDER" : var.rtc_provider,
      "ENDPOINT" : "OPS",
      "DOWNLOAD_JOB_QUEUE" : var.queues.opera-job_worker-rtc_for_dist_data_download.name,
      "CHUNK_SIZE" : "1",
      "K_OFFSETS_COUNTS" : "[(365,4),(730,3),(1095,3)]",
      "WINDOW_DELTA" : "60",
      "MAX_REVISION" : "1000",
      "SMOKE_RUN" : "false",
      "DRY_RUN" : "false",
      "NO_SCHEDULE_DOWNLOAD" : "false",
      "BOUNDING_BOX" : ""
      "USE_TEMPORAL" : "false",
      # set either or, but not both TEMPORAL_START_DATETIME and TEMPORAL_START_DATETIME_MARGIN_DAYS
      "TEMPORAL_START_DATETIME" : "",
      "TEMPORAL_START_DATETIME_MARGIN_DAYS" : "30",
      "REVISION_START_DATETIME_MARGIN_MINS" : "0"
    }
  }
}
resource "aws_cloudwatch_log_group" "rtc_for_dist_query_timer" {
  name              = "/aws/lambda/${aws_lambda_function.rtc_for_dist_query_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "rtc_for_dist_query_timer" {
  name                = "${aws_lambda_function.rtc_for_dist_query_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Data Subscriber Timer Lambda"
  schedule_expression = local.rtc_for_dist_query_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "rtc_for_dist_query_timer" {
  rule       = aws_cloudwatch_event_rule.rtc_for_dist_query_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.rtc_for_dist_query_timer.arn
  depends_on = [null_resource.setup_trigger_rules]
}
resource "aws_lambda_permission" "rtc_for_dist_query_timer" {
  statement_id  = aws_cloudwatch_event_rule.rtc_for_dist_query_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.rtc_for_dist_query_timer.arn
  function_name = aws_lambda_function.rtc_for_dist_query_timer.function_name
}

#######################################################################


# Batch Query Lambda and Timer ---->

resource "aws_lambda_function" "batch_query_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_batch-query_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a job that will query batch data."
  function_name = "${var.project}-${var.venue}-${local.counter}-batch-query-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout     = 60  #Batch needs to load a large json file sometimes so needs more time
  memory_size = 512 #Batch uses 290mb total when parsing the disp frame json file
  environment {
    variables = {
      "MOZART_IP" : "${aws_instance.mozart.private_ip}",
      "GRQ_IP" : "${aws_instance.grq.private_ip}",
      "GRQ_ES_PORT" : "9200",
      "ENDPOINT" : "OPS",
      "JOB_RELEASE" : var.pcm_branch,
      "ANC_BUCKET" : "opera-ancillaries"
    }
  }
}
resource "aws_cloudwatch_log_group" "batch_query_timer" {
  name              = "/aws/lambda/${aws_lambda_function.batch_query_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "batch_query_timer" {
  name                = "${aws_lambda_function.batch_query_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Batch Timer Lambda"
  schedule_expression = var.batch_query_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "batch_query_timer" {
  rule       = aws_cloudwatch_event_rule.batch_query_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.batch_query_timer.arn
  depends_on = [null_resource.setup_trigger_rules]
}
resource "aws_lambda_permission" "batch_query_timer" {
  statement_id  = aws_cloudwatch_event_rule.batch_query_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.batch_query_timer.arn
  function_name = aws_lambda_function.batch_query_timer.function_name
}

# <------ Batch Query Lambda and Timer

# State-config Timers ---->

resource "aws_lambda_function" "gcov_catalog_ingest_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_catalog-ingest_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a catalog ingest job that will query GCOV data for DSWx-NI state configs."
  function_name = "${var.project}-${var.venue}-${local.counter}-gcov-catalog-ingest-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_HOST" : aws_instance.mozart.private_ip,
      "JOB_RELEASE" : var.pcm_branch,
    }
  }
}
resource "aws_cloudwatch_log_group" "gcov_catalog_ingest_timer" {
  name              = "/aws/lambda/${aws_lambda_function.gcov_catalog_ingest_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "gcov_catalog_ingest_timer" {
  name                = "${aws_lambda_function.gcov_catalog_ingest_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the GCOV Catalog Ingest Timer Lambda"
  schedule_expression = local.gcov_catalog_ingest_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "gcov_catalog_ingest_timer" {
  rule       = aws_cloudwatch_event_rule.gcov_catalog_ingest_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.gcov_catalog_ingest_timer.arn
  depends_on = [null_resource.setup_trigger_rules]

  input_transformer {
    input_paths = {
      time = "$.time"
    }
    input_template = <<EOF
{
  "time": <time>,
  "job_type": "${local.gcov_catalog_ingest_job_type}",
  "job_queue": "opera-job_worker-catalog_ingest",
  "priority": 0,
  "tags": "timer-GCOV-catalog-ingest",
  "minutes": ${var.gcov_catalog_ingest_trigger_window},
  "revision_margin": 0,
  "enable_dedup": true
}
EOF
  }
}
resource "aws_lambda_permission" "gcov_catalog_ingest_timer" {
  statement_id  = aws_cloudwatch_event_rule.gcov_catalog_ingest_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.gcov_catalog_ingest_timer.arn
  function_name = aws_lambda_function.gcov_catalog_ingest_timer.function_name
}

resource "aws_lambda_function" "gslc_catalog_ingest_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_catalog-ingest_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a catalog ingest job that will query GSLC data for DISP-NI state configs."
  function_name = "${var.project}-${var.venue}-${local.counter}-gslc-catalog-ingest-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_HOST" : aws_instance.mozart.private_ip,
      "JOB_RELEASE" : var.pcm_branch,
    }
  }
}
resource "aws_cloudwatch_log_group" "gslc_catalog_ingest_timer" {
  name              = "/aws/lambda/${aws_lambda_function.gslc_catalog_ingest_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "gslc_catalog_ingest_timer" {
  name                = "${aws_lambda_function.gslc_catalog_ingest_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the GSLC Catalog Ingest Timer Lambda"
  schedule_expression = local.gslc_catalog_ingest_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "gslc_catalog_ingest_timer" {
  rule       = aws_cloudwatch_event_rule.gslc_catalog_ingest_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.gslc_catalog_ingest_timer.arn
  depends_on = [null_resource.setup_trigger_rules]

  input_transformer {
    input_paths = {
      time = "$.time"
    }
    input_template = <<EOF
{
  "time": <time>,
  "job_type": "${local.gslc_catalog_ingest_job_type}",
  "job_queue": "opera-job_worker-catalog_ingest",
  "priority": 0,
  "tags": "timer-GSLC-catalog-ingest",
  "minutes": ${var.gslc_catalog_ingest_trigger_window},
  "revision_margin": 0,
  "enable_dedup": true
}
EOF
  }
}
resource "aws_lambda_permission" "gslc_catalog_ingest_timer" {
  statement_id  = aws_cloudwatch_event_rule.gslc_catalog_ingest_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.gslc_catalog_ingest_timer.arn
  function_name = aws_lambda_function.gslc_catalog_ingest_timer.function_name
}

resource "aws_lambda_function" "dswx_ni_expiry_eval_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_grq-on-demand_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a GRQ on-demand job check all incomplete DSWx-NI state configs for expiration"
  function_name = "${var.project}-${var.venue}-${local.counter}-dswx-ni-expiry-eval-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_HOST" : aws_instance.mozart.private_ip,
      "JOB_RELEASE" : var.pcm_branch,
    }
  }
}
resource "aws_cloudwatch_log_group" "dswx_ni_expiry_eval_timer" {
  name              = "/aws/lambda/${aws_lambda_function.dswx_ni_expiry_eval_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "dswx_ni_expiry_eval_timer" {
  name                = "${aws_lambda_function.dswx_ni_expiry_eval_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the DSWx-NI expiry eval Timer Lambda"
  schedule_expression = var.dswx_ni_expiry_eval_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "dswx_ni_expiry_eval_timer" {
  rule       = aws_cloudwatch_event_rule.dswx_ni_expiry_eval_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.dswx_ni_expiry_eval_timer.arn
  depends_on = [null_resource.setup_trigger_rules]

  input = jsonencode({
    es_query = {  # TODO: Verify this query
      "bool": {
        "must": [
          {
            "bool": {
              "must": [
                {
                  "term": {
                    "dataset.keyword": "dswx_ni-state-config"
                  }
                }
              ],
              "must_not": [
                {
                  "term": {
                    "metadata.is_complete": true
                  }
                },
                {
                  "term": {
                    "metadata.is_expired": true
                  }
                },
                {
                  "term": {
                    "metadata.is_skipped": true
                  }
                }
              ]
            }
          }
        ]
      }
    },
    job_type = local.dswx_ni_eval_job_type,
    job_queue = "opera-job_worker-evaluator",
    priority = 0,
    tags = "timer-dswx-ni-stateconfig-expiration-eval",
    kwargs = {},
    enable_dedup = false
  })

}
resource "aws_lambda_permission" "dswx_ni_expiry_eval_timer" {
  statement_id  = aws_cloudwatch_event_rule.dswx_ni_expiry_eval_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.dswx_ni_expiry_eval_timer.arn
  function_name = aws_lambda_function.dswx_ni_expiry_eval_timer.function_name
}

resource "aws_lambda_function" "rtc_catalog_ingest_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_catalog-ingest_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a catalog ingest job that will query RTC data for DSWx-S1 state configs."
  function_name = "${var.project}-${var.venue}-${local.counter}-rtc-catalog-ingest-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_HOST" : aws_instance.mozart.private_ip,
      "JOB_RELEASE" : var.pcm_branch,
    }
  }
}
resource "aws_cloudwatch_log_group" "rtc_catalog_ingest_timer" {
  name              = "/aws/lambda/${aws_lambda_function.rtc_catalog_ingest_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "rtc_catalog_ingest_timer" {
  name                = "${aws_lambda_function.rtc_catalog_ingest_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the RTC Catalog Ingest Timer Lambda"
  schedule_expression = local.rtc_catalog_ingest_trigger_frequency
  state               = "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "rtc_catalog_ingest_timer" {
  rule       = aws_cloudwatch_event_rule.rtc_catalog_ingest_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.rtc_catalog_ingest_timer.arn
  depends_on = [null_resource.setup_trigger_rules]

  input_transformer {
    input_paths = {
      time = "$.time"
    }
    input_template = <<EOF
{
  "time": <time>,
  "job_type": "${local.rtc_catalog_ingest_job_type}",
  "job_queue": "opera-job_worker-catalog_ingest",
  "priority": 0,
  "tags": "timer-RTC-catalog-ingest",
  "minutes": ${var.rtc_catalog_ingest_trigger_window},
  "revision_margin": 0,
  "enable_dedup": true
}
EOF
  }
}
resource "aws_lambda_permission" "rtc_catalog_ingest_timer" {
  statement_id  = aws_cloudwatch_event_rule.rtc_catalog_ingest_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.rtc_catalog_ingest_timer.arn
  function_name = aws_lambda_function.rtc_catalog_ingest_timer.function_name
}

resource "aws_lambda_function" "dswx_s1_expiry_eval_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_grq-on-demand_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a GRQ on-demand job check all incomplete DSWx-S1 state configs for expiration"
  function_name = "${var.project}-${var.venue}-${local.counter}-dswx-s1-expiry-eval-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_HOST" : aws_instance.mozart.private_ip,
      "JOB_RELEASE" : var.pcm_branch,
    }
  }
}
resource "aws_cloudwatch_log_group" "dswx_s1_expiry_eval_timer" {
  name              = "/aws/lambda/${aws_lambda_function.dswx_s1_expiry_eval_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "dswx_s1_expiry_eval_timer" {
  name                = "${aws_lambda_function.dswx_s1_expiry_eval_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the DSWx-S1 expiry eval Timer Lambda"
  schedule_expression = var.dswx_s1_expiry_eval_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "dswx_s1_expiry_eval_timer" {
  rule       = aws_cloudwatch_event_rule.dswx_s1_expiry_eval_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.dswx_s1_expiry_eval_timer.arn
  depends_on = [null_resource.setup_trigger_rules]

  input = jsonencode({
    es_query = {
      "bool": {
        "must": [
          {
            "bool": {
              "must": [
                {
                  "term": {
                    "dataset.keyword": "dswx_s1-state-config"
                  }
                },
                {
                  "term": {
                    "metadata.is_runnable": true
                  }
                }
              ],
              "must_not": [
                {
                  "term": {
                    "metadata.is_complete": true
                  }
                },
                {
                  "term": {
                    "metadata.is_expired": true
                  }
                },
                {
                  "term": {
                    "metadata.is_skipped": true
                  }
                }
              ]
            }
          }
        ]
      }
    },
    job_type = local.dswx_s1_eval_job_type,
    job_queue = "opera-job_worker-evaluator_verdi",
    priority = 0,
    tags = "timer-dswx-s1-stateconfig-expiration-eval",
    kwargs = {},
    enable_dedup = false
  })

}
resource "aws_lambda_permission" "dswx_s1_expiry_eval_timer" {
  statement_id  = aws_cloudwatch_event_rule.dswx_s1_expiry_eval_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.dswx_s1_expiry_eval_timer.arn
  function_name = aws_lambda_function.dswx_s1_expiry_eval_timer.function_name
}

resource "aws_lambda_function" "gunw_catalog_ingest_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_catalog-ingest_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a catalog ingest job that will query GUNW data for DSWx-NI & DISP-NI state configs."
  function_name = "${var.project}-${var.venue}-${local.counter}-gunw-catalog-ingest-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_HOST" : aws_instance.mozart.private_ip,
      "JOB_RELEASE" : var.pcm_branch,
    }
  }
}
resource "aws_cloudwatch_log_group" "gunw_catalog_ingest_timer" {
  name              = "/aws/lambda/${aws_lambda_function.gunw_catalog_ingest_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "gunw_catalog_ingest_timer" {
  name                = "${aws_lambda_function.gunw_catalog_ingest_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the GUNW Catalog Ingest Timer Lambda"
  schedule_expression = local.gunw_catalog_ingest_timer_trigger_frequency
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "gunw_catalog_ingest_timer" {
  rule       = aws_cloudwatch_event_rule.gunw_catalog_ingest_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.gunw_catalog_ingest_timer.arn
  depends_on = [null_resource.setup_trigger_rules]

  input_transformer {
    input_paths = {
      time = "$.time"
    }
    input_template = <<EOF
{
  "time": <time>,
  "job_type": "${local.gunw_catalog_ingest_job_type}",
  "job_queue": "opera-job_worker-catalog_ingest",
  "priority": 0,
  "tags": "timer-GUNW-catalog-ingest",
  "minutes": ${var.gunw_catalog_ingest_trigger_window},
  "revision_margin": 0,
  "enable_dedup": true
}
EOF
  }
}
resource "aws_lambda_permission" "gunw_catalog_ingest_timer" {
  statement_id  = aws_cloudwatch_event_rule.gunw_catalog_ingest_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.gunw_catalog_ingest_timer.arn
  function_name = aws_lambda_function.gunw_catalog_ingest_timer.function_name
}

resource "aws_lambda_function" "dist_s1_sc_submitter_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_grq-on-demand_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a GRQ on-demand job inspect DIST-S1 state config chains for processing"
  function_name = "${var.project}-${var.venue}-${local.counter}-dist-s1-sc-submitter-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_HOST" : aws_instance.mozart.private_ip,
      "JOB_RELEASE" : var.pcm_branch,
    }
  }
}
resource "aws_cloudwatch_log_group" "dist_s1_sc_submitter_timer" {
  name              = "/aws/lambda/${aws_lambda_function.dist_s1_sc_submitter_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "dist_s1_sc_submitter_timer" {
  name                = "${aws_lambda_function.dist_s1_sc_submitter_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the DIST-S1 submitter timer Lambda"
  schedule_expression = "rate(60 minutes)"
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "dist_s1_sc_submitter_timer" {
  rule       = aws_cloudwatch_event_rule.dist_s1_sc_submitter_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.dist_s1_sc_submitter_timer.arn
  depends_on = [null_resource.setup_trigger_rules]


  input = jsonencode({
    es_query = {"match_all":{}},
    job_type = "rtc_for_dist_query_fwd_sc_on_submittable",
    job_queue = "opera-job_worker-dist_s1_fwd_on_submittable",
    priority = 0,
    tags = "timer-dist-s1-stateconfig-submitter",
    kwargs = {"tile_filter":""},
    enable_dedup = false
  })
}
resource "aws_lambda_permission" "dist_s1_sc_submitter_timer" {
  statement_id  = aws_cloudwatch_event_rule.dist_s1_sc_submitter_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.dist_s1_sc_submitter_timer.arn
  function_name = aws_lambda_function.dist_s1_sc_submitter_timer.function_name
}


resource "aws_lambda_function" "dist_s1_sc_evaluator_timer" {
  depends_on    = [null_resource.download_lambdas]
  filename      = "${var.lambda_grq-on-demand_handler_package_name}-${var.lambda_package_release}.zip"
  description   = "Lambda function to submit a GRQ on-demand job inspect DIST-S1 state configs for processing"
  function_name = "${var.project}-${var.venue}-${local.counter}-dist-s1-sc-evaluator-timer"
  handler       = "lambda_function.lambda_handler"
  role          = var.lambda_role_arn
  runtime       = "python3.12"
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_HOST" : aws_instance.mozart.private_ip,
      "JOB_RELEASE" : var.pcm_branch,
    }
  }
}
resource "aws_cloudwatch_log_group" "dist_s1_sc_evaluator_timer" {
  name              = "/aws/lambda/${aws_lambda_function.dist_s1_sc_evaluator_timer.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}
resource "aws_cloudwatch_event_rule" "dist_s1_sc_evaluator_timer" {
  name                = "${aws_lambda_function.dist_s1_sc_evaluator_timer.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the DIST-S1 evaluator timer Lambda"
  schedule_expression = "rate(60 minutes)"
  state               = local.enable_download_timer ? "ENABLED" : "DISABLED"
  depends_on          = [null_resource.setup_trigger_rules]
}
resource "aws_cloudwatch_event_target" "dist_s1_sc_evaluator_timer" {
  rule       = aws_cloudwatch_event_rule.dist_s1_sc_evaluator_timer.name
  target_id  = "Lambda"
  arn        = aws_lambda_function.dist_s1_sc_evaluator_timer.arn
  depends_on = [null_resource.setup_trigger_rules]


  input = jsonencode({
    es_query = {"match_all":{}},
    job_type = "rtc_for_dist_query_fwd_sc_on_evaluatable",
    job_queue = "opera-job_worker-dist_s1_fwd_on_evaluatable",
    priority = 0,
    tags = "timer-dist-s1-stateconfig-evaluator",
    kwargs = {"batch_id":""},
    enable_dedup = false
  })
}
resource "aws_lambda_permission" "dist_s1_sc_evaluator_timer" {
  statement_id  = aws_cloudwatch_event_rule.dist_s1_sc_evaluator_timer.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.dist_s1_sc_evaluator_timer.arn
  function_name = aws_lambda_function.dist_s1_sc_evaluator_timer.function_name
}

# <------ State-config Timers

# Monitoring timers ---->

resource "aws_cloudwatch_event_rule" "opensearch_shards_monitor" {
  name                = "${aws_lambda_function.opensearch_shards_monitor.function_name}-Trigger"
  description         = "Cloudwatch event to trigger the Opensearch Shards Monitor Lambda"
  schedule_expression = var.opensearch_shards_monitor_trigger_frequency
  state               = "ENABLED"
}
resource "aws_cloudwatch_event_target" "opensearch_shards_monitor" {
  rule      = aws_cloudwatch_event_rule.opensearch_shards_monitor.name
  target_id = "Lambda"
  arn       = aws_lambda_function.opensearch_shards_monitor.arn
}
resource "aws_lambda_permission" "opensearch_shards_monitor" {
  statement_id  = aws_cloudwatch_event_rule.opensearch_shards_monitor.name
  action        = "lambda:InvokeFunction"
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.opensearch_shards_monitor.arn
  function_name = aws_lambda_function.opensearch_shards_monitor.function_name
}
# Lambda function to submit a job to check for expired L2_RAD_OGDR State Configs
resource "aws_lambda_function" "opensearch_shards_monitor" {
  depends_on                     = [null_resource.download_lambdas]
  filename                       = "${var.lambda_opensearch_shards_monitor_package_name}-${var.lambda_package_release}.zip"
  description                    = "Lambda function that publishes metrics on the Opensearch shards utilization of the cluster"
  function_name                  = "${var.project}-${var.venue}-${local.counter}-opensearch-shards-monitor"
  handler                        = "lambda_function.lambda_handler"
  role                           = var.lambda_role_arn
  runtime                        = "python3.12"
  reserved_concurrent_executions = 5
  vpc_config {
    security_group_ids = [var.cluster_security_group_id]
    subnet_ids         = data.aws_subnets.lambda_vpc.ids
  }
  timeout = 30
  environment {
    variables = {
      "MOZART_ES_URL" : "https://${aws_instance.mozart.private_ip}/mozart_es",
      "CLOUDWATCH_METRIC_NAMESPACE" : "HySDS"
      "CLOUDWATCH_METRIC_NAME" : "opensearch_shards_usage"
      "CLUSTER_NAME": "${var.project}-${var.venue}-${local.counter}"
    }
  }
}

resource "aws_cloudwatch_log_group" "opensearch_shards_monitor" {
  depends_on        = [aws_lambda_function.opensearch_shards_monitor]
  name              = "/aws/lambda/${aws_lambda_function.opensearch_shards_monitor.function_name}"
  retention_in_days = var.lambda_log_retention_in_days
}

# <------ Monitoring Timers
