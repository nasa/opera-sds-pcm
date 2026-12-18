# OPERA-terraform
OPERA cluster provisioning using Terraform

## Prerequisites
1. Install Terraform from https://www.terraform.io/. You can run `terraform` from any machine or your laptop. Minimum version required is 0.13.0.
1. If you are using AWS, make sure you have your credentials setup up. To set them up, install the AWS CLI from https://aws.amazon.com/cli/ and run `aws configure`.
1. If you need Temporary AWS keys, follow the instructions at https://wiki.jpl.nasa.gov/display/NISARSDS/Temporary+AWS+Key+Instructions to set that up.

## Usage
1. Clone the repo
   ```
   git clone https://github.com/nasa/opera-sds-pcm.git
   cd cluster_provisioning
   ```
1. If you are provisioning a cluster in the dev AWS account:
   ```
   cd dev
   ```
   If you are provisioning a cluster in the I&T AWS account:
   ```
   cd int
   ```
   If you are provisioning a cluster in the ops AWS account:
   ```
   cd ops
   ```
1. Initialize so plugins are installed:
   ```
   terraform init
   ```
1. Authenticate via JPL's federated services to retrieve your temporary AWS access keys:
   ```
   aws-login-pub.py
   ```
    - Instructions are located at https://github.jpl.nasa.gov/cloud/Access-Key-Generation. This will save your temporary creds under the `saml-pub` profile.
1. If applicable, edit the variables.tf file with custom variables for this installation venue. Many of these values can be acquired from the aws console.
   ```
   vi variables.tf
   ```
    - For ami values, use the recommended amis from SA team
    - If you want to use separate security groups for mozart/metrics/ci/grq/verdi etc, you can create variable "vpc_security_group_id_<instance_name>" but in that case you will have to update aws.tf file to replace the values.
1. Determine the following values for your HySDS cluster. Note that `project`, `venue` and `counter` will be used to uniquely name and identify your cluster's resources:

| Variable          | Description              | Default Value (if any) |
|:-----------------:|:-------------------------|:----------------------:|
| hysds_release     | HySDS core release to install. e.g. v4.0.1-beta.8-oraclelinux, develop. | develop |
| private_key_file  | Path to the PEM key file. e.g. ~/.ssh/pcmdev.pem. |
| project           | Name of the project e.g. nisar, smap, aria, grfn. For OPERA, value is opera. | opera |
| venue             | Venue name e.g. ops, dev, test, hyunlee, chrisjrd, etc. |
| counter           | Integer value e.g. 1, 2, 3. |
| git_auth_key      | github OAUTH token. Can be generated from the GitHub User Interface. |
| jenkins_api_key   | Jenkins API token. Can be generated from the Jenkins User Interface. |
| cluster_security_group_id | The Cluster Security Group ID specific to your user. Can be found under the Security Groups interface in the AWS Console. |
| verdi_security_group_id | The Verdi Security Group ID specific to your user. Can be found under the Security Groups interface in the AWS Console. |
| cnm_r_event_trigger | Specify either 'sns' or 'kinesis' to handle processing of CNM-R messages. | sns |
| pcm_branch | Specify the opera-pcm branch to use in provisioning. | develop |
| product_delivery_branch | Specify the CNM_product_delivery repo branch to use in provisioning. | develop | 
| lambda_package_release | Specify the release version of the Lambda package to deploy. | develop |
| 
1. Validate your configuration:
   ```
   terraform validate --var pcm_branch=<branch_or_tag> --var hysds_release=v4.0.1-beta.8-oraclelinux --var private_key_file=<PEM key file> --var project=opera --var venue=<venue_value> --var counter=<1, 2, 3, ..>  --var git_auth_key=<GIT OAUTH TOKEN> --var jenkins_api_key=<JENKINS API KEY> --var cluster_security_group_id=<user_specific_cluster_security_group_id> --var verdi_security_group_id=<verdi_specific_cluster_security_group_id> --var asg_vpc=<asg_vpc>
   ```
1. Build your OPERA cluster:
   ```
   terraform apply --var pcm_branch=<branch_or_tag> --var hysds_release=v4.0.1-beta.8-oraclelinux --var private_key_file=<PEM key file> --var project=opera --var venue=<venue_value> --var counter=<1, 2, 3, ..>  --var git_auth_key=<GIT OAUTH TOKEN> --var jenkins_api_key=<JENKINS API KEY> --var cluster_security_group_id=<user_specific_cluster_security_group_id> --var verdi_security_group_id=<verdi_specific_cluster_security_group_id> --var asg_vpc=<asg_vpc>
   ```
1. Show status of your OPERA cluster:
   ```
   terraform show
   ```
1. Destroy your OPERA cluster once it's no longer needed:
   ```
   terraform destroy --var pcm_branch=<branch_or_tag> --var hysds_release=v4.0.1-beta.8-oraclelinux --var private_key_file=<PEM key file> --var project=opera --var venue=<venue_value> --var counter=<1, 2, 3, ..>  --var git_auth_key=<GIT OAUTH TOKEN> --var jenkins_api_key=<JENKINS API KEY> --var cluster_security_group_id=<user_specific_cluster_security_group_id> --var verdi_security_group_id=<verdi_specific_cluster_security_group_id> --var asg_vpc=<asg_vpc>
   ```

## Control-plane architecture (x86_64 or Graviton)
The CPU architecture of mozart, metrics, grq and factotum follows their `instance_type` values
(`modules/common/arch.tf`). A Graviton type (e.g. `r7g.4xlarge`) makes the host arm64; an x86 type
(e.g. `r6i.4xlarge`) makes it x86_64. From that, terraform picks:

- the newest AMI of that architecture whose name matches `ami_name_pattern` (default
  `OL8 IEMS {role} {version} *`, with the versions from `default_ami_versions`, currently the
  `v6.20.d` line), and
- the HySDS bundles for that architecture (`hysds-*-<hysds_release>-arm64.tar.gz` on Graviton, the
  unsuffixed names on x86_64), which must exist in the artifact repository.

All four hosts must share one architecture; `terraform plan` fails otherwise. Worker pools are not
affected: they keep their own instance types and AMI, and mozart stages the verdi, registry and
logstash images in both architectures to the code bucket.

Every venue defaults to x86_64 types. The PCM container image is built for amd64 only, so on a
Graviton control plane any PCM job that runs on a factotum queue fails with `Exec format error`
(for example `job-OPS_report_lambda`, which the `trigger-OPS_report_lambda` rule sends to
`factotum-job_worker-small`). Move a venue to Graviton only once such jobs run on x86_64 workers or
the PCM image is built for arm64 too: set the four `instance_type` values to Graviton types (e.g.
`r6i.4xlarge` -> `r7g.4xlarge`) and redeploy. The reverse change moves it back.

The factotum supervisord profile is also chosen from the instance type (`r6i.4xlarge` and
`r7g.4xlarge` get `supervisord.conf.factotum.small_instance`, `r5.8xlarge` gets `.large_instance`,
anything else the default file). A venue can pin it instead with a `supervisord_profile` key in its
`factotum` variable: `small_instance`, `large_instance` or `default`.

## Verdi registry snapshot
Worker launch templates attach the newest EBS snapshot tagged with the HySDS release (`Verdi`), `Registry`,
`Logstash` and the verdi AMI version the workers launch from (`VerdiAmi`, the `autoscale` entry of the AMI
versions). The `ebs-snapshot` root bakes and tags it. A snapshot baked on another verdi AMI line is not used:
`terraform plan` fails when there is no match, so bake a snapshot for the HySDS release on the verdi AMI line
being deployed. To reuse an existing snapshot that is known to work with a verdi AMI version, add a `VerdiAmi`
tag with that version to it.
