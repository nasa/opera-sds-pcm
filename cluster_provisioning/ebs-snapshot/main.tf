locals {
  key_name = var.keypair_name != "" ? var.keypair_name : split(".", basename(var.private_key_file))[0]
}

resource "aws_launch_template" "verdi" {
  name_prefix   = "${var.project}-${var.venue}-pcm-verdi-"
  image_id      = "resolve:ssm:arn:aws:ssm:${var.region}:${var.ssm_account_id}:parameter/iems/pcm/verdi/${var.verdi_ami_version}"
  instance_type = var.verdi["instance_type"]
  key_name      = local.key_name

  iam_instance_profile {
    name = var.pcm_verdi_role["name"]
  }

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "optional"
    http_put_response_hop_limit = 3
    instance_metadata_tags      = "enabled"
  }

  network_interfaces {
    associate_public_ip_address = false
    subnet_id                   = var.subnet_id
    security_groups             = [var.public_verdi_security_group_id]
  }

  block_device_mappings {
    device_name = var.verdi["device_name"]
    ebs {
      volume_size           = var.verdi["device_size"]
      volume_type           = "gp3"
      delete_on_termination = true
    }
  }

  tag_specifications {
    resource_type = "instance"
    tags = {
      Name  = "${var.project}-${var.venue}-pcm-${var.verdi["name"]}-standalone"
      Bravo = "pcm"
    }
  }

  tag_specifications {
    resource_type = "volume"
    tags = {
      Bravo = "pcm"
    }
  }

  lifecycle {
    ignore_changes = [tag_specifications]
  }
}

resource "aws_instance" "verdi" {
#  count      = local.verdi_release_is_develop || !local.snapshot_exists ? 1 : 0
  depends_on = [aws_ebs_volume.verdi_docker]
  launch_template {
    id      = aws_launch_template.verdi.id
    version = "$Latest"
  }
  availability_zone = var.az
  private_ip        = var.verdi["private_ip"] != "" ? var.verdi["private_ip"] : null

  #This is very important, as it tells terraform to not mess with tags
  lifecycle {
    ignore_changes = [tags, volume_tags]
  }
}

#resource "aws_instance" "verdi" {
#  depends_on           = [aws_ebs_volume.verdi_docker]
#  ami                  = data.aws_ami.verdi_ami.id
#  instance_type        = var.verdi["instance_type"]
#  key_name             = local.key_name
#  availability_zone    = var.az
#  iam_instance_profile = var.pcm_verdi_role["name"]
#  private_ip           = var.verdi["private_ip"] != "" ? var.verdi["private_ip"] : null
#  tags = {
#    Name  = "${var.project}-${var.venue}-pcm-${var.verdi["name"]}-standalone",
#    Bravo = "pcm"
#  }
#  volume_tags = {
#    Bravo = "pcm"
#  }
#  #This is very important, as it tells terraform to not mess with tags
#  lifecycle {
#    ignore_changes = [tags]
#  }
#  subnet_id              = var.subnet_id
#  vpc_security_group_ids = [var.public_verdi_security_group_id]
#
#  ebs_block_device {
#    device_name           = var.verdi["device_name"]
#    volume_size           = var.verdi["device_size"]
#    delete_on_termination = true
#  }
#}

# Create EBS volume
resource "aws_ebs_volume" "verdi_docker" {
  availability_zone = var.az
  size              = var.verdi["docker_device_size"]
  type              = "gp3"
  tags = {
    Name  = "${var.project}-${var.venue}-pcm-verdi-docker-ebs-volume",
    Bravo = "pcm"
  }
}

# Attach EBS Volume
resource "aws_volume_attachment" "volume_attachment" {
  device_name = var.verdi["docker_device_name"]
  volume_id   = aws_ebs_volume.verdi_docker.id
  instance_id = aws_instance.verdi.id

  connection {
    type        = "ssh"
    host        = aws_instance.verdi.private_ip
    user        = "ops"
    private_key = file(var.private_key_file)
  }

  provisioner "file" {
    content     = templatefile("${path.module}/bash_profile.verdi.tmpl", {})
    destination = ".bash_profile"
  }

  # The file provisioners below upload to paths relative to the ops user's home
  # (as the .bash_profile one above already does). An absolute "$${HOME}/..."
  # destination does NOT work here: the provisioner passes the path through
  # without shell expansion, so scp looks for a literal directory named
  # "$${HOME}" and fails with "No such file or directory". Their parent
  # directories are not on the builder AMI either -- and a file provisioner
  # cannot create them -- so make them first.
  provisioner "remote-exec" {
    inline = [
      "mkdir -p $HOME/verdi/etc $HOME/verdi/ops/hysds-dockerfiles/verdi",
    ]
  }

  provisioner "file" {
    content     = templatefile("${path.module}/supervisord.conf.verdi.standalone", {})
    destination = "verdi/etc/supervisord.conf"
  }

  provisioner "file" {
    content     = templatefile("${path.module}/docker-compose.yml.verdi.standalone", {})
    destination = "verdi/ops/hysds-dockerfiles/verdi/docker-compose.yml"
  }

  provisioner "remote-exec" {
    inline = [
      "set -ex",
      "source ~/verdi/bin/activate",
      "if [ \"${var.verdi_release}\" = develop ]; then",
      " echo ${var.docker_pwd} | docker login --username ${var.docker_user} --password-stdin",
      " docker pull logstash:${var.logstash_release}",
      " docker pull registry:${var.registry_release}",
      " docker pull hysds/verdi:${var.verdi_release}",
      "else",
      "  wget https://cae-artifactory.jpl.nasa.gov/artifactory/${var.artifactory_repo}/gov/nasa/jpl/iems/sds/pcm/${var.verdi_release}/hysds-mozart_venv-${var.verdi_release}.tar.gz!/mozart/pkgs/hysds-verdi-${var.verdi_release}.tar.gz",
      "  docker load < hysds-verdi-${var.verdi_release}.tar.gz",
      "  rm hysds-verdi-${var.verdi_release}.tar.gz",
      "  curl -O \"https://cae-artifactory.jpl.nasa.gov/artifactory/${var.artifactory_repo}/gov/nasa/jpl/iems/sds/pcm/logstash/${var.logstash_release}/logstash-oss-${var.logstash_release}.tar.gz\"",
      "  docker load < logstash-oss-${var.logstash_release}.tar.gz",
      "  rm logstash-oss-${var.logstash_release}.tar.gz",
      "  curl -O \"https://cae-artifactory.jpl.nasa.gov/artifactory/${var.artifactory_repo}/gov/nasa/jpl/iems/sds/pcm/docker-registry/${var.registry_release}/docker-registry-${var.registry_release}.tar.gz\"",
      "  docker load < docker-registry-${var.registry_release}.tar.gz",
      "  rm docker-registry-${var.registry_release}.tar.gz",
      "fi",
      "  curl -O \"https://artifactory-fn.jpl.nasa.gov:443/artifactory/general/gov/nasa/jpl/opera/sds/pge/dswx_hls/opera_pge-dswx_hls-${var.pge_releases["dswx_hls"]}.tar.gz\" \\",
      "  --header 'Authorization: Basic ${base64encode(format("%s:%s", var.artifactory_fn_user, var.artifactory_fn_api_key))}'",
      "  docker load -i opera_pge-dswx_hls-${var.pge_releases["dswx_hls"]}.tar.gz",

      "docker tag hysds/verdi:${var.verdi_release} hysds/verdi:latest",
      # Start verdi once with the script the AMI's start-verdi.service runs.
      # The 6.20 AMI line keeps it in the verdi venv; older lines keep it
      # under /etc/systemd/system/start-verdi.d.
      "START_VERDI=",
      "for f in /etc/systemd/system/start-verdi.d/start-verdi.sh /home/ops/verdi/bin/start-verdi.sh; do if [ -x $f ]; then START_VERDI=$f; break; fi; done",
      "test -n \"$START_VERDI\"",
      "$START_VERDI",
      "docker stop $(docker ps -a -q)",
      "docker rm $(docker ps -a -q)",
      # Record where the images landed: they must be on the attached volume,
      # which is the one that gets snapshotted.
      "docker images",
      "lsblk",
      "df -h",
      "echo 'SUCCESS: EBS Snapshot was created' > /tmp/result.txt"
    ]
  }

  provisioner "remote-exec" {
    inline = [
      "set -ex",
      "source ~/.bash_profile",
      "SUCCESS=$(grep -c ^SUCCESS /tmp/result.txt)",
      "if [[ \"$${SUCCESS}\" -eq 0 ]]; then exit 1; fi",
    ]
  }

  provisioner "local-exec" {
    command = "scp -o StrictHostKeyChecking=no -q -i ${var.private_key_file} ops@${aws_instance.verdi.private_ip}:/tmp/result.txt ."
  }
}

resource "aws_ebs_snapshot" "verdi_docker_snapshot" {
  depends_on  = [aws_volume_attachment.volume_attachment]
  volume_id   = aws_ebs_volume.verdi_docker.id
  description = "EBS Volume Snapshot containing Docker ${var.verdi_release}, Registry ${var.registry_release}, and Logstash ${var.logstash_release}"
  tags = {
    Name     = "${var.project}-${var.venue}-pcm-verdi-docker-ebs-volume-snapshot",
    Bravo    = "pcm"
    Verdi    = var.verdi_release
    Registry = var.registry_release
    Logstash = var.logstash_release
    # the verdi AMI line the volume was baked on; the cluster's snapshot lookup
    # matches it against the verdi AMI version its workers launch from
    VerdiAmi = var.verdi_ami_version
  }
  #This is very important, as it tells terraform to not mess with tags
  lifecycle {
    ignore_changes  = [tags]
    prevent_destroy = true
  }
  # Default 10m is too short for a verdi-sized volume (~50GB+ of docker images);
  # build #55 hit the timeout while the snapshot was still pending.
  timeouts {
    create = "30m"
  }
}
