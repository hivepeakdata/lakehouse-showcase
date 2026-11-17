# Network for the ECS tasks (airflow design D2, Terraform section): a VPC with two public subnets,
# an internet gateway and an S3 gateway endpoint. No NAT gateway and no private subnets: tasks get
# a public IP for outbound traffic only (the security group allows nothing in), and the public
# IPv4 charge applies only while a task runs. MWAA Serverless itself needs no VPC.
#
# The account's default VPC still exists (checked in slice 1), but a Terraform-owned VPC keeps the
# stack self-contained and goes with `destroy` (ADR 0012).

locals {
  vpc_cidr = "10.42.0.0/16"
  # Two AZs, one /24 each.
  public_subnets = {
    a = { az = "${var.region}a", cidr = "10.42.0.0/24" }
    b = { az = "${var.region}b", cidr = "10.42.1.0/24" }
  }
}

resource "aws_vpc" "lhs" {
  cidr_block           = local.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = { Name = "lhs" }
}

resource "aws_internet_gateway" "lhs" {
  vpc_id = aws_vpc.lhs.id
  tags   = { Name = "lhs" }
}

resource "aws_subnet" "public" {
  for_each = local.public_subnets

  vpc_id            = aws_vpc.lhs.id
  availability_zone = each.value.az
  cidr_block        = each.value.cidr

  tags = { Name = "lhs-public-${each.key}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.lhs.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.lhs.id
  }

  tags = { Name = "lhs-public" }
}

resource "aws_route_table_association" "public" {
  for_each = aws_subnet.public

  subnet_id      = each.value.id
  route_table_id = aws_route_table.public.id
}

# Free, and keeps S3 traffic (landing uploads, dbt artifacts) off the internet path.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.lhs.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.public.id]

  tags = { Name = "lhs-s3" }
}

# Egress only: tasks call AWS APIs and pull images; nothing connects to them.
resource "aws_security_group" "ecs_tasks" {
  name        = "lhs-ecs-tasks"
  description = "ECS tasks: outbound only"
  vpc_id      = aws_vpc.lhs.id
}

resource "aws_vpc_security_group_egress_rule" "ecs_tasks_all" {
  security_group_id = aws_security_group.ecs_tasks.id
  description       = "All outbound (AWS APIs, image pulls)"
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}
