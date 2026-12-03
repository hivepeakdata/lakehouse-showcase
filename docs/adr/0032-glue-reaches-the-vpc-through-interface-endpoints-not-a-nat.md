# ADR 0032: Glue reaches the VPC through interface endpoints, not a NAT

- Status: Accepted by the owner, 2026-12-02; confirmed by slice 1 on 2026-12-03 (the four
  endpoints were enough)
- Date: 2026-12-02

## Context

MSK Serverless is reachable only from inside a VPC. The lakehouse VPC (`network.tf`) has two
public subnets, an internet gateway and an S3 gateway endpoint, and no NAT: ECS tasks get a
public IP for egress. A Glue job with a NETWORK connection runs with interfaces in the
connection's subnet that get no public IP, so without a NAT it reaches only the VPC and its
endpoints. It still has to call Glue, STS, CloudWatch Logs and CloudWatch metrics
([streaming design](../streaming-design.md) D6).

## Decision

1. **The Glue streaming job joins the VPC through a NETWORK connection** in one of the existing
   subnets, with its own security group.
2. **Interface endpoints for `glue`, `sts`, `logs` and `monitoring`,** created and destroyed with
   the window (ADR 0029), plus the existing S3 gateway endpoint. Slice 1 adds any endpoint the
   job turns out to need and records the final list.
3. **MSK Serverless's security group allows port 9098 (IAM) only** from the producer's and the
   Glue job's security groups.
4. **The producer stays a public-IP Fargate task,** as the other ECS tasks are.

## Alternatives considered

- **A NAT gateway:** works for anything the job calls, but about $0.045 an hour plus data, and
  traffic leaves the VPC. Kept as the fallback if the endpoint list grows awkward.
- **Private subnets for everything, with endpoints for ECS too:** more endpoints (ECR, ECS) for
  the batch tasks with no streaming benefit.

## Consequences

- About $0.08 an hour while a window is open (4 endpoints × 2 AZs); nothing between windows.
- Traffic from Glue to AWS APIs stays on AWS's network.
- A new AWS call in the job can fail with a timeout, not a clear error, until its endpoint exists.
