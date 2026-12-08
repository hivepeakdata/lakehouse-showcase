# ADR 0044: The agent reaches Claude through Amazon Bedrock under IAM, with no keys

- Status: Accepted, 2026-12-08: the owner decided phase 4 D3 (A, Bedrock), and slice 3's
  verify items kept it, with one change to the region SCP that the owner approved
- Date: 2026-12-08

## Context

Phase 4's agent needs a Claude model. D3 weighed three ways to reach one:

- Amazon Bedrock, governed by IAM;
- Claude Platform on AWS (Anthropic-operated, SigV4, billed through Marketplace);
- the Anthropic API with an API key.

ADR 0009 rules out long-lived secrets, so a key was never the plan. Slice 3 checked D3's
assumptions against AWS's docs and the account on 2026-12-08:

- **Claude Opus 5.5 is not served in-Region in us-west-2.** The bare model ID works in
  eu-west-2 only. From us-west-2 the model is reached through the US geographic inference
  profile `us.anthropic.claude-opus-5-5` (destinations us-east-1, us-east-2, us-west-2) or the
  global one.
- **The `bedrock-mantle` endpoint** (the SDK's `AnthropicBedrockMantle`) is not offered in
  us-west-2. So the agent uses `AnthropicBedrock` on `bedrock-runtime`, which supports adaptive
  thinking, effort and explicit prompt caching.
- **The member account's region SCP blocked the profile.** For a geographic profile, Bedrock
  authorizes the foundation model in every destination Region, and `lhs-deny-other-regions`
  denies us-east-1 and us-east-2.
- **There is no use-case form for Opus 4.7 and later.** The model is sold through AWS
  Marketplace, and the account needs an agreement before any role can invoke it.

## Decision

1. **Bedrock, signed by the `lhs-agent` role,** assumed from the owner's Identity Center
   session like `lhs-dbt`. No IAM user, no access key, no Anthropic API key anywhere.
2. **The US geographic profile, not the global one.** Requests stay in US Regions. The global
   profile is 10% cheaper ($4 / $20 per million input / output tokens against $4.40 / $22),
   but it routes to any commercial Region, which an account fenced to us-west-2 should not do
   for a cost difference this small.
3. **The SCP keeps its deny, with a one-profile exemption.** `deny_other_regions` gains an
   `ArnNotLike bedrock:InferenceProfileArn` condition on exactly
   `arn:aws:bedrock:us-west-2:<member>:inference-profile/us.anthropic.claude-opus-5-5`. Only
   Bedrock's routing of that profile carries the key, and the call itself must still be made
   in us-west-2. Every other request outside us-west-2 is still denied. The change is in
   `terraform/org`, which is never destroyed; the owner approved the apply on 2026-12-08.
4. **IAM grants the profile, and the model only through it.** `lhs-agent` may call
   `bedrock:InvokeModel` and `InvokeModelWithResponseStream` on the profile ARN. On the
   foundation model in the three destination Regions it may call them only with
   `bedrock:InferenceProfileArn` equal to that profile. A direct call to the foundation model,
   or to any other model, is an implicit deny (the policy simulator shows it).
5. **The Marketplace agreement is the owner's one-time step** (runbook, section 12), made as
   admin. `lhs-agent` has no Marketplace permission. The agreement is account-level and
   survives `destroy` of `terraform/lakehouse`.

## Alternatives considered

- **Claude Platform on AWS:** the full Claude API with same-day features, also IAM-signed. It
  needs a Marketplace subscription plus a Claude workspace. It is the answer if a feature
  Bedrock lacks becomes necessary; this design needs none.
- **An Anthropic API key:** the simplest client, and a secret to store and rotate, which
  ADR 0009 forbids.
- **Lift the SCP for Bedrock entirely**, for example by exempting `bedrock:*`. That is wider
  than needed: any model, any profile, any Region.
- **A model served in-Region in us-west-2:** none of the current Claude models is. An older
  model would change D7, which is the owner's decision.

## Consequences

- The org SCP now names one inference profile. A change of model or profile needs an apply in
  `terraform/org`, with the owner's OK, as well as in `terraform/lakehouse`.
- Bedrock bills the model through AWS Marketplace, so Cost Explorer shows it under the
  provider, not under Bedrock.
- **Found on 2026-12-08: the account's quota for the model is 0.** Service Quotas show an
  applied value of 0 tokens per minute for Opus 5.5's cross-region and global cross-region
  inference (L-A4430697, L-A103A344), against an AWS default of 30,000,000. The same is true
  for every Claude model from Opus 4.7 on, while older models have quotas. Even with the
  agreement in place, invocation fails with `AccessDeniedException: ... is not available for
  this account`. AWS's guidance is a Support case. That is the owner's step, and model calls
  wait on it. Nothing in this decision changes, but the first successful call is still to come.

## Amendment, 2026-12-08: the model is Claude Sonnet 4.6

AWS declined the quota request for Opus 5.5 on the same day. The reason given was account
history and usage patterns, and it "may change automatically as time passes". The owner chose
Claude Sonnet 4.6 (`us.anthropic.claude-sonnet-4-6`), the cheapest of the two strongest models
with quota (6M tokens per minute; $3.30 / $16.50 per million input / output tokens through the
US profile). Everything above holds, with one change: the SCP exemption and `lhs-agent`'s grants
now name two US profiles, Sonnet 4.6 and Opus 5.5. Opus 5.5 stays so that moving back is a
change to `agent/` only. Sonnet 4.6 predates Opus 4.7, so the account also needs Anthropic's
use-case form, the owner's step in the Bedrock console (runbook, step 12).
