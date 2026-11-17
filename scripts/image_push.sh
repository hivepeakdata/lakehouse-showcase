#!/usr/bin/env bash
# Build the pipeline task image for ARM64 and push it to ECR (airflow design D6, ADR 0022).
#
#   AWS_PROFILE=lhs-showcase-admin scripts/image_push.sh [COMMIT]     (default: HEAD)
#
# The build context is `git archive COMMIT`: exactly the committed tree, so uncommitted changes
# are never in an image and the commit label tells the whole truth. The image is tagged with the
# commit and `main`. Afterwards the script writes the pushed digest to
# terraform/lakehouse/image.auto.tfvars (gitignored, like every *.tfvars), and the next
# `terraform apply` pins the three task definitions to it, so a week's runs provably used one
# build. A rebuild is: apply, this script, apply again.
#
# Needs Docker with buildx, and credentials (from the caller) that may push to the lhs-pipeline
# repository, which Terraform creates.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPOSITORY="lhs-pipeline"
REGION="us-west-2"
TFVARS="$ROOT/terraform/lakehouse/image.auto.tfvars"

[[ $# -le 1 ]] || { echo "usage: $0 [COMMIT]" >&2; exit 2; }
commit="$(git -C "$ROOT" rev-parse --verify "${1:-HEAD}^{commit}")"
short="${commit:0:12}"

if [[ -n "$(git -C "$ROOT" status --porcelain)" ]]; then
  echo "note: the working tree has uncommitted changes; they are not in the image ($short)" >&2
fi

account_id="$(aws sts get-caller-identity --query Account --output text)"
registry="${account_id}.dkr.ecr.${REGION}.amazonaws.com"
image="${registry}/${REPOSITORY}"

aws ecr get-login-password --region "$REGION" \
  | docker login --username AWS --password-stdin "$registry" >/dev/null

# Provenance and SBOM attestations off: they would push extra untagged manifests that count
# against the repository's keep-the-last-5 rule, and the digest is then a plain image manifest.
git -C "$ROOT" archive --format=tar "$commit" \
  | docker buildx build - \
      --platform linux/arm64 \
      --build-arg "GIT_COMMIT=$commit" \
      --provenance=false --sbom=false \
      --tag "$image:$short" --tag "$image:main" \
      --push

digest="$(aws ecr describe-images --region "$REGION" --repository-name "$REPOSITORY" \
  --image-ids "imageTag=$short" --query 'imageDetails[0].imageDigest' --output text)"
[[ "$digest" == sha256:* ]] || { echo "no digest found for $image:$short" >&2; exit 1; }

cat >"$TFVARS" <<EOF
# Written by scripts/image_push.sh; the task definitions pin this image (ADR 0022).
pipeline_image_digest = "$digest" # commit $commit
EOF

echo "pushed $image:$short ($digest)"
echo "wrote $TFVARS; run terraform plan/apply in terraform/lakehouse to pin it"
