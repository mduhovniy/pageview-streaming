#!/bin/sh
# Terraform launcher. Copies the configuration into an isolated working directory, selects the backend for the
# target, then runs init and the requested action. The resource configuration is identical for both targets.
#
#   TARGET=local  launch.sh apply     # LocalStack, local state in /state (a named volume)
#   TARGET=aws    launch.sh plan      # S3 backend; needs TF_STATE_BUCKET, TF_STATE_KEY and AWS credentials
set -eu

ACTION="${1:-apply}"
TARGET="${TARGET:-local}"
SRC="${INFRA_DIR:-/infra}"
WORK="$(mktemp -d)"
PLUGIN_DIR="${TF_PLUGIN_DIR:-/opt/tf-providers}"

cp -R "$SRC"/. "$WORK"/
rm -rf "$WORK/.terraform" "$WORK"/backend_override.tf

case "$TARGET" in
  local)
    mkdir -p /state
    cat > "$WORK/backend_override.tf" <<EOF
terraform {
  backend "local" {
    path = "/state/terraform-local.tfstate"
  }
}
EOF
    ;;
  aws)
    : "${TF_STATE_BUCKET:?TF_STATE_BUCKET is required for the aws target}"
    cat > "$WORK/backend_override.tf" <<EOF
terraform {
  backend "s3" {
    bucket       = "${TF_STATE_BUCKET}"
    key          = "${TF_STATE_KEY:-pageview-streaming/terraform.tfstate}"
    region       = "${TF_VAR_region:-eu-west-2}"
    encrypt      = true
    use_lockfile = true
  }
}
EOF
    ;;
  *)
    echo "TARGET must be local or aws" >&2
    exit 2
    ;;
esac

INIT_ARGS="-input=false"
if [ -d "$PLUGIN_DIR" ]; then
  # Providers are baked into the image, so the local demo needs no registry access at run time.
  INIT_ARGS="$INIT_ARGS -plugin-dir=$PLUGIN_DIR"
fi

cd "$WORK"
terraform init $INIT_ARGS >/dev/null
case "$ACTION" in
  apply)   terraform apply -input=false -auto-approve -var "target=$TARGET" ;;
  plan)    terraform plan -input=false -var "target=$TARGET" ;;
  destroy) terraform destroy -input=false -auto-approve -var "target=$TARGET" ;;
  output)  terraform output ;;
  *) echo "unknown action $ACTION" >&2; exit 2 ;;
esac
