#!/bin/bash
# Install Terraform into ~/bin (CloudShell keeps only $HOME between sessions).
#   bash infra/aws/terraform/scripts/install-terraform.sh          # 1.9.8
#   TF_VERSION=1.10.5 bash infra/aws/terraform/scripts/install-terraform.sh
set -euo pipefail

VERSION=${TF_VERSION:-1.9.8}
case "$(uname -m)" in
  x86_64) ARCH=amd64 ;;
  aarch64) ARCH=arm64 ;;
  *) echo "unsupported CPU $(uname -m)" >&2; exit 1 ;;
esac

if [ -x "$HOME/bin/terraform" ] && "$HOME/bin/terraform" version | grep -q "v${VERSION}"; then
  echo "Terraform ${VERSION} already in ~/bin"
else
  mkdir -p "$HOME/bin"
  curl -fsSL -o "/tmp/terraform_${VERSION}.zip" "https://releases.hashicorp.com/terraform/${VERSION}/terraform_${VERSION}_linux_${ARCH}.zip"
  unzip -oq "/tmp/terraform_${VERSION}.zip" terraform -d "$HOME/bin"
  rm -f "/tmp/terraform_${VERSION}.zip"
fi
# shellcheck disable=SC2016  # $HOME/$PATH must expand when .bashrc runs
grep -q 'HOME/bin' "$HOME/.bashrc" 2>/dev/null || echo 'export PATH="$HOME/bin:$PATH"' >> "$HOME/.bashrc"
"$HOME/bin/terraform" version
