#!/usr/bin/env bash
# 重新生成 pkg/generated 下的全部代码（课程第 13 集 hack/update-codegen.sh 的 v0.36 版本）。
#
# 用法（在工程根目录下，用 Git Bash 执行）：
#   CODEGEN_DIR=/path/to/code-generator KUBE_CODEGEN_TAG=v0.36.7 bash hack/update-codegen.sh
#
# v0.23 的 generate-groups.sh 在 v0.36 的 code-generator 里已经被删除，改为 source kube_codegen.sh
# 后调用其中的函数。生成之前先执行 go mod tidy，否则生成器会因为 go.sum 不完整而加载包失败。
set -o errexit
set -o nounset
set -o pipefail

SCRIPT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "${SCRIPT_ROOT}"
CODEGEN_DIR="${CODEGEN_DIR:?请通过 CODEGEN_DIR 指定 code-generator 仓库的路径}"

# 生成之前先补全 go.sum，否则生成器会因为 go.sum 不完整而加载包失败。
# -e 表示忽略"main.go 引用了还没生成的包"这类错误，这样首次生成时也能执行。
go mod tidy -e
# shellcheck source=/dev/null
source "${CODEGEN_DIR}/kube_codegen.sh"

# 1) deepcopy
# v0.36.7 的 code-generator 仓库里没有 hack/boilerplate.go.txt，所以用 --boilerplate 指定自己的文件头。
kube::codegen::gen_helpers --boilerplate "${SCRIPT_ROOT}/hack/boilerplate.go.txt" ./pkg/apis

# 2) clientset、lister、informer、applyconfiguration
gen_client_args=(
  --boilerplate "${SCRIPT_ROOT}/hack/boilerplate.go.txt"
  --output-dir ./pkg/generated
  --output-pkg github.com/pro12221/operator-crd/pkg/generated
  --with-watch
  --with-applyconfig
  ./pkg/apis
)

if [[ "$(go env GOOS)" == "windows" ]]; then
  # Windows 上 informer-gen 会把 3 个文件的 package 声明写成带反斜杠的路径，并以错误退出；
  # 文件其实已经生成，所以这里忽略它的退出码，随后把 package 声明改回来。
  kube::codegen::gen_client "${gen_client_args[@]}" || true
  sed -i '/^package pkg/c\package externalversions' \
    pkg/generated/informers/externalversions/generic.go \
    pkg/generated/informers/externalversions/factory.go
  sed -i '/^package pkg/c\package internalinterfaces' \
    pkg/generated/informers/externalversions/internalinterfaces/factory_interfaces.go
  gofmt -w pkg/generated
else
  kube::codegen::gen_client "${gen_client_args[@]}"
fi

go mod tidy
go build ./...
echo "代码生成完成"
