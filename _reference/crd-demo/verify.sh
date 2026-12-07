#!/usr/bin/env bash
# 课程第 12 集 CRD 演示的验证脚本。在 WSL 里运行：bash /mnt/d/k8s-operator-lab/_reference/crd-demo/verify.sh
set -u
K="kubectl --kubeconfig /root/.kube/config.op-check"
D=/mnt/d/k8s-operator-lab/_reference/crd-demo

echo "--- 1) 注册 CRD"
$K apply -f "$D/crd.yaml"
$K wait --for=condition=Established crd/demos.example.com --timeout=30s
$K api-resources --api-group=example.com

echo "--- 2) 创建一个合法的自定义资源"
$K apply -f "$D/cr.yaml"
echo "   默认值：replicas=$($K get dm crd-demo -o jsonpath='{.spec.replicas}')（yaml 里没有写这个字段）"
$K get dm

echo "--- 3) 创建一个不满足 pattern 的资源"
$K apply -f "$D/cr-invalid.yaml" 2>&1 | sed 's/^/   /'

echo "--- 4) status 子资源：只能通过 /status 写入"
$K patch dm crd-demo --type merge -p '{"status":{"ready":true,"availableReplicas":2}}' >/dev/null
echo "   通过主资源修改 status，结果 ready=$($K get dm crd-demo -o jsonpath='{.status.ready}')"
$K patch dm crd-demo --subresource=status --type merge -p '{"status":{"ready":true,"availableReplicas":2}}' >/dev/null
echo "   通过 /status 修改，结果 ready=$($K get dm crd-demo -o jsonpath='{.status.ready}')"
$K get dm

echo "--- 5) scale 子资源"
$K scale dm crd-demo --replicas=5 >/dev/null
echo "   scale 之后 spec.replicas=$($K get dm crd-demo -o jsonpath='{.spec.replicas}')"

echo "--- 6) finalizer：清理完成之前删除不会生效"
$K patch dm crd-demo --type merge -p '{"metadata":{"finalizers":["example.com/finalizer"]}}' >/dev/null
$K delete dm crd-demo --wait=false >/dev/null
sleep 2
echo "   带有 finalizer 的对象执行 delete 之后："
$K get dm crd-demo -o jsonpath='   deletionTimestamp={.metadata.deletionTimestamp} finalizers={.metadata.finalizers}{"\n"}'
$K patch dm crd-demo --type merge -p '{"metadata":{"finalizers":null}}' >/dev/null
sleep 2
echo "   移除 finalizer 之后：$($K get dm 2>&1 | tail -1)"
