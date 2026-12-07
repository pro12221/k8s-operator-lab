# gpu-ops-operators

Two Kubernetes operators for GPU clusters. Built with kubebuilder v4.15.0 and controller-runtime v0.24.1, tested on Kubernetes v1.36.

| Operator | API group | What it does |
|---|---|---|
| Oversell Operator | `oversell.example.com/v1` | Advertises extra CPU and memory on batch nodes as the extended resources `oversell.example.com/cpu` and `oversell.example.com/memory` |
| GPU Defragmenter | `defrag.example.com/v1` | Finds GPU nodes that are only lightly used, evicts their pods through the Eviction API so that they are rescheduled onto busier nodes, and thereby frees whole nodes for large jobs |

## Architecture

```
                 watch               watch                 watch
 OversellPolicy ────────┐ Node ─────────────────┐ Pod ────────────────┐
 GPUDefragPolicy ───────┤                       │                     │
                        ▼                       ▼                     ▼
   ┌───────────────────────────────────────────────────────────────────┐
   │ Manager (one process)                                               │
   │   cache: OversellPolicy, GPUDefragPolicy, Node, Pod                 │
   │   Reconcile(oversell)                        Reconcile(defrag)              │
   └──────────┬──────────────────────────────────────┬────────────────┘
              │ patch Node.status                     │ patch Node.spec.unschedulable
              │ (extended resources)                  │ Eviction API
              │                                       │ update GPUDefragPolicy.status
              ▼                                       ▼
        ┌─────────────────────────────────────────────────────┐
        │ API Server                                          │
        └─────────────────────────────────────────────────────┘
```

The two operators change different fields of the Node object, so they can manage the same node at the same time.

### Oversell Operator

A policy selects nodes by label and states how much extra CPU and memory to advertise on them.

Why extended resources, rather than a larger `allocatable.cpu`? The kubelet recomputes cpu, memory and pods from the machine info every 10 seconds and overwrites foreign values (measured on v1.36.4: the value was reverted after 11 seconds). Extended resources written to both `status.capacity` and `status.allocatable` are left alone.

Before the first patch, the operator records the original values in the annotation `oversell.example.com/baseline`. The reconciler compares the node with the desired state first, and patches only when they differ. Patches are built with `client.MergeFrom`, so only the changed fields are sent.

### GPU Defragmenter

1. List the GPU nodes selected by `spec.nodeSelector`. For each node, list its pods with a field index on `spec.nodeName`.
2. Compute a fragmentation index for each node, and find nodes whose GPU pods would all fit on other nodes.
3. Cordon such a node, evict its GPU pods with the Eviction API (`policy/v1`), then uncordon it once they are gone.

Two switches make this safe to try:

- `spec.dryRun: true` computes and reports the plan but never cordons a node or calls the Eviction API.
- `spec.eviction.enabled: false` keeps the operator in plan-only mode even when `dryRun` is `false`.

Pods are only evicted when `dryRun` is `false` and `eviction.enabled` is `true`.

## Quick start

Prerequisites: Go 1.26, a Kubernetes v1.36 cluster and kubectl.

```sh
# 1. Install the CRDs
kubectl apply -f config/crd/bases/

# 2. Run the manager locally (keep it running)
go run ./cmd/main.go --kubeconfig <path to your kubeconfig>

# 3. Select one node and apply the sample policy
kubectl label node <node> oversell=true
kubectl apply -f config/samples/oversell_v1_oversellpolicy.yaml
kubectl get oversellpolicy oversellpolicy-sample
kubectl get node <node> -o jsonpath='{.status.allocatable}{"\n"}'
```

The last command shows `oversell.example.com/cpu` and `oversell.example.com/memory` next to the node's own resources.

To deploy the manager into the cluster instead:

```sh
make docker-build docker-push IMG=<registry>/gpu-ops-operators:latest
make deploy IMG=<registry>/gpu-ops-operators:latest
```

## Test without GPUs

The operators do not need a GPU. They only read the extended resource `nvidia.com/gpu` from the Node status. On kind, patch the resource into the node status and remove the taint from the control-plane node:

```sh
for n in $(kubectl get nodes -o name); do
  kubectl patch $n --subresource=status --type merge \
    -p '{"status":{"capacity":{"nvidia.com/gpu":"4"},"allocatable":{"nvidia.com/gpu":"4"}}}'
done
kubectl label nodes --all gpu=true --overwrite
kubectl taint node <control-plane node> node-role.kubernetes.io/control-plane:NoSchedule-
kubectl apply -f config/samples/defrag_v1_gpudefragpolicy.yaml
kubectl get gpudefragpolicy gpudefragpolicy-sample
```

The sample policy runs with `dryRun: true`, so it only reports what it would do. Create a few pods that request `nvidia.com/gpu`, then compare the `status` of the policy with the output of `kubectl get pods -o wide`.

Unit tests use fake clients and need no cluster:

```sh
go test ./api/... ./internal/...
```

## Not tested

- Real GPUs and DRA drivers. The operators treat `nvidia.com/gpu` as an integer extended resource.
- Workload Aware Scheduling (PodGroup), which is alpha in v1.36.
