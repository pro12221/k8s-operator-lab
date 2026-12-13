# 第 5 章：整理仓库推到 GitHub，以及分步带教

教程的第 22、24 集（Webhook）和第 25 集（Operator-SDK）不在这两个项目的范围内。Webhook 对 Node status 的风险见 3.2 节；Operator-SDK 创建的 Go 项目本质上也是一个 kubebuilder 工程，见 2.8 节。

本章分两部分。5.1 到 5.3 说明最终的成果在 GitHub 上应该是什么样子；5.4 是动手的顺序，每次只做一步。

## 5.1 monorepo 目录结构

两个 Operator 放在同一个仓库里：一个 Go 模块，一个 Manager 进程，两个 API 组，两个 Controller。

```
gpu-ops-operators/
 |-- cmd/
 |   `-- main.go                           Manager 入口：创建 Manager，把两个 Controller 注册进去
 |-- api/                                  自定义资源的类型定义，每个 API 组一个目录
 |   |-- oversell/v1/
 |   |   |-- oversellpolicy_types.go       OversellPolicy 的字段和校验标记
 |   |   |-- groupversion_info.go          API 组名和版本
 |   |   `-- zz_generated.deepcopy.go      controller-gen 生成，不要手动修改
 |   `-- defrag/v1/                        同样的三个文件，类型是 GPUDefragPolicy
 |-- internal/controller/                  调谐逻辑，目录与 api/ 一一对应
 |   |-- oversell/
 |   |   |-- oversellpolicy_controller.go      Reconcile：计算超卖量，修补 Node 的 status
 |   |   `-- oversellpolicy_controller_test.go  单元测试（fake client，不需要集群）
 |   `-- defrag/
 |       |-- gpudefragpolicy_controller.go      Reconcile：cordon、驱逐、解除封锁、写 status
 |       |-- plan.go                            规划算法，纯函数，不访问 API
 |       |-- eviction.go                        Eviction 的接口和实现
 |       |-- gpudefragpolicy_controller_test.go
 |       `-- plan_test.go
 |-- config/                               部署清单（kustomize）
 |   |-- crd/bases/                        两个 CRD
 |   |-- rbac/role.yaml                    Manager 的权限，由代码里的 RBAC 标记生成
 |   |-- manager/                          Manager 的 Deployment
 |   |-- samples/                          两个示例自定义资源
 |   `-- default/                          kubectl apply -k config/default 一次部署全部资源
 |-- test/e2e/                             脚手架生成的端到端测试框架，本教程没有运行过
 |-- hack/boilerplate.go.txt               生成代码时使用的文件头
 |-- Makefile                              make manifests、make generate、make deploy 等
 |-- PROJECT                               kubebuilder 的工程配置，multigroup: true
 |-- Dockerfile                            构建镜像
 `-- README.md
```

| 目录 | 放什么 | 不放什么 |
|---|---|---|
| `api/<组>/<版本>/` | 类型的定义（`*_types.go`）、注册代码、生成的 deepcopy | 调谐逻辑 |
| `internal/controller/<组>/` | Reconcile、只被它使用的辅助函数、单元测试 | 与 Kubernetes 无关的通用代码 |
| `config/` | 由 `controller-gen` 生成或供 kustomize 使用的清单 | 手写的 Go 代码 |
| `test/e2e/` | 需要构建镜像并部署到 kind 的测试 | 不需要集群的单元测试，它们和被测试的代码放在同一个包里 |

**两个 Operator 的协同关系**

| | Oversell Operator | GPU Defragmenter |
|---|---|---|
| 关心的资源 | 节点的 CPU 和内存余量 | 节点上的 GPU 分布 |
| 读取 | `Node.status.allocatable` 的 cpu、memory | `Node.status.allocatable["nvidia.com/gpu"]`，以及节点上的 Pod |
| 写入 | `Node.status.capacity`、`Node.status.allocatable` 里的扩展资源；注解 `oversell.example.com/*` | `Node.spec.unschedulable`；注解 `defrag.example.com/drain`；调用 Eviction API |
| 何时动作 | 节点与 Policy 期望的状态不一致时 | 节点碎片化，并且它的 GPU Pod 都能被挪走时 |

两者修改的是 Node 的不同字段，可以同时管理同一个节点：给节点同时打上 `oversell=true` 和 `gpu=true` 标签，再分别创建两个 Policy 即可。

## 5.2 README

README 按读者关心的顺序回答五个问题：这是什么（开头的表格）；它是怎么工作的（架构图和一小节说明）；怎么运行（Quick start）；没有 GPU 怎么测试（Test without GPUs）；哪些情况没有验证过（Not tested）。最后一条要如实写，它决定了别人能不能放心使用。

下面是 `_reference\gpu-ops-operators\README.md` 的完整内容，可以直接作为第 6 步的模板：

````markdown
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
````

写 README 时注意三点：

1. 每条命令都在本机实际执行过。其中的 `go run ./cmd/main.go --kubeconfig ...`、安装 CRD、两个示例、模拟 GPU 的命令，都是在 kind v1.36.4 上验证的。只有 `make docker-build` 和 `make deploy` 这两条是 kubebuilder 的标准用法，在这台机器上没有运行过（本机没有 `make`）；在集群内部署的实际做法见 2.5 节。
2. 不把 kubeconfig、集群地址这类信息写进仓库。
3. 「Not tested」一节写明真实 GPU 和 Workload Aware Scheduling 没有验证，避免别人误以为已经在生产环境使用过。

## 5.3 提交节奏

在第 2 步创建工程之后执行 `git init`，之后每完成一步就提交一次。一个步骤对应一到两个提交，提交信息写清楚做了什么：

| 带教步骤 | 提交信息 |
|---|---|
| 2. Kubebuilder 空壳 | `chore: scaffold multigroup kubebuilder project`，然后 `feat(oversell): add OversellPolicy CRD and a minimal reconciler` |
| 3. Oversell | `feat(oversell): advertise oversold resources on nodes` |
| 4. GPU 的 Indexer 和碎片计算 | `feat(defrag): add GPUDefragPolicy CRD`，然后 `feat(defrag): plan defragmentation from the pod index` |
| 5. Eviction 驱逐 | `feat(defrag): cordon and evict to drain fragmented nodes` |
| 6. 整理仓库 | `test: cover planners and reconcilers with fake clients`，然后 `docs: describe both operators` |

这台机器访问 GitHub 时 HTTPS 不通，SSH 可以，所以远程地址使用 SSH。在第 6 步执行：

```powershell
cd <你的工程目录>
git init
git branch -M main
git add -A
git commit -m "docs: describe both operators"
gh repo create pro12221/gpu-ops-operators --private --source=. --remote=origin
git remote set-url origin git@github.com:pro12221/gpu-ops-operators.git
git push -u origin main
```

`git branch -M main` 是必须的：这台机器的 git 没有配置默认分支名，`git init` 建立的分支叫 `master`。仓库先设为私有，检查过 README 和代码里没有敏感信息之后，再用 `gh repo edit pro12221/gpu-ops-operators --visibility public --accept-visibility-change-consequences` 改成公开。仓库名和模块路径是暂定的，第 2 步执行 `kubebuilder init` 时可以换成别的名字。

## 5.4 带教顺序

一共六步，第 1 步分成两半：

| 步骤 | 做什么 | 需要集群吗 | 参考答案 | 对应章节 |
|---|---|---|---|---|
| 1a | 运行演示程序，并做五个小改动 | 不需要 | `_reference\nodewatcher` 下的 `fakeserver`（假的服务器本身）、`reflector`、`resync`、`deltas`、`indexer`、`shared`、`workqueue` | 1.3 到 1.7 |
| 1b | 创建 kind 集群，自己写出最小 Node Watcher | 需要 | `_reference\nodewatcher\main.go` | 1.2、1.8 |
| 2 | Kubebuilder 空壳 Operator | 需要 | `_reference\shell-operator` | 2.5、2.6 |
| 3 | Oversell 的 CRD 和幂等 Patch | 需要 | `_reference\gpu-ops-operators\api\oversell`、`internal\controller\oversell` | 第 3 章 |
| 4 | GPU 的 Indexer 和碎片计算 | 需要 | `api\defrag`、`internal\controller\defrag\plan.go` | 4.3 到 4.5 |
| 5 | Eviction 驱逐 | 需要 | `internal\controller\defrag\eviction.go` 和 Reconcile | 4.6、4.7 |
| 6 | 整理仓库推 GitHub | 不需要 | 本章 5.1 到 5.3 | |

每次只做一步。做完之后把输出贴过来，我确认之后再进行下一步。报错时贴出完整的错误信息，从第一条 `ERROR` 或 `error` 开始，不要只贴最后一行。

### 第 1 步 a：运行五个演示程序（不需要集群）

这一步分两部分。先运行 `fakeserver`，看清楚演示用的假服务器是怎么工作的（讲解在 1.3 节代码部分的开头）。再运行其余六个程序，亲眼看到 1.3 到 1.7 节讲的五个机制：Reflector 如何取得全量数据、resync 为什么要让控制器定期重新检查，队列如何存放事件，索引为什么快，多个处理器如何共用一个缓存，WorkQueue 如何退避和限速。

**1. 依次运行**

```powershell
cd D:\k8s-operator-lab\_reference\nodewatcher
go run ./fakeserver           # 假的服务器本身，后面的演示都靠它
go run ./reflector
go run ./reflector -watchlist
go run ./resync
go run ./deltas
go run ./indexer
go run ./shared
go run ./workqueue
```

第一次运行需要编译，之后每次几秒钟。`reflector` 运行 7 秒左右，`resync` 5 秒左右，`deltas` 和 `shared` 2 秒左右，其余不到 2 秒，都会自己结束。

**如何判断成功**：八个命令都正常结束，输出与文档中对应小节的「实际输出」一致，编号 ①、②、③ 也一样。只有一处例外：`indexer` 第 ④ 部分是计时结果，每次运行的数值都不同，全量遍历所用的时间是索引查询的十几倍到三十几倍，都算正常。

**2. 做五个小改动**

每个改动都先写出预测，再运行验证。改动都在各自的 `main.go` 里，用编辑器打开 `D:\k8s-operator-lab\_reference\nodewatcher\<程序名>\main.go`。

| 程序 | 改动 | 预测的结果 | 验证的原理 |
|---|---|---|---|
| `reflector` | 不改代码。比较带 `-watchlist` 和不带时的输出 ⑤ | 带 `-watchlist` 时 List 被调用 0 次，第一次 Watch 的参数是 `sendInitialEvents=true` | 1.3 节：v1.36 优先用 watch-list 取得全量数据 |
| `deltas` | 第 48 行，在 Replace 的列表里增加 `node("node-a", "42")` | ⑦ 中 node-a 收到的不再是带墓碑的 Deleted，而是 `[Replaced rv=42]`；⑧ 中剩下的 key 变成 3 个 | 1.4 节：Replace 比较新旧数据，为新列表里的每个对象生成 Replaced 事件 |
| `indexer` | 第 61、62 行，把删除 gpu-03 改为删除 gpu-01（`indexer.Delete(node("gpu-01", true))`） | ③ 之后 `True` 那一行消失，`items` 里只剩 gpu-02 和 gpu-03 | 1.5 节：删除对象时索引一起更新，空集合不保留 |
| `shared` | 把第 39 行（注册控制器 C）剪切到第 26 行，也就是 Informer 启动之前 | 控制器 C 的三条 Add 出现在程序最前面，与控制器 A 的交错在一起；「>>> 控制器 C 在 Informer 启动之后才注册」这一行之后不再出现一整段 C 的 Add | 1.6 节：迟到的处理器会补收缓存里已有的对象，所以两种写法都不丢事件 |
| `workqueue` | 第 39 行的 `round <= 7` 和第 44 行的 `round < 7` 都改成 10 | 第 8、9、10 次处理之前的等待约为 320 毫秒、640 毫秒、1.28 秒，每次是上一次的 2 倍 | 1.7 节：指数退避 |

这五个改动我都运行过，结果与预测一致。改完之后不需要恢复，这些文件只用于观察。

**这一步需要贴给我的内容**：五个改动各自变化的那几行输出。如果与预测不一致，把实际输出和你的分析一起贴过来。

### 第 1 步 b：最小 Node Watcher

这一步要自己创建一个 v1.36 集群，并照着 1.8 节写出第一个控制器。它只读取数据，不向集群写入任何内容。

**这一步在整体架构中的位置**

```
 API Server
    │  ① List + Watch（v1.36 默认先尝试 watch-list）
    ▼
 nodewatcher.exe（在 Windows 上运行）
    Reflector ──▶ 队列 ──▶ Indexer（本地缓存，带有 "ready" 索引）
                                      │
                                      ▼ ② 节点有变化时，EventHandler 把节点名放进 WorkQueue
                                 WorkQueue ──▶ ③ worker 取出节点名 ──▶ reconcile
                                                                        │
                                                                        ▼
                                                          ④ 只从缓存读取，打印 allocatable
```

**1. 在 WSL 里创建 v1.36 集群**

```bash
# 调大 inotify 上限并持久化。不这样做，新建的 kind 节点会报 Too many open files 而起不来。
sysctl -w fs.inotify.max_user_instances=8192
echo 'fs.inotify.max_user_instances=8192' > /etc/sysctl.d/99-inotify.conf

cat > /root/kind-gpu-ops.yaml <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
name: gpu-ops
nodes:
- role: control-plane
- role: worker
EOF

kind create cluster --config /root/kind-gpu-ops.yaml \
  --image kindest/node:v1.36.4@sha256:099e049362a1526b2db71494e1947aae99bd16290d7c895f2b7ea312e3cbfaed \
  --kubeconfig /root/.kube/config.gpu-ops --wait 180s

kubectl --kubeconfig /root/.kube/config.gpu-ops get nodes
```

这里用了独立的 kubeconfig 文件，原来的 `~/.kube/config` 和默认 context 不会受到影响。

**2. 把 kubeconfig 复制到 Windows**（PowerShell）

```powershell
New-Item -ItemType Directory -Force D:\k8s-operator-lab | Out-Null
Copy-Item \\wsl.localhost\Ubuntu-24.04\root\.kube\config.gpu-ops D:\k8s-operator-lab\kubeconfig-gpu-ops
```

**3. 在 Windows 上创建并运行程序**（PowerShell）

```powershell
mkdir D:\k8s-operator-lab\01-nodewatcher
cd D:\k8s-operator-lab\01-nodewatcher
go mod init nodewatcher
go get k8s.io/client-go@v0.36.7
```

先新建 `basics\main.go`，内容照着 1.2 节的代码自己输入。然后运行：

```powershell
go mod tidy
go run ./basics -kubeconfig D:\k8s-operator-lab\kubeconfig-gpu-ops
```

应看到四种客户端各自取到同一个节点，以及持续的 Watch 事件（对照 1.2 节的输出），看完按 Ctrl+C 结束。保持它运行，在 WSL 里执行 `kubectl --kubeconfig /root/.kube/config.gpu-ops label node gpu-ops-worker demo=1`，Windows 这边会多出一条 `Watch: MODIFIED`。

再新建 `main.go`，照着 1.8 节的代码输入，输入时对照注释里的【①】到【⑧】，确认每一处对应上图中的哪一步。然后：

```powershell
go mod tidy
go build
.\nodewatcher.exe -kubeconfig D:\k8s-operator-lab\kubeconfig-gpu-ops
```

**如何判断成功**：输出类似下面的内容，每个节点一行。

```
>>> Node 缓存已同步，开始监听变化（Ctrl+C 退出）
== Node gpu-ops-control-plane   Ready=True    cpu=4   memory=...   pods=110   resourceVersion=...
   [缓存最新 resourceVersion=...]
   [索引 ready=True] 共 2 个: [gpu-ops-control-plane gpu-ops-worker]
== Node gpu-ops-worker          Ready=True    ...
```

再做两个检查：

1. 在 WSL 里执行 `kubectl --kubeconfig /root/.kube/config.gpu-ops label node gpu-ops-worker test=1`，Windows 这边应立刻多打印一行 worker 的信息。对应图中的 ②③。
2. 不做任何操作，等待 30 秒左右，全部节点会被再打印一遍，`resourceVersion` 没有变化。这是 resync 周期在起作用，对应 1.3 节的 Sync 事件。在等待期间，单个节点也可能因为 kubelet 更新了 Node 的 status 而被打印，这是另一回事。

**常见错误与排查**

| 现象 | 原因与处理 |
|---|---|
| `k8s.io/client-go/util/wait` 报 `does not contain package` | 这个包在 v0.36 已被删除，改用 `k8s.io/apimachinery/pkg/util/wait`，并用 `wait.UntilWithContext` |
| `go get` 之后 Go 下载了 1.26 工具链 | 正常。client-go v0.36.7 要求 `go 1.26`，`GOTOOLCHAIN=auto` 会自动下载，只需等待 |
| `connect: connection refused` 或 `i/o timeout` | kubeconfig 里的 `server:` 地址连不上。WSL 在没有客户端连接一段时间后会自动关机，集群的地址也就无法访问。在另一个窗口执行 `wsl -d Ubuntu-24.04 -u root -- sleep 3600` 让它保持运行，并确认集群还在（`kind get clusters`） |
| `kind create cluster` 报 `could not find a log line that matches "Reached target ..."` | 节点里的 systemd 没有启动成功。先执行第 1 步开头的两条 inotify 命令再重试 |
| 卡在 `Starting control-plane` 之后超时 | 这台机器是 4 核，原来的 4 节点集群同时在运行。等它稳定后重试；如果仍然不行，可以暂时删除原来的集群（`kind delete cluster --name kind`），做完练习再重建 |
| `kubectl get nodes` 显示的是别的集群 | 没有带 `--kubeconfig`，用到了默认的远程 context |
| 程序启动后一直没有输出 | `WaitForCacheSync` 还没有完成，通常是在等节点 Ready。在 WSL 里用 `kubectl --kubeconfig /root/.kube/config.gpu-ops get nodes` 确认两个节点都是 `Ready` |

**这一步需要贴给我的内容**：`basics` 的输出，`nodewatcher.exe` 启动后的输出，打标签之后新增的那一行，以及你对下面这个问题的回答：resync 到来时，Indexer 里的对象没有变化，为什么还会把节点再打印一遍？（答案在 1.3 节的 Sync 事件和 1.8 节验证部分的说明里。）

### 第 2 步到第 6 步

每一步开始时，我会给出具体的任务和判断标准。下面是概要：

| 步骤 | 任务 |
|---|---|
| 2. Kubebuilder 空壳 Operator | 用 kubebuilder v4.15.0 新建工程，给 `OversellPolicy` 写类型定义和一个只统计匹配节点数的 Reconcile，在集群外运行。命令和代码在 2.5、2.6 节 |
| 3. Oversell 的 CRD 和幂等 Patch | 给 `OversellPolicy` 增加超卖比例，在 Reconcile 里计算并修补 Node 的 status。先在一个节点上验证，再验证重复执行不会重复发送请求 |
| 4. GPU 的 Indexer 和碎片计算 | 新建 `defrag` API 组，注册 `spec.nodeName` 的字段索引，实现规划算法（纯函数）和它的单元测试 |
| 5. Eviction 驱逐 | 实现 cordon、Eviction 和解除封锁，先在 `dryRun` 下验证计划，再打开驱逐，在 kind 上模拟 GPU 跑通 4.9 节的三个阶段 |
| 6. 整理仓库推 GitHub | 补充单元测试，按 5.2 节写 README，按 5.3 节提交并推送 |

从第 2 步转到第 3 步时要注意：`shell-operator` 和第 3 步的工程定义了同名的 CRD，不能装在同一个集群里，处理办法见 3.5 节。
