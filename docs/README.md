# Kubernetes Operator 教程（v1.36）

按照 B 站课程《2022年最新k8s编程operator篇》（<https://www.bilibili.com/video/BV1Gb4y177WE/>）的集数顺序编写，参考了课程的代码仓库 <https://github.com/baidingtech/operator-lesson-demo>，并把其中的示例全部改写为 Kubernetes v1.36、client-go v0.36.7、controller-runtime v0.24.1、kubebuilder v4.15.0 的版本。所有示例都在本机的 kind v1.36.4 集群上运行过。

## 文档

| 文件 | 内容 | 对应教程分集 |
|---|---|---|
| [00-overview.md](00-overview.md) | 课程版本与 v1.36 的差异、本机环境、验证范围 | |
| [01-client-go.md](01-client-go.md) | RESTClient、Reflector、resync、DeltaFIFO、Indexer、SharedInformer、WorkQueue；九个可以直接运行的程序；课程项目 ingress-manager 的 v0.36 版本 | 02–11 |
| [02-kubebuilder.md](02-kubebuilder.md) | CRD、code-generator、controller-tools、api 与 apimachinery、kubebuilder 脚手架、controller-runtime（Manager、Controller、Cache、Client）、Webhook、Operator-SDK | 12–25 |
| [03-oversell.md](03-oversell.md) | 项目一 Oversell Operator：CRD、Reconcile、RBAC、与 kubelet 冲突的避免办法、安全警告 | 16、19–21、23 |
| [04-gpu-defrag.md](04-gpu-defrag.md) | 项目二 GPU Defragmenter：CRD、索引、碎片率与规划算法、Eviction API、没有 GPU 时的测试方法 | 07、20、21、23 |
| [05-github-and-mentoring.md](05-github-and-mentoring.md) | 仓库结构、README 模板、提交节奏，以及分步带教的步骤 | |

每一节的写法相同：先用图讲原理，再给出完整的代码，最后是运行命令和实际输出。第 1、2 章的结尾有自测题和答案。

## 参考代码

都在 `D:\k8s-operator-lab\_reference\` 下，文档里的代码就是从这里原样引用的。

| 目录 | 内容 | 需要集群吗 |
|---|---|---|
| `nodewatcher\` | 第 1 章的全部程序，一个 Go 模块：`fakeserver`（演示用的假服务器）、`basics`（四种客户端）、`reflector`、`resync`、`deltas`、`indexer`、`shared`、`workqueue`、根目录的 `main.go`（最小 Node Controller）、`ingressmanager`（课程项目） | 前九个程序中只有 `basics` 和根目录的 `main.go` 需要 |
| `shell-operator\` | 第 2 章的空壳 Operator（kubebuilder v4.15.0 生成的工程，带一个最简单的 Reconcile） | 集群外运行需要；可以部署进集群 |
| `crd-demo\` | 第 12 集的 Demo CRD、自定义资源，以及 `MutatingAdmissionPolicy` 的示例 | 需要 |
| `code-generator-demo\` | 第 13 集的 Foo 资源和用 code-generator v0.36.7 生成的客户端 | 需要 |
| `apimachinery-demo\` | 第 15 集的 Scheme、RESTMapper、编码演示 | 不需要 |
| `gpu-ops-operators\` | 两个 Operator 的完整工程 | 需要 |

## v1.36 的变化在教程中的位置

下表的状态都在 kind v1.36.4 上查看过（`kubectl get --raw /metrics` 里的 `kubernetes_feature_enabled`，以及 `kubectl api-resources`）。

| 特性 | 在 v1.36 中的状态 | 位置 |
|---|---|---|
| Informer 内部的队列改为 RealFIFO（`InOrderInformers` GA 并锁定，`AtomicFIFO`、`UnlockWhileProcessingFIFO` 默认开启） | client-go v0.36 的默认行为 | 1.4、1.6 |
| Reflector 优先使用 watch-list 取得全量数据（`WatchListClient` 默认开启） | 同上 | 1.3 |
| 缓存记录它见过的最新 resourceVersion | 同上 | 1.10、3.2 |
| `MutatingAdmissionPolicy` | GA，`admissionregistration.k8s.io/v1`，默认开启 | 2.7、3.2 |
| DRA：`DRAExtendedResource`、`DRAPartitionableDevices`、`DRADeviceTaints` | 默认开启 | 3.2 |
| DRA：`DRANodeAllocatableResources` | alpha，默认关闭 | 3.2 |
| Workload Aware Scheduling（PodGroup）：`GenericWorkload`、`GangScheduling`、`WorkloadAwarePreemption` | alpha，默认关闭 | 4.3 |
| Sharded List and Watch（`ListOptions.shardSelector`） | alpha，默认关闭 | 1.3 |

## 带着做

文档读完之后，按照 [05-github-and-mentoring.md](05-github-and-mentoring.md) 第 5.4 节的步骤动手，每次只做一步，确认完成之后再进行下一步。
