# 第 0 章：课程版本、v1.36 的版本锁定与本机环境

## 0.1 版本锁定

课程录制于 2022 年。下表是课程使用的版本和本教程使用的版本，本教程的版本都与 Kubernetes v1.36 对应：

| 组件 | 课程 | 本教程 | 说明 |
|---|---|---|---|
| Kubernetes | v1.23.3 | v1.36（镜像 `kindest/node:v1.36.4`） | |
| client-go、api、apimachinery | v0.23.3 | v0.36.7 | 与 1.36 一一对应。kubebuilder 生成的两个工程（`shell-operator`、`gpu-ops-operators`）里解析出来的是 v0.36.0，同属 1.36 的补丁版本 |
| code-generator | v0.23.3 | v0.36.7 | 与 client-go 保持同一个版本 |
| controller-tools（controller-gen） | v0.8.0 | v0.21.0 | kubebuilder v4.15 的 Makefile 指定的版本 |
| kubebuilder | v3 | v4.15.0 | 从这一版开始声明支持 1.36 |
| controller-runtime | v0.11 | v0.24.1 | 对应 1.36（v0.25 对应 1.37） |
| kustomize | 跟随 kubebuilder | v5.8.1 | Makefile 指定的版本 |
| Go | 1.17 | 1.26 | `go.mod` 里写的是 `go 1.26.0` |

## 0.2 本机环境

- Go 在 Windows 上（1.25.0，`GOTOOLCHAIN=auto`，遇到要求 `go 1.26` 的工程会自动下载对应的工具链）。kind v0.33.0、kubectl v1.37.0 和 Docker 在 WSL（Ubuntu-24.04）里；WSL 里没有 Go 和 make。
- WSL 使用 mirrored 网络模式，kind 的 API Server 地址 `127.0.0.1:<端口>` 在 Windows 上可以直接访问，所以 Go 程序可以在 Windows 上运行并连接 kind 集群。
- **WSL 里 kubectl 的默认 context 指向一个远程集群（`hk-devops-k8s`）**。所有 kubectl 命令都必须带 `--kubeconfig` 或 `--context`。新建 kind 集群时使用 `--kubeconfig <单独的文件>`，不修改默认配置。
- WSL 在一段时间没有客户端连接后会自动关机，关机后集群的 API Server 地址就无法访问。需要在 Windows 上长时间运行连接集群的程序时，另开一个窗口执行 `wsl -d Ubuntu-24.04 -u root -- sleep 3600` 让它保持运行。
- 这台机器访问 GitHub 时 HTTPS 不通，SSH 可以（`git@github.com:...`）；`api.github.com` 可以访问。

## 0.3 验证范围

| 已验证（本机 kind v1.36.4） | 没有验证 |
|---|---|
| 第 1 章的全部程序：四种客户端、五个不需要集群的演示、最小 Node Controller、ingress-manager 的五种情况 | |
| 第 2 章：Demo CRD 的校验、默认值、子资源、finalizer；code-generator v0.36.7 生成客户端并在集群上使用；空壳 Operator 在集群外运行和部署到集群内部；`MutatingAdmissionPolicy` 实际生效 | Webhook 的运行（需要安装 cert-manager） |
| 两个 Operator：编译、`go vet`、单元测试、CRD 与 RBAC 生成、端到端（超卖、碎片率的计算、演练模式、驱逐、解除封锁、删除后的清理） | 启用 Workload Aware Scheduling 等默认关闭的特性门控 |
| | 真实 GPU、DRA 驱动 |
| | Operator-SDK（只介绍了它和 kubebuilder 的关系） |

已验证的完整代码在 `D:\k8s-operator-lab\_reference\`。

文档里的「实际输出」是在名为 `op-check` 或 `op-verify` 的 kind v1.36.4 验证集群上录制的，所以输出中的节点名以 `op-check-` 或 `op-verify-` 开头。按第 5 章的带教步骤自己创建的集群名为 `gpu-ops`，节点名会以 `gpu-ops-` 开头，其余内容相同。文档命令里的 kubeconfig 文件统一写成 `D:\k8s-operator-lab\kubeconfig-gpu-ops`（WSL 里是 `/root/.kube/config.gpu-ops`），它是第 5 章第 1 步创建集群时生成的文件。

## 0.4 课程代码在 v1.36 上需要修改的地方

按照在课程中出现的顺序排列，每一项都在本教程对应的位置给出了完整的写法。

| 课程里的写法（v0.23 / kubebuilder v3） | v1.36 上的写法 | 位置 |
|---|---|---|
| Informer 内部使用 DeltaFIFO | 默认使用 RealFIFO，不按对象聚合事件 | 1.4、1.6 |
| Reflector 先 List 再 Watch | 优先使用 watch-list，不支持时才退回 List 加 Watch | 1.3 |
| `k8s.io/client-go/util/wait` | 已删除，使用 `k8s.io/apimachinery/pkg/util/wait` | 1.8 |
| `wait.Until(f, period, stopCh)` | `wait.UntilWithContext(ctx, f, period)` | 1.9 |
| `workqueue.NewNamedRateLimitingQueue(DefaultControllerRateLimiter(), name)` | `workqueue.NewTypedRateLimitingQueueWithConfig(DefaultTypedControllerRateLimiter[string](), TypedRateLimitingQueueConfig[string]{Name: name})` | 1.9 |
| `workqueue.RateLimitingInterface` | `workqueue.TypedRateLimitingInterface[string]` | 1.9 |
| `k8s.io/apimachinery/pkg/equality` | 移到 `k8s.io/apimachinery/pkg/api/equality` | 第 4 章（使用 `reflect.DeepEqual` 代替） |
| `k8s.io/utils/sets` | 改名为 `k8s.io/utils/set`，`sets.String` 改为 `sets.Set[string]` | 1.5 |
| `Evict(ctx, eviction, opts)` | `Evict(ctx, eviction)` | 4.6 |
| client-go 的特性门控 | 只能通过环境变量 `KUBE_FEATURE_<名称>` 修改；`InOrderInformers` 已锁定，不能修改 | 1.3 |
| `generate-groups.sh` | 已删除，改为使用 `kube_codegen.sh` 里的函数 | 2.2 |
| 工程根目录下的 `main.go` 和 `controllers/` | `cmd/main.go` 和 `internal/controller/<组>/` | 2.5 |
| `api/v1beta1/` | `api/<组>/<版本>/` | 2.5 |
| `controller-gen crd paths=./... output:crd:dir=...` | `controller-gen crd paths=<模块路径>/... output:crd:artifacts:config=config/crd/bases` | 2.3 |
| CRD 字段使用 `float64` | controller-gen v0.21 报错，改用整数 | 2.3 |
| `ctrl.Options` 里的 `MetricsBindAddress`、`Port` | `Metrics: metricsserver.Options{...}`、`WebhookServer: webhook.NewServer(...)` | 2.6 |
| `webhook.Defaulter` 的 `Default()`，`webhook.Validator` 的 `ValidateCreate() error` 等 | `admission.Defaulter[T]`、`admission.Validator[T]`，方法都带有 `ctx` 参数，`Validator` 的方法还返回警告信息 | 2.7 |
| Dockerfile 的最终镜像 `gcr.io/distroless/static:nonroot` | 这台机器访问不了 gcr.io，换成 `alpine` | 2.5 |

## 0.5 在 Windows 上运行代码生成工具时的注意事项

这些问题只在 Windows 的 Git Bash 里出现，在 Linux 或 macOS 上不存在：

| 现象 | 处理办法 |
|---|---|
| `kubebuilder` 打印 `host not supported: windows` | 不影响使用，可以忽略 |
| `kubebuilder create api` 最后报 `exec: "make": executable file not found` | 文件已经生成，手动执行两条 `controller-gen` 命令 |
| `controller-gen` 使用 `paths="./..."` 时报 `no Go files in <目录>` | 改成 `paths="<模块路径>/..."`；输出路径里不能带盘符 |
| code-generator 报 `missing go.sum entry` | 生成之前先执行 `go mod tidy` |
| code-generator 报找不到 `hack/boilerplate.go.txt` | v0.36.7 的 code-generator 仓库里没有这个文件，用 `--boilerplate` 指定自己的文件头 |
| `informer-gen` 报 `illegal character U+005C '\'` | 它把 3 个文件的 `package` 声明写成了带反斜杠的路径，把这 3 行改回来即可。2.2 节的脚本已经处理 |
| 调用 `wsl.exe` 时参数里的 `/mnt/c/...` 被改写成 `C:/Program Files/Git/mnt/c/...` | 在命令前面加上 `MSYS_NO_PATHCONV=1`，或者把命令写进脚本文件再执行 |
