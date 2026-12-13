# 第 1 章：client-go 底层机制（对应教程第 02–11 集）

本章按课程的集数顺序展开。每一节先讲原理（图 + 文字），再给可以运行的代码和实际输出。

| 集 | 讲义标题 | 课程仓库里的示例 | 本章小节 |
|---|---|---|---|
| 02 | client-go 架构 | 讲义里的架构图 | 1.1 |
| 03、04 | RESTClient 原理 | `04/main.go` | 1.2 |
| 05 | Reflector 原理 | 无代码 | 1.3 |
| 06 | DeltaFIFO 原理 | 无代码 | 1.4 |
| 07 | Indexer 及 Cache 原理 | 无代码 | 1.5 |
| 08 | SharedInformer 原理 | `08/main.go` | 1.6 |
| 09 | WorkQueue 原理 | 无代码 | 1.7 |
| 10、11 | client-go 项目实战 | `11/`（ingress-manager） | 1.9 |

课程仓库是 <https://github.com/baidingtech/operator-lesson-demo>，它使用的版本是 2022 年的 Kubernetes v1.23.3、client-go v0.23.3。本章所有代码都按 **client-go v0.36.7** 改写，并且区分了两种写法：

- **经典模型**：课程讲的内容，也就是 DeltaFIFO 加 List+Watch。它仍然是理解 Informer 的基础，也是面试时要求的答案。
- **v1.36 的默认行为**：client-go v0.36 的 Informer 在内部换了一部分实现。本章在对应的小节里同时讲清楚两者，一共三处不同：

| 不同点 | 课程讲的经典模型 | client-go v0.36 的默认行为 | 详见 |
|---|---|---|---|
| Informer 内部的队列 | DeltaFIFO，按对象聚合事件 | RealFIFO，每个事件单独排队 | 1.4 |
| 启动时取得全量数据的方式 | 先 List，再 Watch | 优先用一条 watch 流取得全量数据（watch-list），不支持时退回 List+Watch | 1.3 |
| 缓存是否记录 resourceVersion | 不记录 | 缓存记录它见过的最新 resourceVersion | 1.10 |

本章代码都在 `D:\k8s-operator-lab\_reference\nodewatcher\` 这一个 Go 模块里。其中 `basics`、`nodewatcher` 和 `ingressmanager` 需要连接集群，其余五个演示程序用内存里的假 API Server 驱动，不需要集群：

```powershell
cd D:\k8s-operator-lab\_reference\nodewatcher
go run ./deltas       # 1.4 DeltaFIFO 的聚合
go run ./indexer      # 1.5 Indexer 的索引
go run ./shared       # 1.6 多个控制器共用一个 Informer
go run ./workqueue    # 1.7 队列的去重和限速
go run ./reflector    # 1.3 Reflector 做了什么
```

## 1.1 全景：一个控制器由哪些零件组成（第 02 集）

### 原理

课程第 02 集把控制器的工作分成四个动作：**观察**（把资源变化的事件放进队列）、**分析**（比较当前状态和期望状态）、**执行**（驱动状态变化）、**更新**（把结果写回对象）。client-go 负责第一个动作，后三个由我们写的调谐函数完成。

下图是数据流的全貌。右边的编号在后面的每一节和每一份代码里都会用到。

```
API Server
   │
   │  ① List（全量数据）+ Watch（此后的增量事件）
   ▼
Reflector
   │
   │  ② 每个事件包装成一个 Delta：{类型, 对象}，放进队列
   ▼
队列  ◀── resync 也往这里放事件，见 1.3 节末尾
   │
   │  ③ Pop：取出事件（经典模型按对象一次取一列，v1.36 默认一次取一个）
   ▼
Informer ──── ④ 把对象写入 ────▶ Indexer（本地缓存，带索引）
   │
   │  ⑤ 回调 EventHandler：OnAdd / OnUpdate / OnDelete
   ▼
EventHandler（我们注册的函数）
   │
   │  ⑥ queue.Add(key)，只放对象的名字
   ▼
WorkQueue（去重、延迟、限速）
   │
   │  ⑦ worker：Get 取出 key，处理完调用 Done；失败则 AddRateLimited
   ▼
调谐函数（我们写的代码）
   │
   │  ⑧ 按 key 从 Indexer 取对象，比较状态；需要时通过 RESTClient 写 API Server
   └──────────────▶ 回到 API Server，变化又会被 ① 捕获
```

| 步骤 | 传递的数据 | 对应的 API | 源码位置（client-go v0.36.7） |
|---|---|---|---|
| ① | HTTP 响应：一份全量列表，以及之后的事件流 | `ListerWatcher` 的 `List`、`Watch` | `tools/cache/reflector.go` |
| ② | `Delta{Type, Object}` | `store.Add`、`store.Update`、`store.Delete` | `reflector.go` 的 `handleAnyWatch` |
| ③ | 一列事件（`Deltas`）或一个事件 | `Queue.Pop` | `delta_fifo.go`、`the_real_fifo.go` |
| ④ | 对象本身 | `Indexer.Add`、`Update`、`Delete` | `controller.go` 的 `processDeltas` |
| ⑤ | 新旧两个对象 | `OnAdd`、`OnUpdate`、`OnDelete` | `shared_informer.go` |
| ⑥ | key，格式是 `名字空间/名字` | `workqueue.Add(key)` | 我们自己的代码 |
| ⑦ | key | `Get`、`Done`、`AddRateLimited`、`Forget` | `util/workqueue/queue.go` |
| ⑧ | 读缓存不发网络请求；写操作是 HTTP 请求 | `Indexer.GetByKey`、`clientset` | 我们自己的代码 |

四点需要先记住，后面各节会展开：

1. **读和写走的是两条路。** ①到⑦ 全程只在本地内存里传递数据，只有第一次 List、断线重连和⑧里的写操作会访问 API Server。
2. **队列里放的是 key，不是对象。** 事件发生的时间和处理它的时间之间有间隔，对象可能已经又变了。所以调谐时总是按 key 重新从缓存取最新的对象。
3. **EventHandler 只负责入队。** 分析和执行都放在⑦之后的 worker 里。
4. **进入队列的事件有两个来源。** 一个是 ① 里 API Server 的变化，另一个是 resync：每隔一个周期，把缓存里的对象重新放回队列一次。两者在队列里汇合，之后走同一条路。resync 不访问 API Server。

## 1.2 RESTClient：所有客户端的底座（第 03、04 集）

### 原理

课程第 03、04 集介绍了四种客户端。它们的关系是：RESTClient 最底层，另外三种都建立在它之上。

```
rest.Config（API Server 地址、证书、QPS/Burst）
   │
   ├──▶ RESTClient       最基础。URL 的每一段都要自己指定，返回值需要自己解码
   │
   ├──▶ Clientset        内置资源的客户端集合。按 Go 类型解码，例如 *corev1.Node
   │
   ├──▶ DynamicClient    不依赖 Go 类型。用 GVR 描述资源，返回 map 类型的 Unstructured
   │
   └──▶ DiscoveryClient  查询集群有哪些 API 组、资源和版本
```

**RESTClient 的一次调用**

Clientset 里的一条带类型的方法，例如 `clientset.CoreV1().Nodes().Get(ctx, name, opts)`，内部是这样一条链（见 `gentype/type.go`）：

```go
c.client.Get().
	NamespaceIfScoped(c.namespace, c.namespace != "").
	Resource(c.resource).          // "nodes"
	Name(name).
	VersionedParams(&options, c.parameterCodec).
	Do(ctx).
	Into(result)
```

每个方法往请求上添加一段内容，对应最终的 HTTP 请求：

| 代码 | HTTP 请求里的内容 |
|---|---|
| `c.client.Get()` | 方法 `GET`，地址前缀 `/api/v1` |
| `NamespaceIfScoped(ns, ...)` | 路径里的 `/namespaces/{ns}`；Node 是集群级资源，这一段为空 |
| `Resource("nodes").Name(name)` | 路径 `/nodes/{name}` |
| `VersionedParams(&options, ...)` | 查询参数 |
| `Do(ctx)` | 发出请求，经过限流器 |
| `Into(result)` | 把响应体解码到 `result` |

**限流器**在 `rest.Config` 里配置。不设置时使用默认值 `QPS = 5`、`Burst = 10`（`rest/config.go` 的 `DefaultQPS`、`DefaultBurst`），由 `flowcontrol.NewTokenBucketRateLimiter` 实现。一个进程里所有请求共用这一个限流器。

**解码格式**：生成的客户端通过 `gentype.PrefersProtobuf` 声明优先使用 protobuf，服务端不支持时自动改用 JSON。

| 客户端 | 使用前需要知道什么 | 能操作什么 | 返回类型 | 典型用途 |
|---|---|---|---|---|
| RESTClient | API 路径、资源名、GroupVersion | 任意资源 | 自己指定解码目标 | 调试、课程第 14 集演示的 CRD 访问 |
| Clientset | 资源的 Go 类型 | 内置资源 | 强类型，例如 `*corev1.Node` | 操作内置资源，最常用 |
| DynamicClient | GVR（组、版本、资源名） | 任意资源，包括 CRD | `*unstructured.Unstructured` | 写不知道类型的通用工具 |
| DiscoveryClient | 无 | 只读的发现接口 | API 组、资源列表 | `kubectl api-resources` 这类功能 |

课程讲义里另外提到两个带缓存的 DiscoveryClient，它们把发现结果缓存在内存或磁盘里，避免每次查询都访问 API Server。下面的代码演示了内存缓存版本 `memory.NewMemCacheClient`。

**List 和 Watch 对应的 HTTP 请求**（来自课程第 05 集讲义）：

```bash
# List：一次返回全量数据
curl -k https://127.0.0.1:6443/api/v1/nodes
# Watch：长连接，持续推送之后的变化
curl -k "https://127.0.0.1:6443/api/v1/nodes?watch=true"
```

### 代码

下面的程序依次使用四种客户端读取同一个 Node，然后用 Clientset 建立 Watch。各段注释里的编号对应上面的客户端关系图。

```go
// basics：课程第 04 集"RESTClient 原理"的四种客户端，按 client-go v0.36 改写。
// 不使用 Informer，直接调用 API Server。运行：go run ./basics -kubeconfig <kind 集群的 kubeconfig 文件>
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
)

func main() {
	var kubeconfig string
	if home := homedir.HomeDir(); home != "" {
		flag.StringVar(&kubeconfig, "kubeconfig", filepath.Join(home, ".kube", "config"), "kubeconfig 路径")
	} else {
		flag.StringVar(&kubeconfig, "kubeconfig", "", "kubeconfig 路径")
	}
	flag.Parse()

	// rest.Config 里是 API Server 地址、认证信息和限流参数，下面四种客户端都由它创建。
	base, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		fmt.Fprintln(os.Stderr, "读取 kubeconfig 失败:", err)
		os.Exit(1)
	}
	ctx := context.Background()

	// 先用 Clientset 查一个节点名，后面的演示都用它。
	clientset, err := kubernetes.NewForConfig(base)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 clientset 失败:", err)
		os.Exit(1)
	}
	nodes, err := clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil || len(nodes.Items) == 0 {
		fmt.Fprintln(os.Stderr, "List 节点失败:", err)
		os.Exit(1)
	}
	nodeName := nodes.Items[0].Name

	// ---------- 1. RESTClient：最基础的客户端，URL 的每一段都要自己拼 ----------
	// 请求的是 GET /api/v1/nodes/{name}，所以 GroupVersion 是核心组 v1，APIPath 是 /api。
	restConfig := rest.CopyConfig(base)
	restConfig.GroupVersion = &corev1.SchemeGroupVersion
	restConfig.NegotiatedSerializer = scheme.Codecs
	restConfig.APIPath = "/api"
	restClient, err := rest.RESTClientFor(restConfig)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 RESTClient 失败:", err)
		os.Exit(1)
	}
	var node corev1.Node
	if err := restClient.Get().Resource("nodes").Name(nodeName).Do(ctx).Into(&node); err != nil {
		fmt.Fprintln(os.Stderr, "RESTClient Get 失败:", err)
	} else {
		fmt.Printf("1. RESTClient      GET /api/v1/nodes/%s            cpu=%s\n", nodeName, node.Status.Allocatable.Cpu())
	}

	// ---------- 2. Clientset：内置资源的客户端集合，每种资源一个方法 ----------
	// clientset.CoreV1().Nodes().Get 内部拼出同样的 URL，并把响应解码成 *corev1.Node。
	typedNode, err := clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "Clientset Get 失败:", err)
	} else {
		fmt.Printf("2. Clientset       CoreV1().Nodes().Get(%q)       cpu=%s\n", nodeName, typedNode.Status.Allocatable.Cpu())
	}

	// ---------- 3. DynamicClient：不依赖 Go 类型，用 GVR 描述资源，可以操作任意资源（包括 CRD） ----------
	dynamicClient, err := dynamic.NewForConfig(base)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 dynamic client 失败:", err)
		os.Exit(1)
	}
	gvr := corev1.SchemeGroupVersion.WithResource("nodes")
	unstructuredNode, err := dynamicClient.Resource(gvr).Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "DynamicClient Get 失败:", err)
	} else {
		fmt.Printf("3. DynamicClient   Resource(nodes).Get(%q)  类型=%s\n", nodeName, unstructuredNode.GroupVersionKind())
	}

	// ---------- 4. DiscoveryClient：查询集群有哪些 API 组、资源和版本 ----------
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(base)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 discovery client 失败:", err)
		os.Exit(1)
	}
	version, err := discoveryClient.ServerVersion()
	if err != nil {
		fmt.Fprintln(os.Stderr, "查询版本失败:", err)
	} else {
		fmt.Printf("4. DiscoveryClient 集群版本 GitVersion=%s\n", version.GitVersion)
	}
	// 每次查询都要访问 API Server，所以通常在它外面再包一层缓存（内存或磁盘）。
	cached := memory.NewMemCacheClient(discoveryClient)
	groups, err := cached.ServerGroups()
	if err != nil {
		fmt.Fprintln(os.Stderr, "查询 API 组失败:", err)
	} else {
		names := make([]string, 0, len(groups.Groups))
		for _, g := range groups.Groups {
			if g.Name == "" {
				names = append(names, `""(核心组)`)
				continue
			}
			names = append(names, g.Name)
		}
		fmt.Printf("   (带内存缓存)     集群共有 %d 个 API 组：%s ...\n", len(names), strings.Join(names[:min(3, len(names))], "、"))
	}

	// ---------- 补充：Clientset 的 List 和 Watch ----------
	fmt.Printf(">>> List：集群里有 %d 个节点；Watch 已建立，修改任意节点即可看到事件（Ctrl+C 退出）\n", len(nodes.Items))
	watcher, err := clientset.CoreV1().Nodes().Watch(ctx, metav1.ListOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "Watch 失败:", err)
		os.Exit(1)
	}
	defer watcher.Stop()
	for event := range watcher.ResultChan() {
		// 出错时通道里传来的不是 Node，而是 metav1.Status，所以要做类型判断。
		if n, ok := event.Object.(*corev1.Node); ok {
			fmt.Printf("Watch: %-9s %-24s cpu=%s\n", event.Type, n.Name, n.Status.Allocatable.Cpu())
		} else {
			fmt.Printf("Watch: %-9s %+v\n", event.Type, event.Object)
		}
	}
}
```

| 图中的部分 | 代码位置 |
|---|---|
| `rest.Config` | `clientcmd.BuildConfigFromFlags` |
| RESTClient | 设置 `GroupVersion`、`NegotiatedSerializer`、`APIPath`，调用 `rest.RESTClientFor` |
| Clientset | `kubernetes.NewForConfig`、`CoreV1().Nodes().Get`、`List`、`Watch` |
| DynamicClient | `dynamic.NewForConfig`、`Resource(gvr).Get` |
| DiscoveryClient | `discovery.NewDiscoveryClientForConfig`、`ServerVersion`、带缓存的 `ServerGroups` |

### 验证

```powershell
go run ./basics -kubeconfig D:\k8s-operator-lab\kubeconfig-gpu-ops
```

在 kind v1.36.4 上的实际输出（Ctrl+C 退出）：

```
1. RESTClient      GET /api/v1/nodes/op-check-control-plane            cpu=4
2. Clientset       CoreV1().Nodes().Get("op-check-control-plane")       cpu=4
3. DynamicClient   Resource(nodes).Get("op-check-control-plane")  类型=/v1, Kind=Node
4. DiscoveryClient 集群版本 GitVersion=v1.36.4
   (带内存缓存)     集群共有 21 个 API 组：""(核心组)、apiregistration.k8s.io、apps ...
>>> List：集群里有 2 个节点；Watch 已建立，修改任意节点即可看到事件（Ctrl+C 退出）
Watch: ADDED     op-check-control-plane   cpu=4
Watch: ADDED     op-check-worker          cpu=4
Watch: MODIFIED  op-check-worker          cpu=4
```

- 前四行是四种客户端读取同一个节点得到的结果。
- Watch 建立后先收到两条 `ADDED`：从空 resourceVersion 开始的 Watch 会先推送当前存在的全部对象。
- 最后一条 `MODIFIED` 是在另一个终端执行 `kubectl label node op-check-worker demo=1` 产生的。

这个程序没有缓存，也没有重连：连接断开后事件就丢了。这两个问题由接下来的 Reflector 和 Informer 解决。

## 1.3 Reflector：把 API Server 的变化搬进队列（第 05 集）

### 原理

课程第 05 集给出了创建 Reflector 的方法：

```go
func NewReflector(lw ListerWatcher, expectedType interface{}, store Store, resyncPeriod time.Duration) *Reflector
```

| 参数 | 含义 |
|---|---|
| `lw` | 包含 `List` 和 `Watch` 两个方法的对象。Reflector 通过它访问 API Server |
| `expectedType` | 期望处理的资源类型，例如 `&corev1.Node{}` |
| `store` | 事件写入的地方，也就是 1.4 节的队列 |
| `resyncPeriod` | 多久做一次 resync：把缓存里的对象重新投递一遍，不访问 API Server；0 表示不做 |

v0.36 仍然保留这个函数，同时提供了带更多选项的 `cache.NewReflectorWithOptions`。

**Reflector 的工作过程**（经典模型：List + Watch）

```
启动
 │
 ▼
List
 │  返回全量对象，以及列表的 resourceVersion（记为 RV）
 │  把对象整体写入队列（类型 Replaced）
 ▼
Watch（从 RV 开始）
 │  Added     ──▶ store.Add(obj)     ──▶ 队列里出现 Added 事件
 │  Modified  ──▶ store.Update(obj)  ──▶ Updated 事件
 │  Deleted   ──▶ store.Delete(obj)  ──▶ Deleted 事件
 │  Bookmark  ──▶ 只更新本地记录的 RV，不产生事件
 │  Error     ──▶ 转到下面的出错处理
 ▼
出错处理
 │  resourceVersion 过期（410 Gone）  ──▶ 回到 List
 │  请求过多（429）                  ──▶ 等待后重试 Watch
 │  连接断开                          ──▶ 带着最近的 RV 重试 Watch
 │  以上重试之间的等待时间：800 毫秒起，每次翻倍，最长 30 秒
 ▼
resync（每 resyncPeriod 一次，只看本地缓存，不访问 API Server）
 │  把缓存里的每个对象重新投递一遍（类型 Sync）：对象没有变化，也让下游再检查一次
```

**为什么是 List 加 Watch，而不是只 Watch 或者轮询**

课程讲义用三个词概括：可靠性、实时性、顺序性。

| 目标 | 实现方式 |
|---|---|
| 可靠性 | List 先拿到一份完整的快照。之后无论 Watch 断开多少次，都从已记录的 RV 继续或重新 List，不会漏掉对象 |
| 实时性 | Watch 是服务端主动推送，对象变化后立刻到达 |
| 顺序性 | 每个对象的 `metadata.resourceVersion` 随每次修改递增，Watch 事件按 RV 顺序推送 |

**resourceVersion（RV）** 可以理解为 etcd 的全局版本号。下表是一次完整的追踪过程：

| 时刻 | 发生的事 | Reflector 记录的 RV |
|---|---|---|
| t0 | List 返回 3 个对象，列表的 RV 是 3 | 3 |
| t1 | Watch 请求带上 `resourceVersion=3`，只接收 3 之后的事件 | 3 |
| t2 | 收到 Modified 事件，对象的 RV 是 4 | 4 |
| t3 | 连接断开，带 `resourceVersion=4` 重新 Watch | 4 |
| t4 | 服务端返回 410 Gone，说明 4 之后的事件已经被压缩，无法继续 | 重新 List |

最后一行就是「Watch 断线期间事件丢失」的兜底方案：只要 RV 过期，就重新拿一次全量数据，队列会把新旧数据的差异算出来（见 1.4 节的 `Replace`）。

**Bookmark（书签）** 的作用是让客户端在没有对象变化时也能更新 RV。Reflector 发起 Watch 时带上 `AllowWatchBookmarks: true`（见 `reflector.go` 的 `watch` 函数），服务端大约每分钟推送一次只带有 RV 的 Bookmark 事件。这样即使集群长时间没有变化，客户端记录的 RV 也不会太旧，断线后更不容易触发重新 List。

**Reflector 与 RESTClient 的连接方式**（课程讲义的代码，v0.36 写法相同）：

```go
&cache.ListWatch{
	ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
		return client.CoreV1().Pods(namespace).List(context.TODO(), options)
	},
	WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
		return client.CoreV1().Pods(namespace).Watch(context.TODO(), options)
	},
},
```

**v1.36 的默认行为：优先使用 watch-list。** client-go 的特性门控 `WatchListClient` 从 v0.35 起默认开启。Reflector 启动时先尝试用一条 Watch 请求取得全量数据：请求参数是 `sendInitialEvents=true`、`resourceVersionMatch=NotOlderThan`，服务端先推送全部对象的 Added 事件，再推送一个带有注解 `k8s.io/initial-events-end: "true"` 的 Bookmark 表示「初始数据发送完毕」。API Server 不支持这种做法时，Reflector 自动退回上面的 List + Watch。两条路径对上层的效果相同，区别只在 List 被调用的次数。

**Sharded List and Watch（alpha，默认关闭）。** v1.36 在 `metav1.ListOptions` 里增加了 `shardSelector` 字段，用来让一个控制器的多个副本分摊同一份全量数据。在此之前，每个副本都通过 List 和 Watch 取得全部对象；对象很多时，流量和内存都随副本数成倍增加。开启 `ShardedListAndWatch` 特性门控之后，客户端可以在 List 和 Watch 请求里带一个分片表达式：

```go
options := metav1.ListOptions{
	ShardSelector: "shardRange(object.metadata.uid, '0x0', '0x8000000000000000')",
}
```

表达式的意思是「只返回 UID 落在这个区间里的对象」。两个副本分别使用前半段和后半段的区间，各自就只收到一半的对象。服务端会在 List 响应的 `metadata.shardInfo` 里原样带回这个表达式，客户端用它确认自己收到的是哪一段。

这个特性在 kind v1.36.4 上没有开启，本教程没有启用它。使用时要注意：分片得到的只是全量数据的一部分，源码注释明确要求客户端不要把分片的 List 结果当作完整的集合来缓存。

### 代码

下面的程序用一个内存中的假 API Server 驱动 Reflector，这样可以精确控制什么时候发生什么事件。假 API Server 在 `internal/fakeapi/fakeapi.go` 里，它实现了 `List` 和 `Watch` 两个方法，并记录每次请求的参数。先读代码后面的逐段讲解，再往下看。

```go
// Package fakeapi 用内存里的一个 map 模拟 API Server 的 List 和 Watch。
// 第 1 章的演示程序通过它驱动 Reflector 和 Informer，所以不需要真实集群。
package fakeapi

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

// Server 扮演 API Server：保存"集群里的当前状态"，并记录客户端发来的 List / Watch 请求。
type Server struct {
	mu         sync.Mutex
	objects    map[string]*corev1.Node // key 是节点名，value 是集群里的当前对象
	nextRV     int                     // 下一个可分配的 resourceVersion
	listCalls  int                     // List 一共被调用了几次
	watchCalls int                     // Watch 一共被调用了几次
	watchOpts  []metav1.ListOptions    // 每次 Watch 请求携带的参数
	watcher    *fakeWatcher            // 最近一次 Watch 建立的连接
}

// NewServer 创建一个"集群"，里面已经有传入的节点，resourceVersion 从 1 开始依次分配。
func NewServer(nodes ...*corev1.Node) *Server {
	s := &Server{objects: map[string]*corev1.Node{}, nextRV: 1}
	for _, n := range nodes {
		n.ResourceVersion = strconv.Itoa(s.nextRV)
		s.nextRV++
		s.objects[n.Name] = n.DeepCopy()
	}
	return s
}

// Node 构造一个节点对象，ready 决定它的 NodeReady 条件。
func Node(name string, ready bool) *corev1.Node {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	quantities := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("4"),
		corev1.ResourceMemory: resource.MustParse("16Gi"),
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{
			Capacity:    quantities,
			Allocatable: quantities,
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}},
		},
	}
}

// ListerWatcher 把服务器以 cache.ListerWatcher 的身份交给 Reflector 或 Informer。
// cache.ListerWatcher 只要求两个方法：List 和 Watch。*Server 正好有这两个方法，签名也一致，
// 所以 Go 自动认为它实现了这个接口，不需要另外声明。
func (s *Server) ListerWatcher() cache.ListerWatcher { return s }

// List 返回全量对象。list.metadata.resourceVersion 是"这份数据的版本"，客户端应从这个版本开始 Watch。
func (s *Server) List(options metav1.ListOptions) (runtime.Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++

	list := &corev1.NodeList{ListMeta: metav1.ListMeta{ResourceVersion: strconv.Itoa(s.nextRV - 1)}}
	for _, n := range s.objects {
		list.Items = append(list.Items, *n.DeepCopy())
	}
	sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
	return list, nil
}

// Watch 建立一条事件流。之后的修改会通过这条流推送给客户端。
func (s *Server) Watch(options metav1.ListOptions) (watch.Interface, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.watchCalls++
	s.watchOpts = append(s.watchOpts, options)

	w := newFakeWatcher(options.ResourceVersion)
	s.watcher = w

	// 流式 List（watch-list）：客户端带上 sendInitialEvents=true 时，服务端先推送全量的合成 Added 事件，
	// 再推送一个带 k8s.io/initial-events-end 注解的 Bookmark，表示"初始数据发完了"。
	if options.SendInitialEvents != nil && *options.SendInitialEvents {
		names := make([]string, 0, len(s.objects))
		for name := range s.objects {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			w.send(watch.Event{Type: watch.Added, Object: s.objects[name].DeepCopy()})
		}
		w.send(watch.Event{Type: watch.Bookmark, Object: &corev1.Node{ObjectMeta: metav1.ObjectMeta{
			ResourceVersion: strconv.Itoa(s.nextRV - 1),
			Annotations:     map[string]string{metav1.InitialEventsAnnotationKey: "true"},
		}}})
	}
	return w, nil
}

// Modify 修改一个节点：分配新的 resourceVersion，并向客户端推送 Modified 事件。
func (s *Server) Modify(name string, mutate func(*corev1.Node)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.objects[name]
	if !ok {
		return
	}
	updated := current.DeepCopy()
	mutate(updated)
	updated.ResourceVersion = strconv.Itoa(s.nextRV)
	s.nextRV++
	s.objects[name] = updated
	s.notify(watch.Event{Type: watch.Modified, Object: updated.DeepCopy()})
}

// AddNode 新增一个节点，并向客户端推送 Added 事件。
func (s *Server) AddNode(node *corev1.Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	node.ResourceVersion = strconv.Itoa(s.nextRV)
	s.nextRV++
	s.objects[node.Name] = node.DeepCopy()
	s.notify(watch.Event{Type: watch.Added, Object: node.DeepCopy()})
}

// DeleteNode 删除一个节点，并向客户端推送 Deleted 事件。
func (s *Server) DeleteNode(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.objects[name]
	if !ok {
		return
	}
	delete(s.objects, name)
	s.notify(watch.Event{Type: watch.Deleted, Object: current.DeepCopy()})
}

// ExpireWatch 模拟"客户端携带的 resourceVersion 太旧"：服务端结束这条 watch，并返回 410 Gone。
func (s *Server) ExpireWatch() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.watcher == nil {
		return
	}
	s.watcher.send(watch.Event{Type: watch.Error, Object: &metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    http.StatusGone,
		Reason:  metav1.StatusReasonExpired,
		Message: fmt.Sprintf("too old resource version: %s (%d)", s.watcher.requestedRV, s.nextRV),
	}})
}

// notify 把一个事件推给当前的 watch 连接。
// 调用方必须已经持有 s.mu。
func (s *Server) notify(event watch.Event) {
	if s.watcher != nil {
		s.watcher.send(event)
	}
}

// Stats 返回 List、Watch 的调用次数，以及每次 Watch 请求的参数。
func (s *Server) Stats() (listCalls, watchCalls int, watchOpts []metav1.ListOptions) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listCalls, s.watchCalls, append([]metav1.ListOptions(nil), s.watchOpts...)
}

// fakeWatcher 是一条 watch 连接：一个带缓冲的事件通道。
type fakeWatcher struct {
	mu          sync.Mutex
	ch          chan watch.Event
	closed      bool
	requestedRV string // 客户端建立这条连接时携带的 resourceVersion，只用于拼出错误信息
}

func newFakeWatcher(requestedRV string) *fakeWatcher {
	return &fakeWatcher{ch: make(chan watch.Event, 200), requestedRV: requestedRV}
}

func (w *fakeWatcher) ResultChan() <-chan watch.Event { return w.ch }

func (w *fakeWatcher) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed {
		w.closed = true
		close(w.ch)
	}
}

func (w *fakeWatcher) send(event watch.Event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed {
		w.ch <- event
	}
}
```

**先读懂 `fakeapi.go`

`fakeapi` 是一个**假装自己是 API Server 的普通 Go 结构体**。它用一个 map 记住「集群里现在有哪些节点」，对外提供 `List` 和 `Watch` 两个方法给 Reflector 调用；演示程序再通过 `Modify`、`AddNode`、`DeleteNode` 模拟「集群里发生了变化」。

**为什么需要它。** Reflector 只会做一件事：向一个有 `List` 和 `Watch` 方法的东西要数据。用真实的 API Server 来观察 Reflector 有三个不方便的地方：

- 必须先有一个集群。
- 事件无法控制。kubelet 每隔几秒就更新一次 Node 的 status，每次运行的输出都不一样。
- 制造不出「resourceVersion 过期（410 Gone）」这种少见的情况。

自己写一个假的服务器，这三个问题都没有。

**先认识三个真实的类型。** `fakeapi` 模仿的就是它们：

| 类型 | 定义的位置 | 作用 |
|---|---|---|
| `cache.ListerWatcher` | `client-go/tools/cache/listwatch.go` | Reflector 的第一个参数。只要求两个方法：`List(options) (runtime.Object, error)` 和 `Watch(options) (watch.Interface, error)` |
| `watch.Interface`、`watch.Event` | `apimachinery/pkg/watch/watch.go` | `Watch` 的返回值。`ResultChan()` 返回一个 channel，事件从里面读出来。每个事件是 `Event{Type, Object}`，`Type` 是 `ADDED`、`MODIFIED`、`DELETED`、`BOOKMARK`、`ERROR` 之一 |
| `metav1.ListOptions` | `apimachinery/pkg/apis/meta/v1/types.go` | 客户端在 List 和 Watch 请求里附带的参数，例如 `resourceVersion`、`sendInitialEvents` |

Go 的接口是隐式实现的：一个类型只要有接口要求的全部方法（名字、参数、返回值都一致），它就算实现了这个接口，不需要写 `implements`。`*fakeapi.Server` 正好有 `List` 和 `Watch` 两个方法，所以 `ListerWatcher()` 直接把 `s` 自身当作 `cache.ListerWatcher` 交出去：

```go
func (s *Server) ListerWatcher() cache.ListerWatcher { return s }
```

Reflector 拿到之后只通过接口调用这两个方法。它不知道、也不关心对面是真实的 API Server 还是这个假的服务器。

**数据结构**

```
              ┌──────────────────────────────────────────────┐
              │ fakeapi.Server                               │
              │   objects   map[string]*corev1.Node          │
              │              "node-a" -> Node (rv=1)         │
              │              "node-b" -> Node (rv=2)         │
              │   nextRV    3                                │
              │   watcher   *fakeWatcher                     │
              │              ch: chan watch.Event (buf 200)  │
              │   listCalls, watchCalls, watchOpts           │
              └──────────────────────────────────────────────┘
        ▲ List()、Watch()             │ Modify()、AddNode()、DeleteNode()、ExpireWatch()
        │                             ▼
   Reflector                    演示程序的 main
```

| 图中的部分 | 含义 |
|---|---|
| `objects` | 集群里现在有什么。key 是节点名 |
| `nextRV` | 下一个可分配的版本号。每修改一次加 1 |
| `watcher` | 当前这条 watch 连接。它里面的 `ch` 是事件流出的通道 |
| `listCalls`、`watchCalls`、`watchOpts` | 客户端发来的请求的记录，演示程序最后打印的统计来自这里 |
| `Reflector` | 客户端。它运行在自己的 goroutine 里，调用 `List()` 和 `Watch()` |
| `main` | 演示程序的主 goroutine。它调用 `Modify()` 等方法，扮演「集群里发生的变化」 |

**逐段说明**

1. **`Server` 结构体。** 字段分三类：集群的数据（`objects`、`nextRV`）、当前的连接（`watcher`）、请求的记录（`listCalls`、`watchCalls`、`watchOpts`）。`mu sync.Mutex` 用来保护其余所有字段。Reflector 在自己的 goroutine 里调用 `List` 和 `Watch`，演示程序的 main 同时在调用 `Modify`。Go 不允许两个 goroutine 同时读写同一个 map，违反时程序会以 `fatal error: concurrent map read and map write` 退出。所以每个方法的第一行是 `s.mu.Lock()`，`defer s.mu.Unlock()` 保证方法返回时解锁。

2. **`NewServer` 和 `Node`：创建集群。** `Node(name, ready)` 只是为了少写代码，它构造一个有 4 核 CPU、16Gi 内存和一个 NodeReady 条件的节点对象。`NewServer` 给每个节点分配 resourceVersion（1、2、3……），然后保存一份 `DeepCopy()`。`DeepCopy()` 会复制整个对象，之后双方各改各的，互不影响。真实的 API Server 在网络的另一端，客户端永远拿不到服务器内部对象的指针，保存副本就是在模仿这一点。

   这一步结束时，注册了几个节点，最新的版本号就是几，`nextRV` 是节点数加 1。但版本号不是节点数，它是「变化的流水号」：`NewServer` 之后，每次 `Modify` 和 `AddNode` 都取一个新的号，`nextRV` 加 1；`DeleteNode` 不取号。以 `reflector` 演示为例：

   | 操作 | 分配出去的版本号 | 之后的 `nextRV` | map 里的节点数 |
   |---|---|---|---|
   | `NewServer(node-a, node-b, node-c)` | a=1，b=2，c=3 | 4 | 3 |
   | `Modify("node-a", ...)` 三次 | 4，5，6 | 7 | 3 |
   | `AddNode(node-d)` | 7 | 8 | 4 |
   | `DeleteNode("node-b")` | 不分配 | 8 | 3 |

   版本号只增不减，节点数会增会减，两者只在 `NewServer` 结束的那一刻相等。版本号按「变化」分配而不是按「对象」分配，是为了让所有事件排成一条全局的线，客户端才能说「把 7 之后的变化发给我」。

3. **`List`：返回全量数据。** 返回的是一个 `*corev1.NodeList`：`Items` 是节点列表，`ListMeta.ResourceVersion` 是「这份数据的版本」，客户端从这个版本开始 Watch。返回值的类型写成 `runtime.Object` 是为了满足接口，调用方拿到之后要自己转换回 `*corev1.NodeList`。

   构造列表的那一行值得拆开看：

   ```go
   list := &corev1.NodeList{ListMeta: metav1.ListMeta{ResourceVersion: strconv.Itoa(s.nextRV - 1)}}
   ```

   | 部分 | 含义 |
   |---|---|
   | `corev1.NodeList{...}` | Kubernetes 里「Node 列表」这个类型，有 `TypeMeta`、`ListMeta`、`Items` 三个字段。`ListMeta` 是嵌在里面的结构体，JSON 名字是 `metadata` |
   | `&` | 取地址。函数的返回类型是 `runtime.Object` 接口，它要求的 `DeepCopyObject` 方法定义在 `*NodeList` 上，只有指针满足这个接口 |
   | `ListMeta: metav1.ListMeta{ResourceVersion: ...}` | 给嵌套的 `ListMeta` 赋值，只填 `ResourceVersion` 一个字段 |
   | `strconv.Itoa(...)` | `ResourceVersion` 是字符串，`nextRV` 是 int，要转换 |

   真实的 API Server 返回的列表是这样的（示意）：

   ```json
   {
     "kind": "NodeList",
     "apiVersion": "v1",
     "metadata": { "resourceVersion": "871" },
     "items": [
       { "metadata": { "name": "node-a", "resourceVersion": "400" } },
       { "metadata": { "name": "node-b", "resourceVersion": "871" } }
     ]
   }
   ```

   外层的 `metadata.resourceVersion` 表示「这份列表里的数据最新到哪个版本」。Reflector 收到之后，在 `reflector.go` 的 `list` 函数里取出它（`listMetaInterface.GetResourceVersion()`），记为 `lastSyncResourceVersion`，然后带着它发起 Watch，意思是「把这个版本之后的变化发给我」。所以这个值必须等于列表里最新数据的版本号：

   | 写成 | 结果 |
   |---|---|
   | 比最新数据的版本号大 | 中间的变化被跳过。版本号还没有分配出去时，真实的服务器会报错，Reflector 为此专门有 `isTooLargeResourceVersionError` 的处理 |
   | 比最新数据的版本号小 | 已经见过的变化会再推送一遍。不丢数据，只是多做无用功 |
   | 正好等于最新数据的版本号 | 正确 |

   `fakeapi` 里每修改一次就分配一个版本号，`nextRV` 加 1。以 `fakeserver` 程序为例：

   | 时刻 | 发生的事 | `nextRV` | 最新数据的版本号 |
   |---|---|---|---|
   | `NewServer` | node-a 得到 1，node-b 得到 2 | 3 | 2 |
   | `Modify("node-a", ...)` | node-a 得到 3 | 4 | 3 |
   | `AddNode(node-c)` | node-c 得到 4 | 5 | 4 |

   `nextRV` 是下一个要分配的版本号，还没有被任何对象使用，所以最新数据的版本号是 `nextRV - 1`。

   `List` 的最后一行是把 `Items` 按节点名排序：

   ```go
   sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
   ```

   `objects` 是 map，Go 不保证遍历 map 得到的顺序，这次和上次可能相同，也可能不同。把 `fakeapi.go` 里的这一行去掉之后连续运行 `fakeserver` 6 次，有 1 次输出的两个节点顺序与另外 5 次不同。排序之后输出才是固定的。三个部分的含义：

   | 部分 | 含义 |
   |---|---|
   | `sort.Slice(切片, 比较函数)` | 标准库函数，就地把切片排好序。它自己不知道「谁在前、谁在后」，所以要靠第二个参数来判断 |
   | `func(i, j int) bool { ... }` | 匿名函数：没有名字，直接写在传参的位置上。`i`、`j` 是切片里两个元素的下标 |
   | `list.Items[i].Name < list.Items[j].Name` | 比较规则：第 i 个节点的名字按字典顺序排在第 j 个前面时返回 true。字符串的 `<` 就是字典顺序，所以 `node-a` 排在 `node-b` 前面 |

   `Watch` 里的 `sort.Strings(names)` 是同一件事的简化写法，专门用于字符串切片。

4. **`Watch`：建立一条事件流。** 它创建一个 `fakeWatcher`（里面是一个 channel），记在 `s.watcher` 上，之后的修改都往这个 channel 里发。请求分两种：

   | 客户端的请求 | 服务器的做法 |
   |---|---|
   | 先 List，再带 `resourceVersion` 来 Watch（课程的写法） | 只建立连接，之后有修改才发事件 |
   | 带 `sendInitialEvents=true`（v1.36 的默认写法，watch-list） | 先把现有对象逐个作为 `ADDED` 事件发出，再发一个 `BOOKMARK`，它的注解 `k8s.io/initial-events-end: "true"` 表示「初始数据发完了」 |

   `SendInitialEvents` 是 `*bool`，所以要先判断它不是 nil，再取值：`options.SendInitialEvents != nil && *options.SendInitialEvents`。

5. **`Modify`、`AddNode`、`DeleteNode`：模拟集群里的变化。** 每个都做三件事：更新 `objects`，分配新的 resourceVersion，调用 `notify` 把事件发给当前的 watch 连接。`Modify` 的第二个参数 `mutate func(*corev1.Node)` 是一个函数：「怎么改」由调用方决定，「改完之后更新版本号并通知客户端」由服务器负责。`DeleteNode` 发出的 `DELETED` 事件带的是节点被删除之前的最后状态。

   一次修改在两个 goroutine 之间的传递过程：

   ```
   main goroutine                              Reflector 所在的 goroutine
       │                                           │
       │ api.Modify("node-a", ...)                 │ 从 watcher.ResultChan() 读事件（没有事件时等待）
       │   Lock(mu)                                │
       │   修改 objects，rv 变成 3                   │
       │   w.ch <- event  ─────────────────────────▶ 收到 MODIFIED rv=3
       │   Unlock(mu)                              │ 把事件写进队列
   ```

   **为什么之后的变化能推送过来。** 关键在于服务器和客户端拿到的是同一个对象，分三步看。

   第一步，`Watch` 里的 `w` 是指针。`s.watcher = w` 和 `return w` 传的是同一个地址，没有复制。所以服务器手里的 `s.watcher` 和客户端手里的 `watcher` 是同一个 `fakeWatcher`，里面的 `ch` 也是同一个 channel。

   第二步，客户端执行 `event := <-watcher.ResultChan()`。channel 里没有事件时，这个 goroutine 停在这里等待，不占用 CPU。

   第三步，之后 `Modify`、`AddNode`、`DeleteNode` 都会走下面这条调用链。最后一行往第一步的那个 channel 里放入一个事件，第二步里等待的读取立刻拿到它，客户端的 goroutine 被唤醒：

   ```
   Modify ──▶ s.notify(event) ──▶ s.watcher.send(event) ──▶ w.ch <- event
   ```

   ```go
   func (s *Server) notify(event watch.Event) {
   	if s.watcher != nil {
   		s.watcher.send(event)
   	}
   }
   ```

   所以「推送」不是服务器去找客户端，而是服务器往 channel 里写，客户端一直在 channel 的另一头等着读。`Watch` 函数本身立刻返回，既不循环也不等待；连接能一直保持，是因为这个 channel 一直存在。`ch` 有 200 个位置的缓冲，客户端暂时没在读时，事件先放在缓冲里，等它来读。这也是 `fakeserver` 可以先连续修改三次、再一次性读出三个事件的原因。

   把这个机制单独拿出来，不依赖 `fakeapi`，用一个程序就能验证。把它保存成任意一个目录里的 `main.go`，在这个目录执行 `go run .`：

   ```go
   // 用 30 行程序验证「后面的变更为什么会推送」：服务器和客户端拿的是同一个 watcher，
// 服务器往它里面的 channel 写，客户端在另一头循环读。
//
// 保存成任意一个目录里的 main.go，在这个目录执行：go run .
package main

import (
	"fmt"
	"time"
)

// fakeWatcher 的简化版：只有一个 channel。
type fakeWatcher struct {
	ch chan string
}

func (w *fakeWatcher) send(event string) { w.ch <- event }

// ResultChan 与 fakeapi 里的一样，把 channel 交给客户端读取。
func (w *fakeWatcher) ResultChan() <-chan string { return w.ch }

func main() {
	started := time.Now()

	// ① Watch 所做的事：创建 watcher。服务器和客户端拿到的是同一个指针，没有复制。
	w := &fakeWatcher{ch: make(chan string, 200)}
	watcherOnServer := w // 相当于 s.watcher = w
	watcherOnClient := w // 相当于 return w

	done := make(chan struct{})
	go func() {
		// ② 客户端，相当于 Reflector 所在的 goroutine：循环读事件。没有事件时停在 <- 上等待。
		defer close(done)
		for event := range watcherOnClient.ResultChan() {
			fmt.Printf("客户端收到：%s（启动后 %v）\n", event, time.Since(started).Round(100*time.Millisecond))
		}
	}()

	// ③ 过一会儿，集群里发生了变化：相当于 main 调用 api.Modify。
	time.Sleep(500 * time.Millisecond)
	watcherOnServer.send("MODIFIED node-a")

	// ④ 又过一会儿，又有一次变化：相当于 main 调用 api.AddNode。
	time.Sleep(500 * time.Millisecond)
	watcherOnServer.send("ADDED node-c")

	// ⑤ 相当于 Stop()：关闭 channel，客户端的 for 循环随之结束。
	close(watcherOnClient.ch)
	<-done // 等客户端退出，再结束程序
}
   ```

   实际输出：

   ```
   客户端收到：MODIFIED node-a（启动后 500ms）
客户端收到：ADDED node-c（启动后 1s）
   ```

   两行分别在启动后 0.5 秒和 1 秒出现。在这之前，客户端的 goroutine 一直停在 `<-` 上等待。

6. **`ExpireWatch`：模拟 410 Gone。** 它发出一个 `ERROR` 事件，`Object` 是 `*metav1.Status`（`code=410`，`reason=Expired`）。Reflector 在 `reflector.go` 的 `isExpiredError` 函数里用 `apierrors.IsResourceExpired(err) || apierrors.IsGone(err)` 识别这种错误。识别出来之后，它结束这条 watch，从 `ListAndWatchWithContext` 的开头重新 List，并在 List 的请求里带上自己最后记录的 resourceVersion，要求服务器返回至少这么新的数据；如果这次 List 也报过期，才清空版本号，做一次完全的全量同步。真实的服务器在 etcd 里的历史事件被压缩之后，也是这样回应客户端的。

7. **`fakeWatcher`：一条 watch 连接。** 它实现 `watch.Interface` 的两个方法：`ResultChan()` 返回事件通道，`Stop()` 关闭它。`ch` 有 200 个位置的缓冲，缓冲没有满的时候 `w.ch <- event` 不会阻塞。`closed` 配合 `w.mu` 保证 channel 只被关闭一次，并且关闭之后不再往里写，因为向已经关闭的 channel 写数据会让程序 panic。

   **为什么 channel 要有缓冲。** channel 分两种：

   | | 有缓冲：`make(chan watch.Event, 200)` | 没有缓冲：`make(chan watch.Event)` |
   |---|---|---|
   | 写入 `w.ch <- event` | 有空位就直接放进去，这一行立刻执行完 | 停在这一行，直到另一个 goroutine 此刻正在读取，两边交接完才算写完 |
   | 什么时候会等 | 200 个位置都占满时 | 读取的一方没有准备好时 |

   `send` 是在 `Server` 的方法内部被调用的。方法一进来就执行 `s.mu.Lock()`，要等方法返回时才执行 `defer s.mu.Unlock()`。所以向 channel 写入的时候，锁还在手里。有缓冲时写入瞬间完成，这不成问题；没有缓冲时写入可能一直等，锁就一直不释放。

   **实验一：先修改、后读取。** 把 `fakeapi.go` 里的 `make(chan watch.Event, 200)` 改成 `make(chan watch.Event)`，运行 `go run ./fakeserver`，输出 ① 之后就崩溃（调用栈只保留关键几行，下同）：

   ```
   ① List 返回 2 个节点，列表的 resourceVersion = 2：node-a(rv=1) node-b(rv=2)
   fatal error: all goroutines are asleep - deadlock!
   goroutine 1 [chan send]:
   nodewatcher/internal/fakeapi.(*fakeWatcher).send(...)
   nodewatcher/internal/fakeapi.(*Server).notify(...)
   nodewatcher/internal/fakeapi.(*Server).Modify(...)
   main.main()
   	fakeserver/main.go:46
   ```

   `goroutine 1 [chan send]` 说明程序里唯一的 goroutine 卡在「向 channel 写入」上，调用链是 `main` → `Modify` → `notify` → `send`。第 46 行是第一次 `api.Modify`。`fakeserver` 要等三次修改都做完才开始读事件，而没有缓冲时，第一次 `Modify` 完不成。

   `all goroutines are asleep - deadlock` 是 Go 运行时的判断：程序里已经没有任何能继续执行的 goroutine，再等下去也不会有结果，于是直接报错退出。如果程序里还有别的 goroutine 在运行，Go 不会报这个错，表现出来就是这一条路径永远没有响应。

   **实验二：watch-list 模式。** 读取事件要先拿到 watcher，而 watcher 要等 `Watch` 返回才有：

   ```
   调用 Watch 的 goroutine
       │ Watch(sendInitialEvents=true)
       │     Lock(mu)
       │     w := newFakeWatcher(...)
       │     w.send(ADDED node-a)     卡住：此刻没有 goroutine 在读
       │     w.send(ADDED node-b)     到不了
       │     w.send(BOOKMARK)         到不了
       │     return w                 到不了，所以客户端拿不到 watcher
   ```

   要让这三次写入完成，`Watch` 必须先返回；要让 `Watch` 返回，这三次写入必须先完成。两边互相等，`Watch` 永远卡在那里。`Unlock` 要等 `Watch` 返回才执行，所以锁一直被占着，之后任何 goroutine 调用 `List`、`Modify`、`Stats`，第一行 `s.mu.Lock()` 就得跟着等。

   把下面的程序保存成 `nodewatcher` 模块里的 `watchlistdeadlock\main.go`（这时 `fakeapi.go` 仍然是没有缓冲的版本），运行 `go run ./watchlistdeadlock`：

   ```go
   // 实验二：一个 goroutine 调用 Watch（watch-list 模式，相当于 Reflector 所在的 goroutine），
// main 在 300 毫秒后调用 Stats()。channel 没有缓冲时，两个 goroutine 都会卡住。
//
// 运行：go run ./watchlistdeadlock（需要先把 fakeapi.go 里的 channel 改成没有缓冲）
package main

import (
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"nodewatcher/internal/fakeapi"
)

func main() {
	api := fakeapi.NewServer(fakeapi.Node("node-a", true), fakeapi.Node("node-b", true))

	go func() {
		sendInitial := true
		fmt.Println("客户端 goroutine：调用 Watch(sendInitialEvents=true)")
		_, err := api.ListerWatcher().Watch(metav1.ListOptions{SendInitialEvents: &sendInitial})
		fmt.Println("客户端 goroutine：Watch 返回了，err =", err) // 永远打印不出来
	}()

	time.Sleep(300 * time.Millisecond)
	fmt.Println("main：调用 api.Stats()")
	lists, _, _ := api.Stats()
	fmt.Println("main：Stats 返回，List 被调用过", lists, "次") // 永远打印不出来
}
   ```

   实际输出：

   ```
   客户端 goroutine：调用 Watch(sendInitialEvents=true)
main：调用 api.Stats()
fatal error: all goroutines are asleep - deadlock!
goroutine 1 [sync.Mutex.Lock]:
nodewatcher/internal/fakeapi.(*Server).Stats(...)
main.main()
	watchlistdeadlock/main.go:28
goroutine 21 [chan send]:
nodewatcher/internal/fakeapi.(*fakeWatcher).send(...)
nodewatcher/internal/fakeapi.(*Server).Watch(...)
main.main.func1()
	watchlistdeadlock/main.go:22
   ```

   两个 goroutine 各卡在一处。编号 21 的那个卡在 `Watch` 里的 `send`，它持有锁；编号 1 的那个是 main，卡在 `Stats` 的第一行等锁。两行「返回了」的输出永远没有出现。goroutine 的编号每次运行可能不同，main 始终是 1。同样是没有缓冲的版本，`go run ./reflector -watchlist` 也以死锁结束：main 卡在 `fifo.Pop` 上等事件，Reflector 所在的 goroutine 卡在 `Watch` 里的 `send` 上。

   **对照：经典的「先 List 再 Watch」路径不受影响。** 普通的 `Watch` 不发送任何事件，直接返回；之后 `Modify` 发事件时，Reflector 所在的 goroutine 已经停在 `<-` 上等着读了，两边正好交接。所以去掉缓冲之后，`go run ./reflector` 的输出和原来一样。

   实验之后把缓冲改回去。缓冲的作用是让 `send` 不必等读取的一方；它满了同样会卡，只是 200 个位置足够这些演示使用。

8. **`Stats`：给演示程序核对。** 演示程序最后打印「List 被调用几次、Watch 被调用几次、每次带了什么参数」，数据就来自这里。

**这段代码里出现的 Go 写法。** 读上面的代码时可以对照这张表：

| 写法 | 含义 | 出现在 |
|---|---|---|
| `nodes ...*corev1.Node` | 可变参数。调用时可以传任意个节点，函数内部把它当作切片使用 | `NewServer` |
| `map[string]*corev1.Node{}` | 创建并初始化一个 map。map 必须先初始化才能写入 | `NewServer`、`List` |
| `for _, n := range nodes` | 依次取出切片里的每个元素，`_` 表示不需要下标 | `NewServer` |
| `s.mu.Lock()`、`defer s.mu.Unlock()` | 加锁，并把解锁推迟到所在函数返回的那一刻。另一个 goroutine 持有这把锁时，`Lock` 会等待 | 所有方法 |
| `n.DeepCopy()` | 深拷贝：复制整个对象，包括它内部的 map 和切片，之后两边互不影响 | `NewServer`、`List`、`Modify` |
| `sort.Slice(切片, 函数)`、`sort.Strings(切片)` | 排序，规则由传入的函数决定 | `List`、`Watch` |
| `mutate func(*corev1.Node)` | 参数的类型是「函数」：它接收一个 `*corev1.Node`，没有返回值 | `Modify` |
| `options.SendInitialEvents != nil && *options.SendInitialEvents` | `SendInitialEvents` 是指针。先判断它不是 nil，再用 `*` 取出它指向的值 | `Watch` |
| `make(chan watch.Event, 200)` | 创建一个 channel，带 200 个位置的缓冲 | `newFakeWatcher` |
| `w.ch <- event` | 向 channel 写入一个事件。只有缓冲满了才等待 | `send` |
| `<-events` | 从 channel 读出一个事件。没有事件时等待 | `fakeserver`、Reflector |
| `<-chan watch.Event` | 只读 channel：只能从里面读，不能往里写 | `ResultChan` |
| `close(w.ch)` | 关闭 channel。关闭之后不能再写入；缓冲区里剩下的事件被读走之后，读取立刻返回，不再等待 | `Stop` |

**它比真实的 API Server 简单在哪里**

| | 真实的 API Server | fakeapi |
|---|---|---|
| watch 连接 | 很多客户端可以同时 watch | 只保留最新的一条。新的 Watch 建立之后，旧的连接不再收到事件 |
| `ListOptions` | 按 `resourceVersion` 决定从哪个历史事件开始推送 | 只记录，不处理。Watch 推送的是「从现在起」的事件，`sendInitialEvents=true` 时先推送全量 |
| 传输 | 网络上传的是 JSON 或 protobuf 字节流，客户端解码之后得到对象 | 直接传递 Go 对象的 `DeepCopy()` 副本 |
| 历史 | 保存一段历史事件，客户端可以从中间的版本继续 | 不保存历史，版本号只用来标记每一次修改 |

**只运行假服务器本身。** 下面的程序不涉及 Reflector 和 Informer，只调用 `fakeapi`，把上面各部分逐个走一遍。事件通道有缓冲，所以程序里不需要再启动 goroutine：先让服务器产生事件，之后再从通道里读出来。

```go
// fakeserver：单独演示 internal/fakeapi 这个"假的 API Server"，不涉及 Reflector 和 Informer。
// 第 1 章后面的演示都靠它来驱动，所以先把它看明白。
//
// 运行：go run ./fakeserver
package main

import (
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

	"nodewatcher/internal/fakeapi"
)

func main() {
	// ---------- 第 1 部分：List ----------
	// NewServer 相当于"创建一个集群"，里面一开始就有两个节点，resourceVersion 依次是 1 和 2。
	api := fakeapi.NewServer(fakeapi.Node("node-a", true), fakeapi.Node("node-b", true))

	// List 的返回值声明为 runtime.Object（一个接口），拿到之后要转回具体的类型 *corev1.NodeList。
	obj, err := api.ListerWatcher().List(metav1.ListOptions{})
	if err != nil {
		panic(err)
	}
	nodeList := obj.(*corev1.NodeList)
	names := make([]string, 0, len(nodeList.Items))
	for _, n := range nodeList.Items {
		names = append(names, fmt.Sprintf("%s(rv=%s)", n.Name, n.ResourceVersion))
	}
	fmt.Printf("① List 返回 %d 个节点，列表的 resourceVersion = %s：%s\n",
		len(nodeList.Items), nodeList.ResourceVersion, strings.Join(names, " "))

	// ---------- 第 2 部分：Watch ----------
	// Watch 返回的 watcher 里有一个 channel（ResultChan）。之后"服务器"每产生一个事件，事件就出现在这个 channel 里。
	watcher, err := api.ListerWatcher().Watch(metav1.ListOptions{ResourceVersion: nodeList.ResourceVersion})
	if err != nil {
		panic(err)
	}
	events := watcher.ResultChan()

	// 下面三行扮演"集群里发生了变化"。它们会往上面那个 channel 里各放一个事件。
	api.Modify("node-a", func(n *corev1.Node) { n.Annotations = map[string]string{"demo": "1"} })
	api.AddNode(fakeapi.Node("node-c", false))
	api.DeleteNode("node-b")

	fmt.Println("② 修改 node-a、新增 node-c、删除 node-b 之后，从事件流里读出 3 个事件：")
	for i := 0; i < 3; i++ {
		event := <-events
		node := event.Object.(*corev1.Node)
		fmt.Printf("   %-8s %-7s rv=%s\n", event.Type, node.Name, node.ResourceVersion)
	}

	// ---------- 第 3 部分：410 Gone ----------
	// 真实的服务器发现客户端带的 resourceVersion 太旧时，会用一个 Error 事件结束这条 watch。
	api.ExpireWatch()
	event := <-events
	status := event.Object.(*metav1.Status)
	fmt.Printf("③ ExpireWatch 之后收到 %s 事件：code=%d reason=%s message=%q\n",
		event.Type, status.Code, status.Reason, status.Message)

	// Reflector（reflector.go 的 isExpiredError）就是这样判断的：
	err = apierrors.FromObject(event.Object)
	fmt.Printf("   apierrors.IsResourceExpired(err) = %v\n", apierrors.IsResourceExpired(err))

	// ---------- 第 4 部分：带 sendInitialEvents 的 Watch（watch-list） ----------
	// 客户端不先 List，而是在 Watch 请求里要求"先把现有对象都发给我"。
	sendInitial := true
	watcher, err = api.ListerWatcher().Watch(metav1.ListOptions{
		SendInitialEvents:    &sendInitial,
		ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan,
	})
	if err != nil {
		panic(err)
	}
	events = watcher.ResultChan()
	fmt.Println("④ 带 sendInitialEvents=true 的 Watch：")
	for {
		event := <-events
		switch event.Type {
		case watch.Added:
			node := event.Object.(*corev1.Node)
			fmt.Printf("   %-8s %-7s rv=%s\n", event.Type, node.Name, node.ResourceVersion)
		case watch.Bookmark:
			node := event.Object.(*corev1.Node)
			fmt.Printf("   %-8s 注解 %s=%q，表示初始数据已经发完\n", event.Type,
				metav1.InitialEventsAnnotationKey, node.Annotations[metav1.InitialEventsAnnotationKey])
		default:
			fmt.Printf("   %s\n", event.Type)
		}
		if event.Type == watch.Bookmark {
			break
		}
	}

	// ---------- 第 5 部分：服务器记录了客户端发来的请求 ----------
	lists, watches, opts := api.Stats()
	fmt.Printf("⑤ 统计：List 被调用 %d 次，Watch 被调用 %d 次\n", lists, watches)
	for i, o := range opts {
		send := "false"
		if o.SendInitialEvents != nil && *o.SendInitialEvents {
			send = "true"
		}
		fmt.Printf("   Watch #%d 的参数：resourceVersion=%q sendInitialEvents=%s\n", i+1, o.ResourceVersion, send)
	}
}
```

```powershell
go run ./fakeserver
```

实际输出：

```
① List 返回 2 个节点，列表的 resourceVersion = 2：node-a(rv=1) node-b(rv=2)
② 修改 node-a、新增 node-c、删除 node-b 之后，从事件流里读出 3 个事件：
   MODIFIED node-a  rv=3
   ADDED    node-c  rv=4
   DELETED  node-b  rv=2
③ ExpireWatch 之后收到 ERROR 事件：code=410 reason=Expired message="too old resource version: 2 (5)"
   apierrors.IsResourceExpired(err) = true
④ 带 sendInitialEvents=true 的 Watch：
   ADDED    node-a  rv=3
   ADDED    node-c  rv=4
   BOOKMARK 注解 k8s.io/initial-events-end="true"，表示初始数据已经发完
⑤ 统计：List 被调用 1 次，Watch 被调用 2 次
   Watch #1 的参数：resourceVersion="2" sendInitialEvents=false
   Watch #2 的参数：resourceVersion="" sendInitialEvents=true
```

- **①** `List` 返回两个节点和一个版本号 2，也就是已经分配出去的最大版本号。
- **②** 三次修改对应三个事件。`DELETED` 事件里的 node-b 带的 rv 仍然是 2，是它被删除之前的版本。
- **③** `ExpireWatch` 发出的错误被 `apierrors.IsResourceExpired` 识别为「版本过期」，这就是 Reflector 重新 List 的依据。
- **④** 带 `sendInitialEvents=true` 时，先收到全部对象的 `ADDED`，最后是带注解的 `BOOKMARK`。
- **⑤** 服务器记下了两次 Watch 的参数。

**自测**

1. Reflector 为什么能直接使用这个假的服务器？
2. `List` 返回的 `ResourceVersion` 为什么是 `nextRV - 1`，而不是 `nextRV`？
3. 如果把 `fakeWatcher` 的 channel 改成没有缓冲的，可能出现什么问题？

答案：

1. Reflector 只依赖 `cache.ListerWatcher` 这个接口，它要求 `List` 和 `Watch` 两个方法。`*fakeapi.Server` 有同样签名的两个方法，在 Go 里自动算作实现了这个接口。
2. `nextRV` 是下一个要分配的版本号，还没有被任何对象使用。客户端应该从「已经分配出去的最大版本号」开始 Watch，才不会漏掉中间的事件。
3. `send` 是在持有 `s.mu` 的情况下向 channel 写的。没有缓冲时，只有正好有 goroutine 在读，写入才能完成。watch-list 模式下，`Watch` 在返回之前就要发送初始事件，这时客户端还没有拿到 watcher，不可能有人在读，于是 `Watch` 永远卡在那里，并且一直持有锁，其他方法也就都卡住了。逐句解释和两个实验见上面第 7 条「为什么 channel 要有缓冲」。

```go
// reflector：用假的 API Server 驱动一个 Reflector，观察它往队列里放了什么。对应教程第 05 集。
//
// 运行：go run ./reflector            经典路径：先 List，再从 List 返回的 resourceVersion 开始 Watch
//
//	go run ./reflector -watchlist  v1.36 的默认路径：用一条 watch 流拿到全量数据（不调用 List）
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	clientfeatures "k8s.io/client-go/features"
	"k8s.io/client-go/tools/cache"

	"nodewatcher/internal/fakeapi"
)

func main() {
	watchList := flag.Bool("watchlist", false, "使用 v1.36 默认的流式 List（watch-list）代替 List+Watch")
	flag.Parse()

	// 本演示把 Reflector 接在 DeltaFIFO 上，因为 DeltaFIFO 能清楚地展示"聚合"；真实的 Informer 在 v0.36
	// 默认接的是 RealFIFO（见 deltas 演示的第 5 部分）。WatchListClient 默认开启，这里按参数决定走哪条路径。
	// client-go v0.36 的特性门控只能通过环境变量 KUBE_FEATURE_<名称> 修改，并且必须在第一次读取之前设置。
	if err := os.Setenv("KUBE_FEATURE_WatchListClient", strconv.FormatBool(*watchList)); err != nil {
		panic(err)
	}

	gates := clientfeatures.FeatureGates()
	fmt.Printf("client-go 的特性门控：InOrderInformers=%v（1.36 已锁定） AtomicFIFO=%v UnlockWhileProcessingFIFO=%v WatchListClient=%v\n",
		gates.Enabled(clientfeatures.InOrderInformers), gates.Enabled(clientfeatures.AtomicFIFO),
		gates.Enabled(clientfeatures.UnlockWhileProcessingFIFO), gates.Enabled(clientfeatures.WatchListClient))

	api := fakeapi.NewServer(fakeapi.Node("node-a", true), fakeapi.Node("node-b", true), fakeapi.Node("node-c", false))
	store := cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})
	fifo := cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{KnownObjects: store, EmitDeltaTypeReplaced: true})

	// NewReflectorWithOptions 的四个参数与教程一致：ListerWatcher、期望类型、存放事件的队列、resync 周期。
	reflector := cache.NewReflectorWithOptions(api.ListerWatcher(), &corev1.Node{}, fifo,
		cache.ReflectorOptions{ResyncPeriod: 3 * time.Second})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go reflector.RunWithContext(ctx) // RunWithContext 在自己的 goroutine 里循环执行 ListAndWatch

	// 取事件的函数：Pop 取出一个 key 的一列事件，把它们应用到缓存上，再打印出来。
	pop := func() {
		_, err := fifo.Pop(func(obj interface{}, _ bool) error {
			deltas := obj.(cache.Deltas)
			for _, d := range deltas {
				switch d.Type {
				case cache.Sync, cache.Replaced, cache.Added, cache.Updated:
					if _, exists, _ := store.Get(d.Object); exists {
						_ = store.Update(d.Object)
					} else {
						_ = store.Add(d.Object)
					}
				case cache.Deleted:
					_ = store.Delete(d.Object)
				}
			}
			fmt.Printf("   Pop -> %v\n", describe(deltas))
			return nil
		})
		if err != nil {
			panic(err)
		}
	}
	popN := func(n int) {
		for i := 0; i < n; i++ {
			pop()
		}
	}

	fmt.Println("① Reflector 启动，取得全量数据之后：")
	time.Sleep(500 * time.Millisecond)
	popN(3)
	fmt.Printf("   HasSynced() = %v\n", fifo.HasSynced())

	fmt.Println("② API Server 上发生：node-a 连续被修改 3 次，新增 node-d，删除 node-b")
	for i := 1; i <= 3; i++ {
		api.Modify("node-a", func(n *corev1.Node) { n.Annotations = map[string]string{"touch": fmt.Sprint(i)} })
	}
	api.AddNode(fakeapi.Node("node-d", true))
	api.DeleteNode("node-b")
	time.Sleep(500 * time.Millisecond)
	popN(3) // 队列里有三个 key：node-a（三个事件聚合在一起）、node-d、node-b

	fmt.Println("③ 等待 resync 周期（3 秒）过去：")
	time.Sleep(3 * time.Second)
	popN(3)

	fmt.Println("④ 模拟 watch 断开并且 resourceVersion 过期（410 Gone），Reflector 会重新 List：")
	api.ExpireWatch()
	time.Sleep(3 * time.Second)
	popN(3)
	fmt.Printf("   重新 List 之后缓存里的 key = %v\n", store.ListKeys())
	cancel()

	lists, watches, opts := api.Stats()
	fmt.Printf("⑤ 统计：List 被调用 %d 次，Watch 被调用 %d 次\n", lists, watches)
	for i, o := range opts {
		sendInitial := "false"
		if o.SendInitialEvents != nil && *o.SendInitialEvents {
			sendInitial = "true"
		}
		fmt.Printf("   Watch #%d 的参数：resourceVersion=%q sendInitialEvents=%s resourceVersionMatch=%s allowWatchBookmarks=%v\n",
			i+1, o.ResourceVersion, sendInitial, o.ResourceVersionMatch, o.AllowWatchBookmarks)
	}
}

// describe 把一列事件打印成 "[Replaced rv=1] node-a" 这样的形式。
func describe(deltas cache.Deltas) string {
	parts := make([]string, 0, len(deltas))
	name := ""
	for _, d := range deltas {
		switch obj := d.Object.(type) {
		case *corev1.Node:
			name = obj.Name
			parts = append(parts, fmt.Sprintf("%s rv=%s", d.Type, obj.ResourceVersion))
		case cache.DeletedFinalStateUnknown:
			name = obj.Key
			parts = append(parts, fmt.Sprintf("%s(DeletedFinalStateUnknown)", d.Type))
		default:
			parts = append(parts, string(d.Type))
		}
	}
	return fmt.Sprintf("[%s] %s", strings.Join(parts, ", "), name)
}
```

| 图中的部分 | 代码位置 |
|---|---|
| 创建 Reflector 的四个参数 | `cache.NewReflectorWithOptions(api.ListerWatcher(), &corev1.Node{}, fifo, ...)` |
| 启动，循环执行 List 和 Watch | `go reflector.RunWithContext(ctx)` |
| List 之后队列里的内容 | 输出 ① 的三行 `Replaced` |
| Watch 收到 Added、Modified、Deleted | 输出 ② |
| resync | 输出 ③ 的 `Sync` |
| 410 Gone 之后重新 List | `api.ExpireWatch()` 和输出 ④ |

**先读懂 `reflector/main.go`。** 这个程序启动一个 Reflector，把它接在上面那个假的服务器上，然后按固定的时刻做两件事：让服务器发生变化，查看队列里多了什么。程序里有两个 goroutine，各做各的事：

```
main goroutine（按剧本操作）                        Reflector goroutine
    │                                                  │
    │ go reflector.RunWithContext(ctx) ──────────────▶ │ 启动：List，把 3 个节点写进 fifo，然后开始 Watch
    │                                                  │
    │ 等 500 毫秒                                       │ 等待事件
    │ popN(3)：取出事件，写进 store，打印                 │
    │                                                  │
    │ api.Modify ×3、AddNode、DeleteNode ─────────────▶ │ 从 watch 读到 5 个事件，写进 fifo
    │ 等 500 毫秒                                       │
    │ popN(3)                                          │
    │                                                  │
    │ 等 3 秒                                           │ resync 周期到了：往 fifo 写 Sync 事件
    │ popN(3)                                          │
    │                                                  │
    │ api.ExpireWatch() ─────────────────────────────▶ │ 收到 410：重新 List，写进 fifo，重新 Watch
    │ 等 3 秒                                           │
    │ popN(3)                                          │
    │ cancel() ───────────────────────────────────────▶ │ 退出
    │ api.Stats()：打印统计                              │
```

| 图中的东西 | 是什么 |
|---|---|
| `api` | 假的服务器 |
| `fifo` | 队列。Reflector 往里写，main 用 `Pop` 从里取 |
| `store` | 本地缓存。main 在 `Pop` 里把取出的事件应用到它上面 |
| `reflector` | 被观察的对象。它只做一件事：把服务器的数据搬进 `fifo` |
| `ctx`、`cancel` | 通知 Reflector 退出的开关 |

**逐段说明**

1. **命令行参数和特性门控。**

   ```go
   watchList := flag.Bool("watchlist", false, "...")
   flag.Parse()
   os.Setenv("KUBE_FEATURE_WatchListClient", strconv.FormatBool(*watchList))
   ```

   `flag.Bool` 定义一个命令行参数：带 `-watchlist` 运行时它是 true，不带时是 false。client-go v0.36 的特性门控只能通过环境变量 `KUBE_FEATURE_<名称>` 修改，所以这里用 `os.Setenv` 设置环境变量。它必须在 client-go 第一次读取门控之前设置，所以放在程序的最前面。随后打印四个门控的当前值，用来确认设置已经生效。

2. **创建三个对象。**

   ```go
   api := fakeapi.NewServer(...)
   store := cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})
   fifo := cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{KnownObjects: store, EmitDeltaTypeReplaced: true})
   ```

   - `store` 是本地缓存。`NewIndexer` 的第一个参数决定「用什么当对象的 key」，这里用的是节点名；第二个参数是索引，演示用不到，传空。
   - `fifo` 是队列。`KnownObjects: store` 把缓存告诉队列，队列在两个地方要用到它：`Replace` 时找出「缓存里有、新列表里没有」的对象，给它们发 `Deleted`；`Resync` 时遍历缓存里的每个对象，给它们发 `Sync`。不传的话，`Resync` 什么也不做。
   - `EmitDeltaTypeReplaced: true` 让初次 List 写入队列的事件类型显示为 `Replaced`。不设置的话类型是 `Sync`，和后面 resync 产生的事件分不开。

3. **创建 Reflector，在另一个 goroutine 里启动。**

   ```go
   reflector := cache.NewReflectorWithOptions(api.ListerWatcher(), &corev1.Node{}, fifo,
   	cache.ReflectorOptions{ResyncPeriod: 3 * time.Second})

   ctx, cancel := context.WithCancel(context.Background())
   defer cancel()
   go reflector.RunWithContext(ctx)
   ```

   `NewReflectorWithOptions` 的四个参数：数据从哪里来（假的服务器）、期望的事件类型（`Node`，Reflector 用它检查收到的事件，类型不对的事件被丢弃）、事件写到哪里（`fifo`）、选项（每 3 秒 resync 一次）。

   `context.WithCancel` 产生一对东西：`ctx` 是一个「停止」信号，`cancel` 是发出这个信号的函数。`cancel()` 被调用之后，`ctx.Done()` 这个 channel 被关闭，所有把这个 `ctx` 传进去的函数都能察觉到该停了。

   `go reflector.RunWithContext(ctx)` 前面的 `go` 表示新开一个 goroutine 来运行它，main 不等它，继续往下执行。`RunWithContext` 内部是一个循环：执行一轮 List 和 Watch，这一轮结束后再来一轮，直到 `ctx` 被取消。`defer cancel()` 保证 main 退出之前一定发出停止信号。

4. **`pop` 和 `popN`：查看队列。**

   ```go
   _, err := fifo.Pop(func(obj interface{}, _ bool) error {
   	deltas := obj.(cache.Deltas)
   	for _, d := range deltas {
   		switch d.Type {
   		case cache.Sync, cache.Replaced, cache.Added, cache.Updated:
   			if _, exists, _ := store.Get(d.Object); exists {
   				_ = store.Update(d.Object)
   			} else {
   				_ = store.Add(d.Object)
   			}
   		case cache.Deleted:
   			_ = store.Delete(d.Object)
   		}
   	}
   	fmt.Printf("   Pop -> %v\n", describe(deltas))
   	return nil
   })
   ```

   `pop := func() {...}` 把一个匿名函数赋给变量 `pop`，之后用 `pop()` 调用它。

   `fifo.Pop(处理函数)` 从队列里取出一个 key 的整列事件，交给处理函数。队列是空的时候，`Pop` 停在那里等，直到 Reflector 写入新的内容。处理函数做三件事：

   - 把 `obj` 转换成 `cache.Deltas`。它是事件类型的切片，每个事件是「类型加对象」。
   - 依次把每个事件应用到 `store` 上：对象已经存在就 `Update`，不存在就 `Add`，删除就 `Delete`。Informer 内部的 `processDeltas` 做的就是这件事，这里手写一遍，是为了让每一步都看得见。
   - 打印这一列事件，然后 `return nil` 表示处理成功。

   `popN(n)` 是连续调用 `pop()` n 次。这里每次都是 3，因为队列里一个 key 对应一列事件，而这几个时刻队列里都有 3 个 key。

5. **五步操作。** main 按下面的时间线行动，具体见后面的表。

6. **`describe`：把一列事件打印成一行。**

   ```go
   switch obj := d.Object.(type) {
   case *corev1.Node:
   	name = obj.Name
   	parts = append(parts, fmt.Sprintf("%s rv=%s", d.Type, obj.ResourceVersion))
   case cache.DeletedFinalStateUnknown:
   	name = obj.Key
   	parts = append(parts, fmt.Sprintf("%s(DeletedFinalStateUnknown)", d.Type))
   default:
   	parts = append(parts, string(d.Type))
   }
   ```

   `switch obj := d.Object.(type)` 是按类型分支。`d.Object` 的类型是 `interface{}`，运行时它可能是 `*corev1.Node`，也可能是墓碑 `cache.DeletedFinalStateUnknown`。进入某个分支时，`obj` 已经是那个分支的类型，可以直接用 `obj.Name`。最后用 `strings.Join(parts, ", ")` 把所有事件的文字用逗号连起来，输出 `[Updated rv=4, Updated rv=5, Updated rv=6] node-a` 这样的格式。

**把输出和代码对上。** 下表是不带 `-watchlist` 时，main 的每一步和 Reflector 的动作的对应关系：

| 时刻 | main 做的事 | Reflector 做的事 | fifo 里多了什么 | 对应的输出 |
|---|---|---|---|---|
| 启动 | `go reflector.RunWithContext(ctx)` | 调用 List（第 1 次），把 3 个节点整体写入队列，然后调用 Watch（第 1 次，`resourceVersion=3`） | node-a、node-b、node-c 各一列 `Replaced` | |
| 0.5 秒后 | `popN(3)` | 等待事件 | 被 main 取走 | ① 的三行 |
| 紧接着 | `Modify` 三次、`AddNode`、`DeleteNode` | 从 watch 读到 5 个事件，写入队列 | node-a 一列 3 个 `Updated`；node-d 一列 `Added`；node-b 一列 `Deleted` | |
| 再过 0.5 秒 | `popN(3)` | 等待事件 | 被 main 取走 | ② 的三行 |
| 再过 3 秒 | `popN(3)` | resync 周期到了，调用 `fifo.Resync()` | node-a、node-c、node-d 各一列 `Sync` | ③ 的三行 |
| 紧接着 | `api.ExpireWatch()` | 收到 410，这一轮结束。重新调用 List（第 2 次），整体写入队列，再调用 Watch（第 2 次，`resourceVersion=7`） | node-a、node-c、node-d 各一列 `Replaced` | |
| 再过 3 秒 | `popN(3)`，打印 `store` 里的 key | 等待事件 | 被 main 取走 | ④ 的三行 |
| 最后 | `cancel()`，`api.Stats()` | 退出 | | ⑤ |

程序里的 `time.Sleep` 是在等 Reflector 把事情做完。main 没有办法知道 Reflector 什么时候写完，所以每一步都留出足够长的时间再去取。

**这个程序里出现的 Go 写法。**

| 写法 | 含义 |
|---|---|
| `flag.Bool("watchlist", false, "说明")`、`flag.Parse()` | 定义并解析命令行参数。`Parse` 要放在所有参数都定义完之后 |
| `*watchList` | `flag.Bool` 返回的是指针，用 `*` 取出它指向的值 |
| `os.Setenv("名字", "值")` | 设置环境变量 |
| `ctx, cancel := context.WithCancel(context.Background())` | 创建一个可以取消的 context。`cancel()` 之后，`ctx.Done()` 被关闭，用它来通知其他 goroutine 停止 |
| `defer cancel()` | main 返回时调用 `cancel`，保证一定发出停止信号 |
| `go f()` | 新开一个 goroutine 运行 `f`，不等待它 |
| `pop := func() {...}` | 把匿名函数赋给变量，之后用 `pop()` 调用 |
| `fifo.Pop(func(obj interface{}, _ bool) error {...})` | 把一个函数作为参数传进去，由 `Pop` 在取出事件时调用它 |
| `obj.(cache.Deltas)` | 类型断言：把 `interface{}` 转换成具体类型 |
| `if _, exists, _ := store.Get(...); exists` | 函数返回三个值，只要中间的那个；`if` 可以先执行一条语句再判断 |
| `switch obj := d.Object.(type)` | 按运行时的类型分支，进入分支时 `obj` 已经是对应的类型 |
| `strings.Join(parts, ", ")` | 用分隔符把字符串切片连成一个字符串 |

### 验证

```powershell
go run ./reflector             # 经典路径：List + Watch
go run ./reflector -watchlist  # v1.36 的默认路径
```

经典路径的实际输出（时间上的等待已省略）：

```
client-go 的特性门控：InOrderInformers=true（1.36 已锁定） AtomicFIFO=true UnlockWhileProcessingFIFO=true WatchListClient=false
① Reflector 启动，取得全量数据之后：
   Pop -> [Replaced rv=1] node-a
   Pop -> [Replaced rv=2] node-b
   Pop -> [Replaced rv=3] node-c
   HasSynced() = true
② API Server 上发生：node-a 连续被修改 3 次，新增 node-d，删除 node-b
   Pop -> [Updated rv=4, Updated rv=5, Updated rv=6] node-a
   Pop -> [Added rv=7] node-d
   Pop -> [Deleted rv=2] node-b
③ 等待 resync 周期（3 秒）过去：
   Pop -> [Sync rv=6] node-a
   Pop -> [Sync rv=3] node-c
   Pop -> [Sync rv=7] node-d
④ 模拟 watch 断开并且 resourceVersion 过期（410 Gone），Reflector 会重新 List：
   Pop -> [Replaced rv=6] node-a
   Pop -> [Replaced rv=3] node-c
   Pop -> [Replaced rv=7] node-d
   重新 List 之后缓存里的 key = [node-a node-c node-d]
⑤ 统计：List 被调用 2 次，Watch 被调用 2 次
   Watch #1 的参数：resourceVersion="3" sendInitialEvents=false resourceVersionMatch= allowWatchBookmarks=true
   Watch #2 的参数：resourceVersion="7" sendInitialEvents=false resourceVersionMatch= allowWatchBookmarks=true
```

逐段解释：

- **①** 启动后 Reflector 先 List，把 3 个对象以 `Replaced` 的形式写入队列。第一批数据处理完之前 `HasSynced()` 是 false，之后变为 true。
- **②** node-a 的三次修改在队列里排成一列，一次取出（这是 DeltaFIFO 的聚合行为，详见 1.4）。被删除的 node-b 携带的是它最后一次的状态，RV 是 2。
- **③** 每过一个 resync 周期，缓存里已有的每个对象都收到一个 `Sync` 事件，对象本身没有变化。
- **④** Watch 返回 410 之后，Reflector 重新 List，缓存里的 key 变成 `[node-a node-c node-d]`，node-b 被移除了（key 来自 map，打印的顺序每次运行可能不同）。
- **⑤** 两次 Watch 都是从 List 返回的 RV 开始的，并且都带上了 `allowWatchBookmarks=true`。

watch-list 路径只有最后的统计不同：

```
⑤ 统计：List 被调用 0 次，Watch 被调用 2 次
   Watch #1 的参数：resourceVersion="" sendInitialEvents=true resourceVersionMatch=NotOlderThan allowWatchBookmarks=true
   Watch #2 的参数：resourceVersion="2" sendInitialEvents=true resourceVersionMatch=NotOlderThan allowWatchBookmarks=true
```

List 的调用次数是 0：全量数据是通过带 `sendInitialEvents=true` 的 Watch 请求取得的。

**resync 到底有什么用。** 输出 ③ 里，节点没有任何变化，却每 3 秒出现一遍 `Sync` 事件，对象和之前的完全一样。既然数据没变，这样做有什么意义？

先看 resync 做了什么。到达 resync 周期时，Reflector 调用 `fifo.Resync()`（`delta_fifo.go`）：

```
fifo.Resync()
 │  取出 KnownObjects（也就是本地缓存 store）里的每一个 key
 │  对每个 key：从缓存里取出对象，往队列里放一个 Sync 事件
 │  如果这个对象在队列里已经有事件在排队，就跳过它
 ▼
队列：node-a 的 [Sync]，node-c 的 [Sync]，node-d 的 [Sync]
```

整个过程有三个特点，都和 API Server 无关：

| 特点 | 含义 |
|---|---|
| 只看本地缓存 | Sync 事件里的对象就是缓存里那一份，不是从 API Server 取的新数据 |
| 不产生网络请求 | 不调用 List，也不调用 Watch |
| 缓存里没有的对象不会被投递 | 它只遍历缓存里现有的 key |

所以 resync 的作用不是「同步数据」，而是「让下游把每个对象重新处理一遍」。它不改变数据，改变的是处理的次数。

**resync 在整个流程里的位置。** 把 1.1 节的全景图拿过来看：进入队列的事件有两个来源，一个是 API Server 的变化，另一个是 resync。两者在队列里汇合，之后走同一条路。resync 这条支线自己只有三步：

```
Reflector 里的定时器（每隔 ResyncPeriod 触发一次）
   │
   │  调用队列的 Resync()
   ▼
队列的 Resync()
   │
   │  遍历本地缓存（Indexer）里的每一个对象
   ▼
本地缓存：node-a、node-c、node-d
   │
   │  每个对象生成一个 Sync 事件，放回队列
   ▼
队列：[Sync node-a]、[Sync node-c]、[Sync node-d]
   │
   │  之后与普通事件走同一条路
   ▼
③ Pop ──▶ ④ 写回缓存 ──▶ ⑤ 回调 EventHandler ──▶ ⑥ 放进 WorkQueue ──▶ ⑦ worker 处理
```

对照 `reflector` 演示的输出，每一行来自哪条路：

| 输出 | 来源 |
|---|---|
| ① 三行 `Replaced` | 启动时 List 得到的全量数据，经 ② 进入队列 |
| ② `Updated`、`Added`、`Deleted` | Watch 收到的变化，经 ② 进入队列 |
| ③ 三行 `Sync` | resync |
| ④ 三行 `Replaced` | 410 之后重新取全量数据，又是一次 ① 和 ② |
| ⑤ 统计 | 服务器记录下的 List、Watch 调用次数 |

演示程序里没有 Informer、EventHandler 和 WorkQueue：`pop` 函数做的是 ③ 和 ④，`resync` 程序里的 `reconcile` 做的是 ⑦ 和 ⑧。

**为什么需要「重新处理一遍」。** Watch 只在对象变化时产生事件。如果对象没有变化，但是控制器依赖的别的东西变了，控制器不会收到任何通知。下面的程序演示这种情况：控制器要为每个节点在监控系统里登记一个目标，有人手工把目标删掉了。节点本身没有变化，所以没有事件。

```go
// resync：resync 的作用。事件只在对象变化时产生；resync 让控制器每隔一个周期
// 把缓存里的对象重新检查一遍，哪怕对象没有任何变化。对应教程第 05 集。
//
// 运行：go run ./resync
package main

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"

	"nodewatcher/internal/fakeapi"
)

// monitoring 表示「集群之外的东西」。假设控制器要为每个节点在监控系统里登记一个目标。
// 监控系统不在 Watch 的范围里，它的变化不会产生任何事件。这里用一个 map 代表它。
type monitoring map[string]bool

// reconcile 是控制器对「一个节点」要做的事：保证这个节点的监控目标存在。
func (m monitoring) reconcile(node string, event cache.DeltaType, at string) {
	if m[node] {
		fmt.Printf("%s 收到 %-8s 检查 %-7s：监控目标存在，不需要处理\n", at, event, node)
		return
	}
	m[node] = true
	fmt.Printf("%s 收到 %-8s 检查 %-7s：监控目标不存在，创建它\n", at, event, node)
}

func main() {
	fmt.Println("========== 第一遍：resync 周期为 0（不做 resync） ==========")
	run(0)
	fmt.Println()
	fmt.Println("========== 第二遍：resync 周期为 2 秒 ==========")
	run(2 * time.Second)
}

// run 启动一个 Reflector，模拟「监控目标被手工删除」，然后观察控制器能不能自己恢复。
func run(resyncPeriod time.Duration) {
	started := time.Now()
	api := fakeapi.NewServer(fakeapi.Node("node-a", true))
	store := cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})
	fifo := cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{KnownObjects: store, EmitDeltaTypeReplaced: true})
	reflector := cache.NewReflectorWithOptions(api.ListerWatcher(), &corev1.Node{}, fifo,
		cache.ReflectorOptions{ResyncPeriod: resyncPeriod})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go reflector.RunWithContext(ctx)

	mon := monitoring{}
	// at 返回「启动之后过了多久」，精确到 0.5 秒。
	at := func() string { return time.Since(started).Round(500 * time.Millisecond).String() }

	// process 取出一列事件，应用到缓存上，然后对每个节点做一次检查。
	// 队列是空的时候，Pop 会一直等。
	process := func() {
		_, err := fifo.Pop(func(obj interface{}, _ bool) error {
			for _, d := range obj.(cache.Deltas) {
				switch d.Type {
				case cache.Sync, cache.Replaced, cache.Added, cache.Updated:
					if _, exists, _ := store.Get(d.Object); exists {
						_ = store.Update(d.Object)
					} else {
						_ = store.Add(d.Object)
					}
				case cache.Deleted:
					_ = store.Delete(d.Object)
				}
				if node, ok := d.Object.(*corev1.Node); ok {
					mon.reconcile(node.Name, d.Type, at())
				}
			}
			return nil
		})
		if err != nil {
			panic(err)
		}
	}

	process() // 启动时的全量数据

	delete(mon, "node-a")
	fmt.Printf("%s 有人在监控系统里手工删除了 node-a 的目标。节点本身没有变化，不会产生事件\n", at())

	if resyncPeriod == 0 {
		time.Sleep(5 * time.Second)
		fmt.Printf("%s 结果：监控目标%s\n", at(), state(mon, "node-a"))
	} else {
		for i := 0; i < 2; i++ {
			time.Sleep(resyncPeriod)
			process()
		}
		fmt.Printf("%s 结果：监控目标%s\n", at(), state(mon, "node-a"))
	}
	cancel()
}

func state(m monitoring, node string) string {
	if m[node] {
		return "存在"
	}
	return "不存在"
}
```

```powershell
go run ./resync
```

实际输出（时间是从启动算起的）：

```
========== 第一遍：resync 周期为 0（不做 resync） ==========
0s 收到 Replaced 检查 node-a ：监控目标不存在，创建它
0s 有人在监控系统里手工删除了 node-a 的目标。节点本身没有变化，不会产生事件
5s 结果：监控目标不存在

========== 第二遍：resync 周期为 2 秒 ==========
0s 收到 Replaced 检查 node-a ：监控目标不存在，创建它
0s 有人在监控系统里手工删除了 node-a 的目标。节点本身没有变化，不会产生事件
2s 收到 Sync     检查 node-a ：监控目标不存在，创建它
4s 收到 Sync     检查 node-a ：监控目标存在，不需要处理
4s 结果：监控目标存在
```

两遍运行用的是同一个控制器，唯一的区别是 `ResyncPeriod`：

| | 第一遍：周期为 0 | 第二遍：周期为 2 秒 |
|---|---|---|
| 监控目标被手工删除之后 | 没有事件，控制器不知道 | 没有事件，控制器同样不知道 |
| 之后发生了什么 | 什么都不发生 | 每隔 2 秒收到一次 `Sync`，检查时发现目标不存在，重新创建 |
| 结果 | 目标一直不存在 | 2 秒之后恢复 |

第二遍里 4 秒时的那次 `Sync` 也触发了检查，只是目标已经存在，所以没有动作。这就是 resync 的代价：每个周期，缓存里的每个对象都要被检查一次，即使什么都没变。

**它能修复什么，不能修复什么**

| 情况 | resync 能修复吗 | 原因 |
|---|---|---|
| 控制器处理某个对象时失败了，而对象之后没有再变化 | 能 | 下一次 resync 会把这个对象重新交给控制器 |
| 控制器依赖的外部系统被手工改动，对象没有变化 | 能 | 同上，重新处理时会发现不一致 |
| 控制器处理某个对象时崩溃了，重启之前这个对象的变化已经错过 | 能 | 重启后第一次 List 会拿到全部对象，不依赖 resync |
| API Server 发出的变化事件在途中丢失 | 不能 | resync 投递的是缓存里的旧对象，丢失的变化不在缓存里。这种情况由 Reflector 重新 List 或重新建立 Watch 来修复 |
| 本地缓存里的某个对象被意外删除 | 不能 | resync 只投递缓存里现有的对象 |
| 本地缓存里的数据被改坏了 | 不能 | resync 投递的就是这份被改坏的数据 |

后三种情况的共同点是「缓存里的数据本身错了」，修复它们必须重新从 API Server 取数据，也就是回到 1.3 节流程图里的 List 和 Watch。resync 管的是「数据是对的，但处理没有完成」。

**周期怎么设**

| 写法 | 效果 |
|---|---|
| `ResyncPeriod: 0`（默认值） | 不做 resync。只有对象变化时才有事件 |
| `ResyncPeriod: 30 * time.Second` | 每 30 秒把缓存里的对象重新投递一遍 |
| 周期设得很短 | 缓存里的对象越多、周期越短，每秒要重复处理的次数越多。client-go 对 SharedInformer 规定最小是 1 秒 |

周期是「每类对象检查一遍的间隔」。有 10000 个节点、周期是 10 秒时，平均每秒要重复处理 1000 个对象，即使它们都没有变化。

控制器内部通常还有一层 WorkQueue（1.7 节），它会把积压的重复通知合并成一个。我验证过这一点：resync 周期 1 秒，worker 每次处理要 2.5 秒，8 秒内 EventHandler 被调用了 9 次，worker 实际只处理了 3 次。所以 resync 带来的重复处理不会原样压到控制器上：同一个对象处理完之前到达的重复通知，都只算一次。

## 1.4 DeltaFIFO：按对象聚合事件（第 06 集）

### 原理

课程第 06 集先列出了 `Store` 接口的六种实现，再讲 DeltaFIFO。

| 实现 | 内部结构 | 用途 |
|---|---|---|
| `cache` | `threadSafeMap` | 最常用的本地缓存，由 Indexer 使用（1.5 节） |
| `UndeltaStore` | `cache` | 数据变化时把当前完整状态推送给一个回调 |
| `FIFO` | 自己的 `items` | 每个对象只保留最新状态，按先进先出处理 |
| `DeltaFIFO` | `items map[string]Deltas` + `queue []string` | 本节的内容 |
| `Heap` | 堆 | 优先级队列 |
| `ExpirationCache` | `threadSafeMap` | 带过期时间的缓存 |

**DeltaFIFO 适合的场景**（课程讲义的四点）：

1. 每个对象的变化最多处理一次。
2. 处理一个对象时，希望知道它从上次处理到现在发生了哪些变化。
3. 对象被删除之后，仍然需要处理它（例如清理相关资源）。
4. 需要周期性地重新处理所有对象。

**内部结构**（课程讲义里的定义，v0.36 的字段相同）：

```
DeltaFIFO
├── items         map[string]Deltas      key → 这个对象的一列事件
│     "node-a"  →  [Added rv=10, Updated rv=11, Updated rv=12]
│     "node-b"  →  [Added rv=13]
│
├── queue         []string               key 的排队顺序
│     ["node-a", "node-b"]
│
├── keyFunc       KeyFunc                由对象算出 key，默认是 名字空间/名字
│
└── knownObjects  KeyListerGetter        指向 Indexer，用来知道"缓存里已经有哪些对象"
```

有三个要点。

**要点一：`items` 的值是一列事件，不是单个对象。** 同一个对象在队列里等待期间又发生了变化，新的事件追加到这一列的末尾。消费者一次取走整列，所以既能看到中间发生过什么，又只需要处理一次。

**要点二：`queue` 里每个 key 只出现一次。** 一个 key 第一次有事件时被加到 `queue` 的末尾；之后再有事件，只追加到 `items[key]`，不重复排队。

**要点三：`Delete` 需要借助 `knownObjects` 判断对象是否存在。** 见下面的去重规则。

写入事件的核心代码是 `delta_fifo.go` 里的 `queueActionInternalLocked`：

```go
oldDeltas := f.items[id]
newDeltas := append(oldDeltas, Delta{actionType, obj})
newDeltas = dedupDeltas(newDeltas)

if len(newDeltas) > 0 {
	if _, exists := f.items[id]; !exists {
		f.queue = append(f.queue, id)   // 这个 key 第一次出现，排到队列末尾
	}
	f.items[id] = newDeltas
	f.cond.Broadcast()
}
```

**事件的五种类型**

| 类型 | 什么时候产生 | 消费者通常做什么 |
|---|---|---|
| `Added` | Watch 收到新对象 | 写入缓存，调用 `OnAdd` |
| `Updated` | Watch 收到对象被修改 | 更新缓存，调用 `OnUpdate` |
| `Deleted` | Watch 收到删除事件，或者重新 List 时发现对象不见了 | 从缓存删除，调用 `OnDelete` |
| `Replaced` | List 的结果，以及每次重新 List 的结果 | 缓存里有就更新，没有就加入 |
| `Sync` | 定时 resync | 重新处理一遍，缓存内容不变 |

**去重规则**（`dedupDeltas`）：只合并**连续的两个删除事件**，保留信息更完整的那个。其他相邻的事件不会合并。另外，对一个从未出现过的对象调用 `Delete()` 不会产生任何事件。

**消费：`Pop`**。`Pop` 从 `queue` 取出第一个 key，把它对应的一整列事件交给处理函数，然后把它们从队列里删除。处理函数运行期间持有锁，所以可以在里面安全地更新缓存。如果处理失败，需要调用方自己把事件重新放回去。

**`Replace`：处理 List 的结果。** 它做三件事：

1. 列表里的每个对象产生一个 `Replaced` 事件。
2. 缓存里有、但列表里没有的对象，产生一个 `Deleted` 事件。因为可能错过了它的删除事件，事件里的对象被包装成 `DeletedFinalStateUnknown`（通常叫「墓碑」），表示这是最后已知的状态。
3. 记录第一批数据的数量。第一批数据全部被消费之后，`HasSynced()` 才返回 true。

**生产者和消费者**（课程讲义的总结）：事件的来源是 Reflector 的 List、Watch 和 Resync；消费者一侧负责刷新本地缓存，并通知我们注册的事件处理函数。

**v1.36 的默认行为：RealFIFO。** client-go v0.36 的特性门控 `InOrderInformers` 已经 GA 并被锁定，Informer 内部默认不再使用 DeltaFIFO，而是使用 `the_real_fifo.go` 里的 `RealFIFO`。两者的区别：

| | DeltaFIFO（课程内容） | RealFIFO（v0.36 默认） |
|---|---|---|
| 内部结构 | `items map[string]Deltas` + `queue []string` | `items []Delta`，一个普通的切片 |
| 聚合 | 同一个 key 的事件排成一列，一次取出 | 不聚合，每个事件单独排队、单独处理 |
| List 的结果 | 每个对象一个 `Replaced` | 开启 `AtomicFIFO` 时整批只有**一个** `ReplacedAll` 事件 |
| resync | 每个对象一个 `Sync` | 整批只有**一个** `SyncAll` 事件 |
| Bookmark | 不进入队列 | 作为一个 `Bookmark` 事件进入队列，用来更新缓存记录的 RV |
| 处理事件时 | 持有锁 | 开启 `UnlockWhileProcessingFIFO` 时可以暂时释放锁，Reflector 能继续写入 |

对我们写代码的人来说，这两个变化是能观察到的：

- 对同一个对象的连续修改，EventHandler 会分别收到多次 `OnUpdate`，而不是合并成一次。
- 「一批对象一起生效」有了保证：`ReplacedAll` 要么整批写入缓存，要么都不写。

DeltaFIFO 仍然可以在自己的程序里直接使用（下面的演示程序就是这样做的），它也是理解 Informer 工作方式的最好模型。

### 代码

```go
// deltas：直接操作 DeltaFIFO，观察它如何"按 key 聚合事件"。对应教程第 06 集。
//
// 运行：go run ./deltas
package main

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

func main() {
	// ---------- 第 1 部分：同一个 key 的多次变化排成一列，一次 Pop 全部取走 ----------
	store := newStore()
	fifo := newDeltaFIFO(store)

	fmt.Println("① 依次压入 5 个事件：node-a 改了 3 次，node-b 新增 1 次，node-a 又改 1 次")
	fifo.Add(node("node-a", "10"))
	fifo.Update(node("node-a", "11"))
	fifo.Update(node("node-a", "12"))
	fifo.Add(node("node-b", "13"))
	fifo.Update(node("node-a", "14"))

	fmt.Println("② Pop 的结果（每次取走一个 key 的整列事件）：")
	popAll(fifo, store)

	// ---------- 第 2 部分：删除事件的去重，以及"没见过的对象"的删除会被忽略 ----------
	fmt.Println("③ 新增 node-a 后连续删除两次，再删除一个从没出现过的 node-x")
	fifo = newDeltaFIFO(store)
	fifo.Add(node("node-a", "20"))
	fifo.Delete(node("node-a", "21"))
	fifo.Delete(node("node-a", "21"))
	fifo.Delete(node("node-x", "22")) // 缓存里没有 node-x，这次删除不会被排队
	fmt.Println("④ Pop 的结果：")
	popAll(fifo, store)

	// ---------- 第 3 部分：Replace（初次 List 和重新 List 都走这里） ----------
	fmt.Println("⑤ 缓存里有 a、b、c 三个对象，Replace 传入的新列表只有 b、c")
	store = newStore()
	_ = store.Add(node("node-a", "30"))
	_ = store.Add(node("node-b", "31"))
	_ = store.Add(node("node-c", "32"))
	fifo = newDeltaFIFO(store)
	fmt.Printf("⑥ 第一批数据压入前，HasSynced() = %v\n", fifo.HasSynced())
	_ = fifo.Replace([]interface{}{node("node-b", "40"), node("node-c", "41")}, "41")
	fmt.Printf("   Replace 之后、还没消费，HasSynced() = %v\n", fifo.HasSynced())
	fmt.Println("⑦ Pop 的结果（node-a 不在新列表里，收到的是带墓碑的 Deleted）：")
	popAll(fifo, store)
	fmt.Printf("⑧ 第一批数据消费完，HasSynced() = %v；缓存里剩下的 key = %v\n", fifo.HasSynced(), store.ListKeys())

	// ---------- 第 4 部分：Resync（定时把缓存里的对象重新投递一遍） ----------
	fmt.Println("⑨ 调用 Resync()：")
	_ = fifo.Resync()
	fmt.Println("⑩ Pop 的结果：")
	popAll(fifo, store)

	// ---------- 第 5 部分：v1.36 默认 Informer 实际使用的 RealFIFO ----------
	fmt.Println("⑪ 同样是 Replace，换成 RealFIFO（v0.36 默认 Informer 使用的队列，开启原子事件）：")
	real := cache.NewRealFIFOWithOptions(cache.RealFIFOOptions{
		AtomicEvents:          true,
		UnlockWhileProcessing: true,
		EmitDeltaTypeBookmark: true,
	})
	_ = real.Replace([]interface{}{node("node-b", "50"), node("node-c", "51")}, "51")
	_ = real.Add(node("node-d", "52"))
	_ = real.Update(node("node-d", "53"))
	_ = real.Delete(node("node-d", "53"))
	_ = real.Bookmark("54")
	_ = real.Resync()
	fmt.Println("⑫ Pop 的结果（Replace 和 Resync 各自只产生一个事件，其余每个操作一个事件）：")
	popAll(real, nil)
}

// newStore 返回 Indexer，DeltaFIFO 通过 KnownObjects 知道"缓存里已经有哪些对象"。
func newStore() cache.Indexer {
	return cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})
}

// newDeltaFIFO 创建一个 DeltaFIFO，并把它和缓存 store 关联起来。
func newDeltaFIFO(store cache.Indexer) *cache.DeltaFIFO {
	return cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{
		KnownObjects:          store,
		EmitDeltaTypeReplaced: true,
	})
}

func node(name, rv string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: rv}}
}

// popAll 取出队列里当前积压的全部条目。队列空闲超过 idle 就关闭它并返回，
// 所以每个部分都使用新建的队列。取出事件的同时把它应用到缓存 store 上，
// 这正是 Informer 内部 processDeltas 所做的事（store 为 nil 时只观察队列）。
func popAll(q interface {
	Pop(cache.PopProcessFunc) (interface{}, error)
	Close()
}, store cache.Indexer) {
	idle := 300 * time.Millisecond
	timer := time.NewTimer(idle)
	done := make(chan struct{})
	var lines []string
	go func() {
		defer close(done)
		for {
			_, err := q.Pop(func(obj interface{}, _ bool) error {
				deltas := obj.(cache.Deltas)
				if store != nil {
					applyToStore(deltas, store)
				}
				lines = append(lines, formatDeltas(deltas))
				return nil
			})
			if err != nil {
				return
			}
			timer.Reset(idle)
		}
	}()
	<-timer.C
	q.Close()
	<-done
	if len(lines) == 0 {
		fmt.Println("   （队列为空）")
	}
	for _, line := range lines {
		fmt.Println("   " + line)
	}
}

// applyToStore 把一列事件按时间顺序应用到缓存上：与 client-go 的 processDeltas 逻辑一致。
func applyToStore(deltas cache.Deltas, store cache.Indexer) {
	for _, d := range deltas {
		switch d.Type {
		case cache.Sync, cache.Replaced, cache.Added, cache.Updated:
			if _, exists, _ := store.Get(d.Object); exists {
				_ = store.Update(d.Object)
			} else {
				_ = store.Add(d.Object)
			}
		case cache.Deleted:
			_ = store.Delete(d.Object)
		}
	}
}

// formatDeltas 把一次 Pop 取到的内容打印成一行，例如 "[Updated rv=11, Updated rv=12] node-a"。
func formatDeltas(deltas cache.Deltas) string {
	if len(deltas) == 1 {
		switch obj := deltas[0].Object.(type) {
		case cache.ReplacedAllInfo:
			names := make([]string, 0, len(obj.Objects))
			for _, o := range obj.Objects {
				names = append(names, o.(*corev1.Node).Name)
			}
			return fmt.Sprintf("一次 Pop 取到 1 个事件：[ReplacedAll rv=%s 对象=%v]", obj.ResourceVersion, names)
		case cache.BookmarkInfo:
			return fmt.Sprintf("一次 Pop 取到 1 个事件：[Bookmark rv=%s]", obj.ResourceVersion)
		case cache.SyncAllInfo:
			return "一次 Pop 取到 1 个事件：[SyncAll]"
		}
	}

	types := make([]string, 0, len(deltas))
	name := ""
	for _, d := range deltas {
		types = append(types, string(d.Type))
		switch obj := d.Object.(type) {
		case *corev1.Node:
			name = obj.Name
			types[len(types)-1] += " rv=" + obj.ResourceVersion
		case cache.DeletedFinalStateUnknown:
			name = obj.Key
			types[len(types)-1] += "(DeletedFinalStateUnknown)"
		}
	}
	return fmt.Sprintf("一次 Pop 取到 %d 个事件：%v  key=%s", len(deltas), types, name)
}
```

| 图中的部分 | 代码位置 | 输出 |
|---|---|---|
| 创建 DeltaFIFO，关联缓存 | `newDeltaFIFO` | |
| 同一个 key 的多次变化排成一列 | 第 1 部分 | ② |
| 删除事件的去重 | 第 2 部分 | ④ |
| `Replace`、墓碑、`HasSynced` | 第 3 部分 | ⑥⑦⑧ |
| `Resync` | 第 4 部分 | ⑩ |
| RealFIFO 的对比 | 第 5 部分 | ⑫ |

### 验证

```powershell
go run ./deltas
```

实际输出：

```
① 依次压入 5 个事件：node-a 改了 3 次，node-b 新增 1 次，node-a 又改 1 次
② Pop 的结果（每次取走一个 key 的整列事件）：
   一次 Pop 取到 4 个事件：[Added rv=10 Updated rv=11 Updated rv=12 Updated rv=14]  key=node-a
   一次 Pop 取到 1 个事件：[Added rv=13]  key=node-b
③ 新增 node-a 后连续删除两次，再删除一个从没出现过的 node-x
④ Pop 的结果：
   一次 Pop 取到 2 个事件：[Added rv=20 Deleted rv=21]  key=node-a
⑤ 缓存里有 a、b、c 三个对象，Replace 传入的新列表只有 b、c
⑥ 第一批数据压入前，HasSynced() = false
   Replace 之后、还没消费，HasSynced() = false
⑦ Pop 的结果（node-a 不在新列表里，收到的是带墓碑的 Deleted）：
   一次 Pop 取到 1 个事件：[Replaced rv=40]  key=node-b
   一次 Pop 取到 1 个事件：[Replaced rv=41]  key=node-c
   一次 Pop 取到 1 个事件：[Deleted(DeletedFinalStateUnknown)]  key=node-a
⑧ 第一批数据消费完，HasSynced() = true；缓存里剩下的 key = [node-b node-c]
⑨ 调用 Resync()：
⑩ Pop 的结果：
   一次 Pop 取到 1 个事件：[Sync rv=40]  key=node-b
   一次 Pop 取到 1 个事件：[Sync rv=41]  key=node-c
⑪ 同样是 Replace，换成 RealFIFO（v0.36 默认 Informer 使用的队列，开启原子事件）：
⑫ Pop 的结果（Replace 和 Resync 各自只产生一个事件，其余每个操作一个事件）：
   一次 Pop 取到 1 个事件：[ReplacedAll rv=51 对象=[node-b node-c]]
   一次 Pop 取到 1 个事件：[Added rv=52]  key=node-d
   一次 Pop 取到 1 个事件：[Updated rv=53]  key=node-d
   一次 Pop 取到 1 个事件：[Deleted rv=53]  key=node-d
   一次 Pop 取到 1 个事件：[Bookmark rv=54]
   一次 Pop 取到 1 个事件：[SyncAll]
```

- **②** node-a 的四个事件（三次修改中的三次加上开头的新增）被一次 `Pop` 取走；node-b 是另一个 key，单独取出。
- **④** 两次 `Delete` 合并成了一个；node-x 从未出现，它的删除被忽略。
- **⑥⑧** `HasSynced()` 在第一批数据被消费之后才变成 true，这就是 `WaitForCacheSync` 等待的条件。
- **⑦** node-a 不在新的列表里，收到的是一个墓碑事件。
- **⑩** resync 给缓存里的每个对象产生一个 `Sync` 事件。两个对象的先后顺序每次运行可能不同。
- **⑫** RealFIFO 下，`Replace` 只产生一个 `ReplacedAll`，`Resync` 只产生一个 `SyncAll`，新增、修改、删除各产生一个事件，不聚合。

## 1.5 Indexer 与 Cache：带索引的本地缓存（第 07 集）

### 原理

课程第 07 集的内容是：`cache` 把数据存放在 `threadSafeMap` 里，`Indexer` 在 `Store` 接口的基础上增加了按索引查询的能力。

`Indexer` 接口（v0.36 与讲义相同）：

```go
type Indexer interface {
	Store
	Index(indexName string, obj interface{}) ([]interface{}, error)
	IndexKeys(indexName, indexedValue string) ([]string, error)
	ListIndexFuncValues(indexName string) []string
	ByIndex(indexName, indexedValue string) ([]interface{}, error)
	GetIndexers() Indexers
	AddIndexers(newIndexers Indexers) error
}
```

**三种与索引有关的类型**（课程讲义的定义）：

```go
// 索引值 → 这个索引值下所有对象的 key 集合
type Index map[string]sets.String

// 索引名 → 计算索引值的函数
type Indexers map[string]IndexFunc

// 索引名 → 这个索引下所有的 Index
type Indices map[string]Index
```

v0.36 里 `sets.String` 改名为 `sets.Set[string]`，含义不变。

**缓存里实际存放的三样东西：**

```
Indexer（由 cache 实现，内部委托给 threadSafeMap）
├── items      对象的 key → 对象
│     "gpu-01" → *corev1.Node
│     "gpu-02" → *corev1.Node
│
├── indexers   索引名 → IndexFunc（计算一个对象的索引值）
│     "ready"  → readyIndexFunc
│
└── indices    索引名 → 索引值 → 对象 key 的集合
      "ready"  → "True"   → {gpu-01}
                  "False"  → {gpu-02, gpu-03}
```

**建立索引：`IndexFunc`。** 它的输入是一个对象，输出这个对象应该出现在哪些索引值下。例如按 Ready 状态建索引时，一个 Ready 的节点返回 `["True"]`。

**查询：`ByIndex`。** `ByIndex("ready", "True")` 的执行过程是：

1. 找到索引 `"ready"`。
2. 取出索引值 `"True"` 对应的 key 集合。
3. 用每个 key 到 `items` 里取出对象。

代价只与**结果的数量**有关。不用索引时只能遍历 `items` 里的每个对象再逐个判断，代价与**缓存的大小**有关。

**更新索引：`updateIndices`。** 对象每次新增、修改、删除，缓存都会同步修改索引。以「gpu-02 从 Ready 变成 NotReady」为例：

```
修改前：  indices["ready"]["True"]  = {gpu-01, gpu-02}
          indices["ready"]["False"] = {gpu-03}

indexer.Update(gpu-02 的新状态) 执行：
  1. 用旧对象计算索引值：["True"]
  2. 用新对象计算索引值：["False"]
  3. 两个值不同，于是：
       从 indices["ready"]["True"]  里删除 gpu-02
       向   indices["ready"]["False"] 里加入 gpu-02

修改后：  indices["ready"]["True"]  = {gpu-01}
          indices["ready"]["False"] = {gpu-02, gpu-03}
```

对应的源码是 `thread_safe_store.go` 里的 `updateSingleIndex`。它先比较新旧索引值，相同就直接返回（这是最常见的情况，例如节点修改了注解但 Ready 状态没变）；不同时先从旧的索引值里删除，再加入新的索引值。如果一个索引值下的集合变空，这个集合本身也会被删除，避免内存慢慢增长。

### 代码

```go
// indexer：观察 Indexer 内部的三张表，以及"按字段查询"为什么快。对应教程第 07 集。
//
// 运行：go run ./indexer
package main

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

// readyIndexFunc 是 IndexFunc：输入一个对象，输出它在"ready"索引下应该出现的索引值。
func readyIndexFunc(obj interface{}) ([]string, error) {
	node := obj.(*corev1.Node)
	status := string(corev1.ConditionUnknown)
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			status = string(cond.Status)
		}
	}
	return []string{status}, nil
}

// nodeNameIndexFunc 按 Pod 的 spec.nodeName 建索引，第 4 章的 GPU Defragmenter 用的就是它。
func nodeNameIndexFunc(obj interface{}) ([]string, error) {
	return []string{obj.(*corev1.Pod).Spec.NodeName}, nil
}

// gpuIndexFunc 给"申请了 GPU 的 Pod"建索引：申请了的索引值是 true，否则是 false。
func gpuIndexFunc(obj interface{}) ([]string, error) {
	pod := obj.(*corev1.Pod)
	for i := range pod.Spec.Containers {
		if _, ok := pod.Spec.Containers[i].Resources.Requests["nvidia.com/gpu"]; ok {
			return []string{"true"}, nil
		}
	}
	return []string{"false"}, nil
}

func main() {
	// ---------- 第 1 部分：三张表长什么样 ----------
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{"ready": readyIndexFunc})
	for _, n := range []*corev1.Node{node("gpu-01", true), node("gpu-02", true), node("gpu-03", false)} {
		_ = indexer.Add(n)
	}

	fmt.Println("① 放入 3 个节点之后，索引里的内容：")
	showIndex(indexer, "ready")

	// ---------- 第 2 部分：对象变化时，索引如何跟着变 ----------
	fmt.Println("② gpu-02 变成 NotReady，调用 indexer.Update()：")
	changed := node("gpu-02", false)
	changed.ResourceVersion = "8"
	_ = indexer.Update(changed)
	showIndex(indexer, "ready")

	fmt.Println("③ 删除 gpu-03，调用 indexer.Delete()：")
	_ = indexer.Delete(node("gpu-03", false))
	showIndex(indexer, "ready")

	// ---------- 第 3 部分：按索引查询与全量遍历的对比 ----------
	fmt.Println("④ 放入 5 万个 Pod：分布在 20 个节点上，其中 20 个申请了 GPU。每种查法重复 20 次取平均：")
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		"spec.nodeName": nodeNameIndexFunc,
		"requests-gpu":  gpuIndexFunc,
		"namespace":     cache.MetaNamespaceIndexFunc,
	})
	for i := 0; i < 50000; i++ {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%05d", i), Namespace: "default"},
			Spec:       corev1.PodSpec{NodeName: fmt.Sprintf("node-%02d", i%20)},
		}
		if i%2500 == 0 { // 每个节点上一个
			pod.Spec.Containers = []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			}}}
		}
		_ = pods.Add(pod)
	}

	// 查询条件一：某个节点上的 Pod，命中 2500 个（占 5%）。
	byIndex := average(20, func() {
		got, err := pods.ByIndex("spec.nodeName", "node-07")
		if err != nil || len(got) != 2500 {
			panic(fmt.Sprint(len(got), err))
		}
	})
	byScan := average(20, func() {
		var n int
		for _, item := range pods.List() {
			if item.(*corev1.Pod).Spec.NodeName == "node-07" {
				n++
			}
		}
		if n != 2500 {
			panic(n)
		}
	})
	fmt.Printf("   查询 node-07 上的 Pod（命中 2500 个）\n")
	fmt.Printf("     ByIndex(\"spec.nodeName\", \"node-07\")  平均每次 %v\n", byIndex)
	fmt.Printf("     List() 之后逐个比较 spec.nodeName    平均每次 %v，是索引的 %.0f 倍\n", byScan, float64(byScan)/float64(byIndex))

	// 查询条件二：申请了 GPU 的 Pod，只命中 20 个（占 0.04%）。
	byIndex = average(20, func() {
		got, err := pods.ByIndex("requests-gpu", "true")
		if err != nil || len(got) != 20 {
			panic(fmt.Sprint(len(got), err))
		}
	})
	byScan = average(20, func() {
		var n int
		for _, item := range pods.List() {
			pod := item.(*corev1.Pod)
			for i := range pod.Spec.Containers {
				if _, ok := pod.Spec.Containers[i].Resources.Requests["nvidia.com/gpu"]; ok {
					n++
					break
				}
			}
		}
		if n != 20 {
			panic(n)
		}
	})
	fmt.Printf("   查询申请了 GPU 的 Pod（命中 20 个）\n")
	fmt.Printf("     ByIndex(\"requests-gpu\", \"true\")      平均每次 %v\n", byIndex)
	fmt.Printf("     List() 之后逐个检查 requests           平均每次 %v，是索引的 %.0f 倍\n", byScan, float64(byScan)/float64(byIndex))

	// 内置的 namespace 索引同样可用。
	inBatch, _ := pods.ByIndex("namespace", "default")
	fmt.Printf("   ByIndex(\"namespace\", \"default\")        查到 %d 个\n", len(inBatch))

	// ---------- 第 4 部分：查询没有注册过的索引会报错 ----------
	_, err := pods.ByIndex("status.phase", "Running")
	fmt.Printf("⑤ 查询没有注册的索引：%v\n", err)
}

// average 运行 f 共 n 次，返回平均耗时。
func average(n int, f func()) time.Duration {
	var total time.Duration
	for i := 0; i < n; i++ {
		started := time.Now()
		f()
		total += time.Since(started)
	}
	return total / time.Duration(n)
}

// showIndex 打印某个索引下所有的"索引值 -> 对象 key 集合"。
func showIndex(indexer cache.Indexer, name string) {
	for _, value := range indexer.ListIndexFuncValues(name) {
		keys, _ := indexer.IndexKeys(name, value)
		fmt.Printf("   indices[%q][%q] = %v\n", name, value, keys)
	}
	fmt.Printf("   items 里的 key = %v\n", indexer.ListKeys())
}

func node(name string, ready bool) *corev1.Node {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}},
	}
}
```

| 图中的部分 | 代码位置 |
|---|---|
| 建立索引的 `IndexFunc` | `readyIndexFunc`、`nodeNameIndexFunc`、`gpuIndexFunc` |
| 创建带索引的缓存 | `cache.NewIndexer(..., cache.Indexers{...})` |
| 三样东西的内容 | `showIndex` 里的 `ListIndexFuncValues`、`IndexKeys`、`ListKeys` |
| 修改对象时索引的变化 | 第 2、3 部分 |
| `ByIndex` 与遍历的对比 | 第 3 部分 |

### 验证

```powershell
go run ./indexer
```

实际输出：

```
① 放入 3 个节点之后，索引里的内容：
   indices["ready"]["True"] = [gpu-01 gpu-02]
   indices["ready"]["False"] = [gpu-03]
   items 里的 key = [gpu-01 gpu-02 gpu-03]
② gpu-02 变成 NotReady，调用 indexer.Update()：
   indices["ready"]["True"] = [gpu-01]
   indices["ready"]["False"] = [gpu-02 gpu-03]
   items 里的 key = [gpu-01 gpu-02 gpu-03]
③ 删除 gpu-03，调用 indexer.Delete()：
   indices["ready"]["True"] = [gpu-01]
   indices["ready"]["False"] = [gpu-02]
   items 里的 key = [gpu-01 gpu-02]
④ 放入 5 万个 Pod：分布在 20 个节点上，其中 20 个申请了 GPU。每种查法重复 20 次取平均：
   查询 node-07 上的 Pod（命中 2500 个）
     ByIndex("spec.nodeName", "node-07")  平均每次 50.015µs
     List() 之后逐个比较 spec.nodeName    平均每次 1.57667ms，是索引的 32 倍
   查询申请了 GPU 的 Pod（命中 20 个）
     ByIndex("requests-gpu", "true")      平均每次 49.975µs
     List() 之后逐个检查 requests           平均每次 1.327525ms，是索引的 27 倍
   ByIndex("namespace", "default")        查到 50000 个
⑤ 查询没有注册的索引：Index with name status.phase does not exist
```

- **②③** 对象修改、删除之后，索引同步变化；`items` 里的 key 只在删除时减少。
- **④** 两种查询使用索引都只需约 50 微秒，遍历需要 1.3 到 1.6 毫秒（具体数字随机器不同）。索引的耗时与缓存里有多少对象无关。
- **⑤** 使用没有注册过的索引会直接报错，所以索引必须在 Informer 启动之前注册。

**在 controller-runtime 里对应的写法**（第 4 章会用到）：

```go
// 注册索引
mgr.GetFieldIndexer().IndexField(ctx, &corev1.Pod{}, "spec.nodeName",
	func(obj client.Object) []string { return []string{obj.(*corev1.Pod).Spec.NodeName} })

// 按索引查询
r.List(ctx, &podList, client.MatchingFields{"spec.nodeName": node.Name})
```

`IndexField` 内部调用的仍然是本节的 `informer.AddIndexers`，索引名是 `field:spec.nodeName`；`MatchingFields` 内部调用的仍然是 `ByIndex`（见 controller-runtime 的 `cache/informer_cache.go` 和 `cache/internal/cache_reader.go`）。

## 1.6 SharedInformer：一个缓存，多个使用者（第 08 集）

### 原理

课程第 08 集把 SharedInformer 的职责分成两类：

1. **缓存**：保存我们关注的资源的最新状态。为此它创建 Indexer、DeltaFIFO 和 Controller（Controller 内部创建 Reflector）。
2. **通知**：资源变化时调用我们注册的处理方法。为此它创建 `sharedProcessor`，并由它管理所有注册的 EventHandler。

**创建 Informer 的三种方式**（课程讲义）：

| 方式 | 说明 |
|---|---|
| `NewSharedIndexInformer` | 最基本的创建方法，本章的 `shared` 演示程序使用它 |
| `NewDeploymentInformer` 这类方法 | 为每种内置资源生成的便捷方法，内部调用上一个 |
| `NewSharedInformerFactory` | 工厂。内部用一个 map 保存已经创建过的 Informer，同一种资源再次获取时返回同一个对象，所以缓存是共享的 |

**共享的含义**

```
一个 SharedIndexInformer（以 Node 为例）
├── Reflector（1 个 goroutine）
├── 队列 → 消费循环
├── Indexer（只有 1 份缓存，所有控制器读到的都是它）
└── sharedProcessor（把通知分发给所有注册过的 EventHandler）
       │                      │                      │
   listener A             listener B             listener C
   （控制器 A 的回调）      （控制器 B 的回调）      （控制器 C 的回调）
       │                      │                      │
   控制器 A 的 WorkQueue   控制器 B 的 WorkQueue   控制器 C 的 WorkQueue
```

每个 EventHandler 对应一个 `processorListener`（定义在 `shared_informer.go`）。它包含两个不带缓冲的通道、一个可以无限增长的环形缓冲区，以及三个 goroutine：

| goroutine | 做什么 |
|---|---|
| `pop` | 把收到的通知转交给 `run`；`run` 忙不过来时，先存进环形缓冲区 |
| `run` | 逐个取出通知，**同步地**调用我们的回调函数 |
| `watchSynced` | 监听上游缓存是否已经同步完成 |

由此得到四条使用规则：

1. **回调函数运行在自己的 goroutine 里，同一个回调内部是串行的。** 回调执行慢，不会拖慢 Reflector，也不会影响其他控制器；但是这个回调的通知会在环形缓冲区里不断堆积，堆积过多会耗尽内存。所以回调里只做「取出 key 并入队」。
2. **回调拿到的对象是缓存里的那一份。** 多个控制器拿到的是同一个对象，修改它会影响所有人，而且会产生数据竞争。需要修改时必须先 `DeepCopy()`。
3. **EventHandler 应该在 Informer 启动之前注册。** 启动之后再注册也可以：Informer 会把缓存里已有的每个对象都以 `OnAdd` 的形式补发给新注册的处理函数（见下面输出里的控制器 C）。
4. **resync 周期对每个 EventHandler 的作用相同。** 工厂创建时传入的周期是默认值，注册时可以单独指定；超过工厂周期的注册值会被调低，小于 1 秒的会被调成 1 秒。

### 代码

课程 `08/main.go` 的写法在 v0.36 下不需要修改就能运行：创建工厂、取出 Informer、调用 `AddEventHandler`、`Start`、`WaitForCacheSync`。下面的程序在这个基础上更进一步：两个控制器共用一个 Informer，其中一个故意处理得很慢。

```go
// shared：一个 Informer 被多个"控制器"共用时发生什么。对应教程第 08 集。
//
// 运行：go run ./shared
package main

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"

	"nodewatcher/internal/fakeapi"
)

func main() {
	api := fakeapi.NewServer(fakeapi.Node("node-a", true), fakeapi.Node("node-b", true), fakeapi.Node("node-c", false))

	// 整个进程只为 Node 建这一个 Informer，也就是只有一条 List/Watch、一份缓存。
	informer := cache.NewSharedIndexInformer(api.ListerWatcher(), &corev1.Node{}, 0, cache.Indexers{})

	// 两个"控制器"各自注册 EventHandler。控制器 B 的回调故意睡 200 毫秒，模拟处理很慢。
	_, _ = informer.AddEventHandler(handler("控制器A", 0))
	_, _ = informer.AddEventHandler(handler("控制器B", 200*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go informer.RunWithContext(ctx)

	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		panic("等待缓存同步失败")
	}
	fmt.Printf(">>> 缓存已同步：缓存里有 %d 个对象，缓存见过的最新 resourceVersion = %s\n",
		len(informer.GetIndexer().ListKeys()), informer.GetIndexer().LastStoreSyncResourceVersion())

	// 迟到的控制器 C：Informer 已经启动，缓存里已经有数据。
	fmt.Println(">>> 控制器 C 在 Informer 启动之后才注册：")
	_, _ = informer.AddEventHandler(handler("控制器C", 0))
	time.Sleep(300 * time.Millisecond)

	// 连续修改 node-a 五次。观察：A 立刻收到全部事件，B 按自己的节奏慢慢消化，互不影响。
	fmt.Println(">>> 连续修改 node-a 五次：")
	for i := 1; i <= 5; i++ {
		i := i
		api.Modify("node-a", func(n *corev1.Node) { n.Annotations = map[string]string{"touch": fmt.Sprint(i)} })
	}
	time.Sleep(1500 * time.Millisecond)
	cancel()
}

// handler 返回一个 EventHandler。每个事件先睡 delay，再打印自己看到了什么。
// 打印对象地址是为了说明：几个控制器拿到的是缓存里的同一个对象，而不是各自的副本。
func handler(name string, delay time.Duration) cache.ResourceEventHandler {
	return cache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(obj interface{}, isInInitialList bool) {
			time.Sleep(delay)
			node := obj.(*corev1.Node)
			fmt.Printf("[%s] Add    %-7s rv=%-3s 来自初始列表=%-5v 对象地址=%p\n", name, node.Name, node.ResourceVersion, isInInitialList, obj)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			time.Sleep(delay)
			old, node := oldObj.(*corev1.Node), newObj.(*corev1.Node)
			fmt.Printf("[%s] Update %-7s rv=%-3s->%-3s        对象地址=%p\n", name, node.Name, old.ResourceVersion, node.ResourceVersion, newObj)
		},
		DeleteFunc: func(obj interface{}) {
			time.Sleep(delay)
			node := obj.(*corev1.Node)
			fmt.Printf("[%s] Delete %-7s rv=%-3s\n", name, node.Name, node.ResourceVersion)
		},
	}
}
```

| 图中的部分 | 代码位置 |
|---|---|
| 只创建一个 Informer | `cache.NewSharedIndexInformer(api.ListerWatcher(), &corev1.Node{}, 0, ...)` |
| 两个控制器注册回调 | 两次 `informer.AddEventHandler(handler(...))` |
| 缓存同步完成 | `cache.WaitForCacheSync`、`LastStoreSyncResourceVersion()` |
| 启动之后才注册的控制器 C | 第二个代码块里的 `AddEventHandler(handler("控制器C", 0))` |

### 验证

```powershell
go run ./shared
```

实际输出（对象地址每次运行都不同）：

```
[控制器A] Add    node-a  rv=1   来自初始列表=true  对象地址=0x2ab1bf0bc008
[控制器A] Add    node-b  rv=2   来自初始列表=true  对象地址=0x2ab1bf0bc388
[控制器A] Add    node-c  rv=3   来自初始列表=true  对象地址=0x2ab1bf0bc708
>>> 缓存已同步：缓存里有 3 个对象，缓存见过的最新 resourceVersion = 3
>>> 控制器 C 在 Informer 启动之后才注册：
[控制器C] Add    node-a  rv=1   来自初始列表=true  对象地址=0x2ab1bf0bc008
[控制器C] Add    node-b  rv=2   来自初始列表=true  对象地址=0x2ab1bf0bc388
[控制器C] Add    node-c  rv=3   来自初始列表=true  对象地址=0x2ab1bf0bc708
[控制器B] Add    node-a  rv=1   来自初始列表=true  对象地址=0x2ab1bf0bc008
>>> 连续修改 node-a 五次：
[控制器A] Update node-a  rv=1  ->4          对象地址=0x2ab1bf0bd188
[控制器A] Update node-a  rv=4  ->5          对象地址=0x2ab1bf0bd888
[控制器C] Update node-a  rv=1  ->4          对象地址=0x2ab1bf0bd188
[控制器C] Update node-a  rv=4  ->5          对象地址=0x2ab1bf0bd888
[控制器C] Update node-a  rv=5  ->6          对象地址=0x2ab1bf0f0008
[控制器A] Update node-a  rv=5  ->6          对象地址=0x2ab1bf0f0008
[控制器A] Update node-a  rv=6  ->7          对象地址=0x2ab1bf0f0708
[控制器A] Update node-a  rv=7  ->8          对象地址=0x2ab1bf0f0e08
[控制器C] Update node-a  rv=6  ->7          对象地址=0x2ab1bf0f0708
[控制器C] Update node-a  rv=7  ->8          对象地址=0x2ab1bf0f0e08
[控制器B] Add    node-b  rv=2   来自初始列表=true  对象地址=0x2ab1bf0bc388
[控制器B] Add    node-c  rv=3   来自初始列表=true  对象地址=0x2ab1bf0bc708
[控制器B] Update node-a  rv=1  ->4          对象地址=0x2ab1bf0bd188
[控制器B] Update node-a  rv=4  ->5          对象地址=0x2ab1bf0bd888
[控制器B] Update node-a  rv=5  ->6          对象地址=0x2ab1bf0f0008
[控制器B] Update node-a  rv=6  ->7          对象地址=0x2ab1bf0f0708
[控制器B] Update node-a  rv=7  ->8          对象地址=0x2ab1bf0f0e08
```

- **共用一份缓存**：三个控制器拿到的 node-a 的地址完全相同（`0x...bc008`）。
- **慢的回调不影响别人**：控制器 B 每个事件要花 200 毫秒，所以它的输出远远落在后面；控制器 A 和 C 的输出不受影响。B 落下的通知保存在它自己的缓冲区里，随后被逐条处理。
- **迟到者会补收到已有对象**：控制器 C 在 Informer 启动之后才注册，它立刻收到了三个 `Add`，并且 `来自初始列表=true`。
- **v1.36 的默认队列不聚合**：node-a 被修改了 5 次，每个控制器都收到了 5 次 `Update`，每次的 RV 是连续的。

## 1.7 WorkQueue：去重、延迟、限速（第 09 集）

### 原理

课程第 09 集介绍了三种队列，它们层层嵌套：

```
通用队列（Interface）
   │  Add、Get、Done、Len
   │  嵌入 ↓
延迟队列（DelayingInterface）
   │  AddAfter：一段时间之后再加入队列
   │  嵌入 ↓
限速队列（RateLimitingInterface）
      AddRateLimited、Forget、NumRequeues
```

**通用队列**

```go
type Interface interface {
	Add(item interface{})
	Len() int
	Get() (item interface{}, shutdown bool)
	Done(item interface{})
	ShutDown()
	ShuttingDown() bool
}
```

课程讲义给出的内部结构（v0.36 改成了带类型参数的 `Typed[T]`，字段相同）：

```go
type Typed[T comparable] struct {
	queue      []T           // 定义队列，具有顺序性，待处理元素列表
	dirty      sets.Set[T]   // 标记所有需要被处理的元素
	processing sets.Set[T]   // 当前正在被处理的元素
	cond       *sync.Cond
	// ...
}
```

讲义在这里留了一个问题：**为什么需要三个数据结构？** 用一个元素的处理过程来回答：

```
Add("node-a")     第 1 次：dirty 里有它了吗？没有。加入 dirty，加入 queue
Add("node-a")     第 2 次：dirty 里已经有它，直接返回。              ← 去重
Add("node-a")     第 3 次：同上
                  此时 queue = [node-a]，dirty = {node-a}

Get()             从 queue 取出 node-a，加入 processing，从 dirty 删除
                  此时 queue = []，processing = {node-a}

Add("node-a")     处理期间又来了一次：加入 dirty；因为它在 processing 里，所以不加入 queue

Done("node-a")    从 processing 删除；发现 dirty 里还有它，于是重新加入 queue   ← 不丢失
```

| 结构 | 回答的问题 | 缺少它会怎样 |
|---|---|---|
| `queue` | 下一个该处理谁？ | 没有顺序 |
| `dirty` | 哪些元素需要处理？ | 无法去重，也无法知道「处理期间又来了一次」 |
| `processing` | 哪些元素正在被处理？ | `Done` 不知道该不该把元素重新排队 |

结果是一个元素在队列里最多出现一次，并且处理期间的重复请求被合并成处理结束后的一次重新排队。

**延迟队列**

```go
type TypedDelayingInterface[T comparable] interface {
	TypedInterface[T]
	AddAfter(item T, duration time.Duration)
}
```

`AddAfter` 把「元素 + 到期时间」放进一个容量为 1000 的通道 `waitingForAddCh`，由一个名为 `waitingLoop` 的 goroutine 处理。这个 goroutine 把到达的条目放进按到期时间排序的堆里，时间一到就把元素交给内嵌的通用队列的 `Add`。它每 10 秒醒来一次，避免因为系统时间变化而一直等待。

**限速队列与限速器**

```go
type TypedRateLimitingInterface[T comparable] interface {
	TypedDelayingInterface[T]
	AddRateLimited(item T)
	Forget(item T)
	NumRequeues(item T) int
}

type TypedRateLimiter[T comparable] interface {
	When(item T) time.Duration   // 返回这个元素需要等待的时间
	Forget(item T)
	NumRequeues(item T) int
}
```

`AddRateLimited` 的实现只有一行：`AddAfter(item, rateLimiter.When(item))`。所以限速的全部逻辑在限速器里。

**默认限速器** `DefaultTypedControllerRateLimiter` 由两个限速器组成，取两者中较长的等待时间：

| 限速器 | 规则 | 限制的对象 |
|---|---|---|
| `ItemExponentialFailureRateLimiter` | 第 n 次失败后等待 5 毫秒 × 2ⁿ，最长 1000 秒 | 单个 key |
| `BucketRateLimiter` | 令牌桶，每秒补充 10 个令牌，最多积累 100 个 | 整个队列 |

| 这个 key 失败的次数 | 0 | 1 | 2 | 3 | 4 | 5 | 6 | ... | 18 及以上 |
|---|---|---|---|---|---|---|---|---|---|
| 下一次重试前等待 | 5ms | 10ms | 20ms | 40ms | 80ms | 160ms | 320ms | ... | 1000s |

**worker 处理一个 key 的固定写法**

| 步骤 | 调用 | 说明 |
|---|---|---|
| 1 | `key, shutdown := queue.Get()` | 取出 key；`shutdown` 为 true 时退出 |
| 2 | `defer queue.Done(key)` | 无论如何都要调用，否则这个 key 以后无法再入队 |
| 3 | `err := sync(key)` | 调谐 |
| 4 | 失败：`queue.AddRateLimited(key)` | 按限速器的规则延迟重试 |
| 5 | 成功或放弃：`queue.Forget(key)` | 清除失败次数，下次失败重新从 5 毫秒开始 |

### 代码

```go
// workqueue：观察通用队列的去重、限速队列的指数退避。对应教程第 09 集。
//
// 运行：go run ./workqueue
package main

import (
	"fmt"
	"time"

	"k8s.io/client-go/util/workqueue"
)

func main() {
	// 限速队列 = 通用队列 + 延迟队列 + 限速器。DefaultTypedControllerRateLimiter 是 controller-runtime
	// 和所有内置控制器共用的默认限速器。
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer queue.ShutDown()

	// ---------- 第 1 部分：同一个 key 重复 Add 不会重复排队 ----------
	fmt.Println("① 连续 Add 三次 node-a")
	queue.Add("node-a")
	queue.Add("node-a")
	queue.Add("node-a")
	fmt.Printf("   队列长度 = %d（后两次 Add 被 dirty 集合挡住了）\n", queue.Len())

	// ---------- 第 2 部分：处理过程中又收到同一个 key ----------
	item, _ := queue.Get()
	fmt.Printf("② Get 取出 %s，队列长度 = %d（它从 dirty 移到了 processing）\n", item, queue.Len())
	queue.Add("node-a")
	fmt.Printf("   处理期间又 Add 了一次 node-a，队列长度 = %d（只记进 dirty，不重复排队）\n", queue.Len())
	queue.Done("node-a")
	fmt.Printf("③ Done 之后，队列长度 = %d（dirty 里还有它，于是被重新排回队列）\n", queue.Len())
	_, _ = queue.Get()
	queue.Done("node-a")

	// ---------- 第 3 部分：同一个 key 连续失败时的指数退避 ----------
	fmt.Println("④ 让 node-a 连续失败 6 次，观察每次重试前的等待时间：")
	queue.Add("node-a")
	for round := 1; round <= 7; round++ {
		started := time.Now()
		item, _ := queue.Get()
		fmt.Printf("   第 %d 次处理 %-8s 之前已重试 %d 次  等待了 %v\n",
			round, item, queue.NumRequeues(item), time.Since(started).Round(time.Millisecond))
		if round < 7 {
			queue.AddRateLimited(item) // 处理失败：由限速器决定多久之后才能再次被取出
		}
		queue.Done(item)
	}

	// ---------- 第 4 部分：Forget 让失败计数归零 ----------
	fmt.Println("⑤ 调用 Forget(node-a) 之后再失败一次：")
	queue.Forget(item)
	queue.AddRateLimited(item)
	queue.Done(item)
	started := time.Now()
	_, _ = queue.Get()
	fmt.Printf("   等待了 %v（又回到了第一次失败时的间隔）\n", time.Since(started).Round(time.Millisecond))
	queue.Done(item)

	// ---------- 第 5 部分：令牌桶限制的是"整体"的重试速度 ----------
	// 换一个全新的队列，让令牌桶从满的 100 个令牌开始。
	queue.ShutDown()
	queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer queue.ShutDown()

	fmt.Println("⑥ 让 104 个不同的 key 在同一时刻各失败一次，记录每个 key 多久之后能被取出：")
	batchStart := time.Now()
	for i := 0; i < 104; i++ {
		queue.AddRateLimited(fmt.Sprintf("node-%03d", i))
	}
	pickedAt := map[string]time.Duration{}
	for len(pickedAt) < 104 {
		got, _ := queue.Get()
		pickedAt[got] = time.Since(batchStart)
		queue.Forget(got)
		queue.Done(got)
	}
	for _, key := range []string{"node-000", "node-099", "node-100", "node-101", "node-102", "node-103"} {
		fmt.Printf("   %-8s 在失败之后 %v 被取出\n", key, pickedAt[key].Round(10*time.Millisecond))
	}
}
```

| 图中的部分 | 代码位置 |
|---|---|
| 创建限速队列 | `NewTypedRateLimitingQueue(DefaultTypedControllerRateLimiter[string]())` |
| 三个数据结构的配合 | 第 1、2 部分 |
| 单个 key 的指数退避 | 第 3 部分 |
| `Forget` 的作用 | 第 4 部分 |
| 令牌桶限制整体速度 | 第 5 部分 |

### 验证

```powershell
go run ./workqueue
```

实际输出：

```
① 连续 Add 三次 node-a
   队列长度 = 1（后两次 Add 被 dirty 集合挡住了）
② Get 取出 node-a，队列长度 = 0（它从 dirty 移到了 processing）
   处理期间又 Add 了一次 node-a，队列长度 = 0（只记进 dirty，不重复排队）
③ Done 之后，队列长度 = 1（dirty 里还有它，于是被重新排回队列）
④ 让 node-a 连续失败 6 次，观察每次重试前的等待时间：
   第 1 次处理 node-a   之前已重试 0 次  等待了 0s
   第 2 次处理 node-a   之前已重试 1 次  等待了 5ms
   第 3 次处理 node-a   之前已重试 2 次  等待了 10ms
   第 4 次处理 node-a   之前已重试 3 次  等待了 21ms
   第 5 次处理 node-a   之前已重试 4 次  等待了 41ms
   第 6 次处理 node-a   之前已重试 5 次  等待了 80ms
   第 7 次处理 node-a   之前已重试 6 次  等待了 161ms
⑤ 调用 Forget(node-a) 之后再失败一次：
   等待了 6ms（又回到了第一次失败时的间隔）
⑥ 让 104 个不同的 key 在同一时刻各失败一次，记录每个 key 多久之后能被取出：
   node-000 在失败之后 10ms 被取出
   node-099 在失败之后 10ms 被取出
   node-100 在失败之后 100ms 被取出
   node-101 在失败之后 200ms 被取出
   node-102 在失败之后 300ms 被取出
   node-103 在失败之后 400ms 被取出
```

- **①②③** 对应上面的处理过程：三次 `Add` 只排一次队；处理期间的 `Add` 不重复排队；`Done` 之后重新排队。
- **④** 每次失败后的等待时间翻倍。
- **⑤** `Forget` 之后失败次数归零，等待时间回到 5 毫秒左右。
- **⑥** 前 100 个 key 各自用掉一个令牌，立即可以重试；从第 101 个开始，每多一个 key 要多等 100 毫秒。这就是令牌桶对整体速度的限制。

## 1.8 把零件装起来：最小 Node Controller

这一节把前面的零件组装成一个完整的控制器。它监听 Node，打印每个节点的 allocatable；这是后面两个 Operator 的骨架。

### 原理：代码与全景图的对应

```
我们的代码（需要自己写的部分）
├── main
│     ├── 读取配置，创建 clientset                      ← 1.2 节
│     ├── 创建 Informer（factory）                       → 内部完成 ①②③④⑤
│     ├── 注册索引                                       ← 1.5 节
│     ├── 创建限速队列                                   ← 1.7 节
│     ├── 注册 EventHandler：把 key 放进队列              → ⑥
│     ├── 启动 Informer，等待缓存同步
│     └── 启动 worker                                   → ⑦
├── processNext：Get、Done、AddRateLimited、Forget        → ⑦
└── reconcile：按 key 读缓存，打印 allocatable            → ⑧

client-go 内部完成的部分（我们只调用，不实现）
├── Reflector：List、Watch、断线重连、resync             → ① ②
├── 队列：缓存事件                                       → ② ③
└── Informer：写缓存、回调 EventHandler                  → ④ ⑤
```

### 代码

```go
// nodewatcher：只用 client-go（不用 controller-runtime）实现的最小 Controller。
// 启动后会打印集群里每个 Node 的 allocatable，之后 Node 有任何变化都会被 Watch 到并重新打印。
//
// 注释里的【①】~【⑧】对应第 1 章 1.1 节数据流图里的步骤编号：
//
//	① List + Watch  ② 事件入队  ③ Pop  ④ 写入缓存  ⑤ 回调 EventHandler
//	⑥ key 入队      ⑦ worker 取任务并处理   ⑧ 调谐（读缓存，必要时写 API Server）
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
	"k8s.io/client-go/util/workqueue"
)

const (
	// fieldIndexReady 是 Indexer 里的一个"索引名"。同一个缓存可以有多个索引，按名字区分。
	fieldIndexReady = "ready"
	// maxRetries 是同一个 key 处理失败多少次后放弃。
	maxRetries = 5
)

func main() {
	// ---------- 0. 配置：RESTClient 的出厂设置（第 04 集） ----------
	var kubeconfig string
	if home := homedir.HomeDir(); home != "" {
		flag.StringVar(&kubeconfig, "kubeconfig", filepath.Join(home, ".kube", "config"), "kubeconfig 路径")
	} else {
		flag.StringVar(&kubeconfig, "kubeconfig", "", "kubeconfig 路径")
	}
	flag.Parse()

	// rest.Config 里有：API Server 地址、认证信息、限流（默认 QPS 5、Burst 10）、超时。
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "读取 kubeconfig 失败: %v\n", err)
		os.Exit(1)
	}

	// Ctrl+C 时取消这个 ctx，所有 goroutine 借此退出。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// ---------- 1. Clientset：每种资源一个 RESTClient ----------
	// clientset 是"所有资源客户端的集合"。CoreV1().Nodes() 返回一个 NodeInterface，
	// 它的 Get/List/Watch 最终都落到同一个 RESTClient 上，只是 URL 路径不同。
	clientSet := kubernetes.NewForConfigOrDie(config)

	// ---------- 2. Informer：①②③④⑤ 都发生在它的内部 ----------
	// factory 对每种资源只创建一个 Informer；再取一次拿到的是同一个对象，所以缓存是共享的（第 08 集）。
	// 30 秒是 resync 周期：即使没有变化，也每隔 30 秒把缓存里的对象重新当成一次更新通知。
	// 它不访问 API Server，作用是让控制器定期把每个节点重新检查一遍（原因见 1.3 节末尾）。
	// 设为 0 表示不做 resync，只有节点变化时才会处理。
	factory := informers.NewSharedInformerFactory(clientSet, 30*time.Second)
	nodeInformer := factory.Core().V1().Nodes().Informer()

	// ---------- 3. Indexer：给缓存加一个"按 Ready 状态查"的索引（第 07 集） ----------
	// 索引必须在 Informer 启动之前添加。
	err = nodeInformer.AddIndexers(cache.Indexers{fieldIndexReady: readyIndexFunc})
	if err != nil {
		fmt.Fprintf(os.Stderr, "添加索引失败: %v\n", err)
		os.Exit(1)
	}

	// ---------- 4. WorkQueue：带限流的延迟队列（第 09 集），⑦ 会用到 ----------
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer queue.ShutDown()

	// ---------- 5. EventHandler：⑤ 回调，⑥ 把"对象事件"翻译成"入队一个 key" ----------
	_, err = nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj interface{}) { enqueueNode(obj, queue) },
		UpdateFunc: func(_, newObj interface{}) { enqueueNode(newObj, queue) },
		DeleteFunc: func(obj interface{}) { enqueueNode(obj, queue) },
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "注册 EventHandler 失败: %v\n", err)
		os.Exit(1)
	}

	// ---------- 启动：① Reflector 开始 ListAndWatch ----------
	// Start 是非阻塞的：它为每个 Informer 启动 goroutine，运行 Reflector 和消费循环。
	factory.Start(ctx.Done())
	// WaitForCacheSync：阻塞直到第一批数据（List 的结果）已经写进缓存，否则 ⑧ 里的查询可能查不到。
	if !cache.WaitForCacheSync(ctx.Done(), nodeInformer.HasSynced) {
		fmt.Fprintln(os.Stderr, "等待缓存同步失败（ctx 已取消）")
		os.Exit(1)
	}
	fmt.Println(">>> Node 缓存已同步，开始监听变化（Ctrl+C 退出）")

	// ---------- 6. Worker：⑦ 从队列取 key，⑧ 交给 reconcile ----------
	// 带 ctx 的周期执行函数是 wait.UntilWithContext（旧教程里的 wait.UntilContextCancel 已被移除）。
	go wait.UntilWithContext(ctx, func(ctx context.Context) {
		for processNext(ctx, queue, nodeInformer.GetIndexer()) {
		}
	}, time.Second)

	<-ctx.Done()
	fmt.Println(">>> 收到退出信号")
}

// enqueueNode 是 ⑥：把一个对象变成队列里的一个 key（Node 是集群级资源，key 就是名字）。
// 入队的是"名字"而不是对象本身：处理时永远从缓存取最新版本，避免用到过期对象。
func enqueueNode(obj interface{}, queue workqueue.TypedRateLimitingInterface[string]) {
	// 删除事件有时拿到的是"墓碑"（Indexer 里已经没有原对象了），要把真正的对象取出来。
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	key, err := cache.MetaNamespaceKeyFunc(obj)
	if err != nil {
		fmt.Fprintf(os.Stderr, "生成 key 失败: %v\n", err)
		return
	}
	queue.Add(key)
}

// processNext 是 ⑦：取出下一个 key，交给 reconcile；失败则限速重试。
// 返回 false 表示队列已关闭，worker 应该退出。
func processNext(ctx context.Context, queue workqueue.TypedRateLimitingInterface[string], indexer cache.Indexer) bool {
	key, quit := queue.Get()
	if quit {
		return false
	}
	// Done 必须调用，告诉队列"这个 key 我处理完了"，否则它会被认为仍在处理中而无法再次入队。
	defer queue.Done(key)

	err := reconcile(ctx, key, indexer)
	switch {
	case err != nil:
		// 失败：AddRateLimited 按指数退避（5ms 起、最大 1000s）决定这个 key 多久之后能再次被取出。
		if queue.NumRequeues(key) < maxRetries {
			fmt.Printf("!! 处理 %s 失败（第 %d 次），稍后重试: %v\n", key, queue.NumRequeues(key)+1, err)
			queue.AddRateLimited(key)
			return true
		}
		fmt.Printf("!! 处理 %s 连续失败 %d 次，放弃: %v\n", key, maxRetries, err)
	case queue.NumRequeues(key) > 0:
		fmt.Printf("++ 处理 %s 成功（之前重试过 %d 次）\n", key, queue.NumRequeues(key))
	}
	// 成功或放弃：Forget 清掉这个 key 的失败计数，下次失败重新从 5ms 开始退避。
	queue.Forget(key)
	return true
}

// reconcile 是 ⑧"调谐"：只读本地缓存（Indexer），不请求 API Server。
// 真正的控制器在这里比较"当前状态"和"期望状态"，不一致时才通过 clientset 去写 API Server。
func reconcile(ctx context.Context, key string, indexer cache.Indexer) error {
	obj, exists, err := indexer.GetByKey(key) // 直接查缓存，不发网络请求
	if err != nil {
		return fmt.Errorf("查缓存失败: %w", err)
	}
	if !exists {
		// 缓存里没有了：说明 Node 已被删除。队列里的 key 对应的对象可能已不存在，这是正常现象。
		fmt.Printf("-- Node %s 已删除\n", key)
		return nil
	}
	node, ok := obj.(*corev1.Node)
	if !ok {
		return fmt.Errorf("缓存里的对象类型不对: %T", obj)
	}

	allocatable := node.Status.Allocatable
	ready := "Unknown"
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			ready = string(cond.Status)
		}
	}
	fmt.Printf("== Node %-22s Ready=%-7s cpu=%-6s memory=%-12s pods=%-4s resourceVersion=%s\n",
		node.Name, ready, allocatable.Cpu().String(), allocatable.Memory().String(), allocatable.Pods().String(), node.ResourceVersion)
	// v1.36：Store.LastStoreSyncResourceVersion() 返回本地缓存见过的最新 resourceVersion。
	// 把它和自己写 API Server 之后拿到的 resourceVersion 比较，就能判断"缓存是否已经看到我的写入"。
	fmt.Printf("   [缓存最新 resourceVersion=%s]\n", indexer.LastStoreSyncResourceVersion())

	// 按索引查询：代价只和结果数量有关，不用遍历整个缓存。
	readyNodes, err := indexer.ByIndex(fieldIndexReady, string(corev1.ConditionTrue))
	if err != nil {
		return fmt.Errorf("按索引查询失败: %w", err)
	}
	names := make([]string, 0, len(readyNodes))
	for _, item := range readyNodes {
		names = append(names, item.(*corev1.Node).Name)
	}
	fmt.Printf("   [索引 %s=True] 共 %d 个: %v\n", fieldIndexReady, len(readyNodes), names)
	return nil
}

// readyIndexFunc 是 IndexFunc：输入一个对象，输出它在索引里应该出现的索引值。
// 这里把 Node 放进 "ready" 索引下索引值为 "True"/"False"/"Unknown" 的桶里。
func readyIndexFunc(obj interface{}) ([]string, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return nil, fmt.Errorf("期望 *corev1.Node，实际是 %T", obj)
	}
	status := string(corev1.ConditionUnknown)
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			status = string(cond.Status)
		}
	}
	return []string{status}, nil
}
```

| 步骤 | 代码位置 |
|---|---|
| ① | `factory.Start(ctx.Done())`。Reflector 在 Informer 内部启动 |
| ②③④⑤ | Informer 内部完成，代码里看不到；`AddEventHandler` 注册的函数在 ⑤ 时被调用 |
| ⑥ | `enqueueNode` |
| ⑦ | `processNext` |
| ⑧ | `reconcile` |
| 等待缓存可用 | `cache.WaitForCacheSync(ctx.Done(), nodeInformer.HasSynced)` |

### 验证

```powershell
mkdir D:\k8s-operator-lab\01-nodewatcher
cd D:\k8s-operator-lab\01-nodewatcher
# 把上面的代码保存为 main.go，然后：
go mod init nodewatcher
go get k8s.io/client-go@v0.36.7
go mod tidy
go build
.\nodewatcher.exe -kubeconfig <你的 kubeconfig 文件>
```

> 先执行 `go get k8s.io/client-go@v0.36.7` 再执行 `go mod tidy`。否则 `tidy` 会拉取最新的 client-go，版本就不在 1.36 这条线上了。

实际输出（kind v1.36.4，节点名以 `op-check` 开头）：

```
>>> Node 缓存已同步，开始监听变化（Ctrl+C 退出）
== Node op-check-control-plane Ready=True    cpu=4      memory=20484644Ki   pods=110  resourceVersion=727
   [缓存最新 resourceVersion=876]
   [索引 ready=True] 共 2 个: [op-check-control-plane op-check-worker]
== Node op-check-worker        Ready=True    cpu=4      memory=20484644Ki   pods=110  resourceVersion=871
   [缓存最新 resourceVersion=876]
   [索引 ready=True] 共 2 个: [op-check-control-plane op-check-worker]
== Node op-check-worker        Ready=True    cpu=4      memory=20484644Ki   pods=110  resourceVersion=900
   [缓存最新 resourceVersion=900]
   [索引 ready=True] 共 2 个: [op-check-control-plane op-check-worker]
== Node op-check-control-plane Ready=True    cpu=4      memory=20484644Ki   pods=110  resourceVersion=727
   [缓存最新 resourceVersion=900]
   [索引 ready=True] 共 2 个: [op-check-control-plane op-check-worker]
== Node op-check-worker        Ready=True    cpu=4      memory=20484644Ki   pods=110  resourceVersion=900
   [缓存最新 resourceVersion=900]
   [索引 ready=True] 共 2 个: [op-check-control-plane op-check-worker]
```

做两个操作来确认整条链路是通的：

1. 在 WSL 里执行 `kubectl --kubeconfig <你的 kubeconfig> label node <worker 节点名> test=1`。Windows 这边立刻多出一行这个节点的信息（上面输出的第三段），它的 `resourceVersion` 变成了 900。
2. 不做任何操作，等待 30 秒。两个节点会被再打印一遍（最后两段），`resourceVersion` 没有变化。这是 resync 周期到了：Informer 把缓存里的对象重新通知了一次，不访问 API Server（resync 的作用见 1.3 节末尾）。

**常见错误与排查**

| 现象 | 原因与处理 |
|---|---|
| `k8s.io/client-go/util/wait` 报 `does not contain package` | 这个包在 v0.36 已被删除，改用 `k8s.io/apimachinery/pkg/util/wait`；带 ctx 的周期执行函数是 `wait.UntilWithContext` |
| `go get` 之后 Go 下载了 1.26 工具链 | 正常。client-go v0.36.7 要求 `go 1.26`，`GOTOOLCHAIN=auto` 会自动下载，等待完成即可 |
| 启动后报 `connection refused` | API Server 的地址连不上。确认 WSL 正在运行（WSL 在没有客户端连接一段时间后会自动关机）、集群还在（`kind get clusters`）、`-kubeconfig` 指向正确的文件 |
| 启动后一直没有输出 | `WaitForCacheSync` 还在等待第一批数据。用 `kubectl get nodes` 确认节点都是 `Ready` |
| 修改节点后没有新的输出 | 确认修改的是这个 kubeconfig 对应的集群里的节点。WSL 里 kubectl 的默认 context 指向另一个集群，必须带 `--kubeconfig` |
| 30 秒内同一个节点被打印了很多次 | 正常。kubelet 会定期更新 Node 的 status，每一次更新都是一次事件 |

## 1.9 课程项目：ingress-manager（第 10、11 集）

### 需求

课程第 10 集讲义的需求是：运维团队统一管理集群里对外暴露的服务，开发团队不需要关心服务是怎样暴露出去的。

1. 开发团队给 Service 加上注解 `ingress/http: "true"`，表示这个服务需要对用户开放。
2. 控制器监听 Service：
   - 新增或修改 Service 时：有注解就确保 Ingress 存在，没有注解就确保 Ingress 不存在。
   - Service 被删除时，Ingress 也被删除。
3. Ingress Controller 根据 Ingress 更新网关配置，用户就可以访问服务了。

### 原理

```
Service ──── ① List + Watch ────▶ Service 的 Informer ────▶ 缓存
                                                             │
                                            ② AddFunc / UpdateFunc
                                                             │  queue.Add("名字空间/名字")
                                                             ▼
Ingress ──── ① List + Watch ────▶ Ingress 的 Informer ────▶ 缓存
                                        │
                       ③ DeleteFunc：Ingress 被删除时，把它的属主 Service 入队
                                        │
                                        ▼
                                 ④ worker 取出 key
                                        │
                                        ▼
                          ⑤ syncService：读两个缓存，决定创建还是删除 Ingress
                                        │
                          ┌─────────────┴─────────────┐
                          ▼                           ▼
                  有注解、Ingress 不存在        没有注解、Ingress 存在
                  clientset 创建 Ingress       clientset 删除 Ingress
```

两个设计点：

- **Ingress 通过 OwnerReference 指向 Service**（`metav1.NewControllerRef`）。Service 被删除时，Kubernetes 的垃圾回收器会自动删除它拥有的 Ingress，控制器不需要自己处理 Service 的删除事件。
- **读取全部走缓存，写入才访问 API Server。** `serviceLister` 和 `ingressLister` 是 Informer 提供的带类型、带名字空间的读取接口，它们读的是本地缓存。

### 从 v0.23.3 到 v0.36.7 的改动

| 课程里的写法 | v0.36 的写法 | 原因 |
|---|---|---|
| `workqueue.NewNamedRateLimitingQueue(workqueue.DefaultControllerRateLimiter(), "ingressManager")` | `workqueue.NewTypedRateLimitingQueueWithConfig(workqueue.DefaultTypedControllerRateLimiter[string](), workqueue.TypedRateLimitingQueueConfig[string]{Name: "ingressManager"})` | WorkQueue 改成了泛型，队列元素的类型写在 `[string]` 里 |
| `workqueue.RateLimitingInterface` | `workqueue.TypedRateLimitingInterface[string]` | 同上 |
| `go wait.Until(c.worker, time.Minute, stopCh)` | `go wait.UntilWithContext(ctx, c.runWorker, time.Minute)` | 用 context 代替 stopCh |
| `runtime.HandleError(err)` | `utilruntime.HandleErrorWithContext(ctx, err, ...)` | 改用带 ctx 的版本 |
| `context.TODO()` | 使用调用方传入的 `ctx` | 同上 |
| Ingress 的 `DeleteFunc` 直接做类型断言 | 先处理 `DeletedFinalStateUnknown` | 删除事件里拿到的可能是墓碑，直接断言会导致程序崩溃 |
| 只检查注解是否存在 | 检查注解的值是否为 `"true"` | 与课程讲义描述的需求一致 |
| 创建 Ingress 时遇到 `AlreadyExists` 算作失败 | 算作处理完成 | 缓存还没收到 Ingress 的事件时会遇到这种情况，重试没有意义 |

### 代码

```go
// ingress-manager：课程第 10–11 集"client-go 项目实战"的项目，按 client-go v0.36 改写。
//
// 需求（来自课程第 10 集讲义）：开发团队给 Service 加上注解 ingress/http: "true"，
// 控制器就为它创建一个 Ingress；注解被去掉时删除 Ingress；Service 被删除时 Ingress 随之删除。
//
// 运行：go run ./ingressmanager -kubeconfig <kind 集群的 kubeconfig 文件>
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig 文件路径；在集群内运行时不需要")
	flag.Parse()

	// 1. 配置：先读 kubeconfig，读不到就按"运行在集群里"处理（使用 ServiceAccount 的凭据）。
	config, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		inClusterConfig, err := rest.InClusterConfig()
		if err != nil {
			log.Fatalln("既读不到 kubeconfig，也不在集群内运行:", err)
		}
		config = inClusterConfig
	}

	// 2. 客户端：写操作（创建、删除 Ingress）用它直接访问 API Server。
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		log.Fatalln("创建 clientset 失败:", err)
	}

	// 3. Informer：Service 和 Ingress 各一个，由同一个 factory 管理。读操作都走它们的缓存。
	factory := informers.NewSharedInformerFactory(clientset, 0)
	services := factory.Core().V1().Services()
	ingresses := factory.Networking().V1().Ingresses()

	// 4. 控制器：注册 EventHandler，把事件翻译成队列里的 key。
	controller := NewController(clientset, services, ingresses)

	// Ctrl+C 或收到 SIGTERM 时取消 ctx，进程随之退出。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 5. 启动 Informer，等缓存同步完成之后再启动 worker。
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), services.Informer().HasSynced, ingresses.Informer().HasSynced) {
		log.Fatalln("等待缓存同步失败")
	}
	log.Println("ingress-manager 已启动，开始监听 Service")
	controller.Run(ctx)
	log.Println("ingress-manager 已退出")
}
```

```go
package main

import (
	"context"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	coreinformers "k8s.io/client-go/informers/core/v1"
	networkinginformers "k8s.io/client-go/informers/networking/v1"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	networkinglisters "k8s.io/client-go/listers/networking/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

const (
	// exposeAnnotation 写在 Service 上。值为 "true" 时，控制器为这个 Service 维护一个 Ingress。
	exposeAnnotation = "ingress/http"

	// workers 是同时处理队列的 goroutine 数量。
	workers = 5

	// maxRetries 是同一个 key 处理失败多少次后放弃。
	maxRetries = 10
)

// Controller 监听 Service，保证"Ingress 是否存在"与"Service 是否要求对外暴露"一致。
type Controller struct {
	// client 用来写 API Server。读操作一律走下面两个 lister，也就是走本地缓存。
	client        kubernetes.Interface
	serviceLister corelisters.ServiceLister
	ingressLister networkinglisters.IngressLister

	// queue 是限速队列，里面只放 key（namespace/name），不放对象。
	queue workqueue.TypedRateLimitingInterface[string]
}

// NewController 创建控制器并注册 EventHandler。必须在 Informer 启动之前调用。
func NewController(client kubernetes.Interface, services coreinformers.ServiceInformer,
	ingresses networkinginformers.IngressInformer) *Controller {
	c := &Controller{
		client:        client,
		serviceLister: services.Lister(),
		ingressLister: ingresses.Lister(),
		// 课程里的写法是 workqueue.NewNamedRateLimitingQueue(DefaultControllerRateLimiter(), name)。
		// v0.36 改成了带类型参数的版本，队列里放什么类型由 [string] 指定。
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "ingressManager"},
		),
	}

	// Service 新增、变化：把这个 Service 入队。
	_, _ = services.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueueService(obj) },
		UpdateFunc: func(oldObj, newObj interface{}) {
			// 内容没有变化的更新（例如重新 List 之后产生的通知）不需要处理。
			if reflect.DeepEqual(oldObj, newObj) {
				return
			}
			c.enqueueService(newObj)
		},
	})

	// Ingress 被删除（例如有人手动删掉了）：把它所属的 Service 入队，由 syncService 重新创建。
	_, _ = ingresses.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		DeleteFunc: func(obj interface{}) { c.enqueueOwnerService(obj) },
	})

	return c
}

// enqueueService 把一个 Service 对象变成队列里的一个 key。
func (c *Controller) enqueueService(obj interface{}) {
	// 删除事件里拿到的可能是"墓碑"（DeletedFinalStateUnknown），DeletionHandlingMetaNamespaceKeyFunc 会处理它。
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		utilruntime.HandleError(err)
		return
	}
	c.queue.Add(key)
}

// enqueueOwnerService 在 Ingress 被删除时，找到它的属主 Service 并入队。
func (c *Controller) enqueueOwnerService(obj interface{}) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	ingress, ok := obj.(*networkingv1.Ingress)
	if !ok {
		return
	}
	owner := metav1.GetControllerOf(ingress)
	if owner == nil || owner.Kind != "Service" {
		return
	}
	c.queue.Add(ingress.Namespace + "/" + ingress.Name)
}

// Run 启动 worker 并阻塞，直到 ctx 被取消。
func (c *Controller) Run(ctx context.Context) {
	defer utilruntime.HandleCrashWithContext(ctx)
	defer c.queue.ShutDown()

	// 课程里的写法是 go wait.Until(c.worker, time.Minute, stopCh)。
	// v0.36 的等价写法是 wait.UntilWithContext；worker 只在队列关闭时才返回，所以这个周期平时不起作用。
	for i := 0; i < workers; i++ {
		go wait.UntilWithContext(ctx, c.runWorker, time.Minute)
	}
	<-ctx.Done()
}

// runWorker 不停地从队列取任务，直到队列关闭。
func (c *Controller) runWorker(ctx context.Context) {
	for c.processNextItem(ctx) {
	}
}

// processNextItem 取出一个 key 交给 syncService；失败则限速重试。返回 false 表示队列已关闭。
func (c *Controller) processNextItem(ctx context.Context) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	// Done 必须调用，否则这个 key 会一直被当作"处理中"，以后无法再次入队。
	defer c.queue.Done(key)

	if err := c.syncService(ctx, key); err != nil {
		c.handleError(ctx, key, err)
	}
	return true
}

// syncService 是"调谐"：读取 Service 当前的状态，决定要不要创建或删除 Ingress。
// 所有读取都来自本地缓存，只有创建和删除会访问 API Server。
func (c *Controller) syncService(ctx context.Context, key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return err
	}

	service, err := c.serviceLister.Services(namespace).Get(name)
	if apierrors.IsNotFound(err) {
		// Service 已经不存在。Ingress 上有指向 Service 的 OwnerReference，
		// 垃圾回收器会自动删除它，这里不需要做任何事。
		return nil
	}
	if err != nil {
		return err
	}

	wantsIngress := service.Annotations[exposeAnnotation] == "true"
	ingress, err := c.ingressLister.Ingresses(namespace).Get(name)
	switch {
	case wantsIngress && apierrors.IsNotFound(err):
		// 缓存里还没有这个 Ingress：创建它。如果它其实已经存在（缓存还没收到它的事件），
		// API Server 会返回 AlreadyExists，这也算处理完成。
		_, err := c.client.NetworkingV1().Ingresses(namespace).Create(ctx, newIngress(service), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	case wantsIngress:
		// Ingress 已经存在，不需要处理；如果是别的读取错误，原样返回。
		return err
	case err == nil:
		// Service 不再要求对外暴露：删除 Ingress。
		return c.client.NetworkingV1().Ingresses(namespace).Delete(ctx, ingress.Name, metav1.DeleteOptions{})
	case apierrors.IsNotFound(err):
		// 本来就没有 Ingress。
		return nil
	default:
		return err
	}
}

// handleError 在失败时安排一次限速重试；重试次数达到上限后放弃这个 key。
func (c *Controller) handleError(ctx context.Context, key string, err error) {
	if c.queue.NumRequeues(key) < maxRetries {
		c.queue.AddRateLimited(key)
		return
	}
	utilruntime.HandleErrorWithContext(ctx, err, "重试次数已达上限，放弃处理", "key", key)
	c.queue.Forget(key)
}

// newIngress 根据 Service 构造出要创建的 Ingress。
func newIngress(service *corev1.Service) *networkingv1.Ingress {
	pathType, ingressClassName := networkingv1.PathTypePrefix, "nginx"
	return &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      service.Name,
			Namespace: service.Namespace,
			// OwnerReference 的作用：Service 被删除时，垃圾回收器自动删除这个 Ingress。
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(service, corev1.SchemeGroupVersion.WithKind("Service")),
			},
		},
		Spec: networkingv1.IngressSpec{
			IngressClassName: &ingressClassName,
			Rules: []networkingv1.IngressRule{{
				Host: "example.com",
				IngressRuleValue: networkingv1.IngressRuleValue{
					HTTP: &networkingv1.HTTPIngressRuleValue{
						Paths: []networkingv1.HTTPIngressPath{{
							Path:     "/",
							PathType: &pathType,
							Backend: networkingv1.IngressBackend{
								Service: &networkingv1.IngressServiceBackend{
									Name: service.Name,
									Port: networkingv1.ServiceBackendPort{Number: 80},
								},
							},
						}},
					},
				},
			}},
		},
	}
}
```

| 图中的部分 | 代码位置 |
|---|---|
| ① 两个 Informer | `main` 里的 `factory.Core().V1().Services()` 和 `factory.Networking().V1().Ingresses()` |
| ② Service 的事件入队 | `NewController` 里注册的 `AddFunc`、`UpdateFunc` |
| ③ Ingress 被删除时入队 | `enqueueOwnerService` |
| ④ ⑤ | `Run`、`processNextItem`、`syncService` |
| 创建 Ingress 并设置 OwnerReference | `newIngress` |

### 验证

控制器在集群外运行时，需要一个有权读取 Service、读写 Ingress 的账号。在集群内运行时，使用下面的部署清单（与课程的清单内容一致，去掉了代码里没有用到的 `update` 权限）：

```yaml
# 课程第 11 集的部署清单，内容与课程一致（ServiceAccount、ClusterRole、ClusterRoleBinding、Deployment）。
# 用法：kubectl apply -f ingressmanager/manifests/
apiVersion: v1
kind: ServiceAccount
metadata:
  name: ingress-manager-sa
  namespace: default
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: ingress-manager-role
rules:
- apiGroups: [""]
  resources: [services]
  verbs: [list, watch]
- apiGroups: [networking.k8s.io]
  resources: [ingresses]
  verbs: [list, watch, create, delete]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: ingress-manager-rb
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: ingress-manager-role
subjects:
- kind: ServiceAccount
  name: ingress-manager-sa
  namespace: default
---
apiVersion: apps/v1
kind: Deployment
metadata:
  labels:
    app: ingress-manager
  name: ingress-manager
spec:
  replicas: 1
  selector:
    matchLabels:
      app: ingress-manager
  template:
    metadata:
      labels:
        app: ingress-manager
    spec:
      serviceAccountName: ingress-manager-sa
      containers:
      - name: ingress-manager
        image: ingress-manager:1.0.0
```

```powershell
go build -o ingress-manager.exe ./ingressmanager
.\ingress-manager.exe -kubeconfig D:\k8s-operator-lab\kubeconfig-gpu-ops
```

在 WSL 里按下面的顺序操作，验证五种情况：

```bash
k="kubectl --kubeconfig /root/.kube/config.gpu-ops"

# 1) 创建带注解的 Service
$k apply -f - <<'EOF'
apiVersion: v1
kind: Service
metadata:
  name: demo
  annotations:
    ingress/http: "true"
spec:
  selector:
    app: demo
  ports:
  - port: 80
EOF
sleep 2; $k get ingress demo

# 2) 去掉注解
$k annotate service demo ingress/http-
sleep 2; $k get ingress

# 3) 加回注解
$k annotate service demo ingress/http=true
sleep 2; $k get ingress

# 4) 手动删除 Ingress
$k delete ingress demo --wait=false
sleep 3; $k get ingress

# 5) 删除 Service
$k delete service demo
sleep 3; $k get ingress
```

实际输出：

```
--- 1) 创建带注解的 Service 之后
Ingress demo: class=nginx host=example.com backend=demo owner=Service/demo
--- 2) 去掉注解之后
No resources found in default namespace.
--- 3) 重新加回注解之后
demo   nginx   example.com         80    2s
--- 4) 手动删除 Ingress 之后
demo   nginx   example.com         80    3s
--- 5) 删除 Service 之后
No resources found in default namespace.
```

- **1）** 控制器为 Service 创建了同名的 Ingress，它的属主是 Service。
- **2）3）** 注解决定 Ingress 的存在与否。
- **4）** Ingress 被手动删除后，③ 让控制器立刻重建了它。
- **5）** Service 被删除后，Ingress 被垃圾回收器自动删除。这一步不是控制器做的。

## 1.10 v1.36：缓存什么时候能看到我刚写入的数据

### 问题

调谐函数读取的是缓存，写入的是 API Server，两者之间存在时间差：

```
时间 ───────────────────────────────────────────────────────▶

第 1 次调谐        把 Node 写入 API Server，API Server 返回 rv=900
                   缓存里的 Node 还是 rv=871

第 2 次调谐        由另一个事件触发
                   缓存里的 Node 仍然是 rv=871，还没有看到 rv=900
                   如果调谐逻辑依赖"我刚才写进去的内容"，就会基于旧数据做判断

稍后               Watch 事件到达，缓存更新到 rv=900
```

什么样的逻辑会出问题：例如「检查我写入的字段是否存在，不存在就再写一次」。第 2 次调谐看不到这个字段，于是再写一次；写入又触发一次调谐，形成循环。再例如「在上一次写入的数值上加 1」，会重复累加。

### v1.36 提供的工具

client-go v0.36 让缓存能够回答「我已经看到了哪个 resourceVersion」：

| 机制 | 位置 | 作用 |
|---|---|---|
| Reflector 把 Bookmark 的 RV 告诉缓存 | `reflector.go` 的 `handleAnyWatch`，调用 `store.Bookmark(rv)` | 即使没有对象变化，缓存也能更新自己见过的 RV |
| 对象写入缓存时记录 RV | `thread_safe_store.go` 的 `Update`、`Replace` | 缓存记住最新写入对象的 RV |
| 查询缓存见过的最新 RV | `Store.LastStoreSyncResourceVersion()` | 需要 `AtomicFIFO` 特性门控开启，v0.36 默认开启 |

**使用方法**：

1. 写入对象后，记下 API Server 返回的 `metadata.resourceVersion`（写操作返回的对象里带有它）。
2. 下一次调谐时比较：如果 `LastStoreSyncResourceVersion()` 小于记下的值，说明 Watch 事件还没有到达，缓存里还没有这次写入。此时不应当按照缓存做判断，应该稍后再处理。

这样判断之所以可靠，是因为 Watch 事件按 RV 的顺序到达：只要缓存已经见过一个不小于我的写入的 RV，就说明我的那次写入已经反映在缓存里了。

1.8 节的输出里有这一项：节点打标签之后，对象的 `resourceVersion=900`，同一时刻「缓存最新 resourceVersion」也是 900。

**在 controller-runtime 里**：v0.24.1 的 `cache.Informer` 接口没有把底层缓存暴露出来，所以拿不到这个值。第 3 章的 Oversell Operator 用同样的思路自己实现了它：记住每次写入返回的 RV，调谐时与缓存里对象的 RV 比较。

### 自测

1. Reflector 为什么要先 List 再 Watch，而不是只使用 Watch？
2. Watch 断开之后，Reflector 怎样决定是继续 Watch 还是重新 List？
3. DeltaFIFO 的 `items` 和 `queue` 分别保存什么？为什么同一个 key 在 `queue` 里只出现一次？
4. 一个对象在队列里等待期间被修改了三次，DeltaFIFO 的 `Pop` 会返回什么？v0.36 默认的 RealFIFO 呢？
5. `WaitForCacheSync` 等待的条件是什么？
6. WorkQueue 的 `dirty` 和 `processing` 分别解决什么问题？
7. 为什么 EventHandler 里只做 `queue.Add(key)`，不直接处理对象？
8. 一个 EventHandler 处理得很慢，会影响 Reflector 接收事件吗？会带来什么问题？

<details>
<summary>答案</summary>

1. Watch 只推送建立之后发生的变化，已有的对象不会出现。List 先给出一份完整的快照和一个 resourceVersion，Watch 再从这个 version 开始推送增量。
2. 带着最近一次记录的 resourceVersion 重新 Watch。如果服务端返回 410 Gone，说明这期间的事件已经无法补齐，于是重新 List。
3. `items` 保存「key → 这个 key 的一列事件」，`queue` 保存 key 的排队顺序。一个 key 第一次有事件时进入 `queue`，之后的事件只追加到 `items` 里。
4. DeltaFIFO 一次返回包含全部四个事件的一列（新增加上三次修改）。RealFIFO 返回四次，每次一个事件。
5. 第一批数据（List 的结果）已经全部被消费并且写入了缓存，也就是 `HasSynced()` 返回 true。
6. `dirty` 记录哪些元素需要处理，用来去重；`processing` 记录哪些元素正在被处理，让 `Done` 知道处理期间是否又收到过同一个元素。
7. 事件到达的时间和处理的时间之间有间隔，对象可能已经又变了。只放 key，处理时才能从缓存取到最新的对象。另外回调运行在 Informer 的通知流程里，耗时的处理会耽误后续事件的分发。
8. 不影响。每个 EventHandler 有自己的 goroutine 和缓冲区，Reflector 照常工作。但是来不及处理的通知会堆在缓冲区里，持续堆积会耗尽内存。

</details>
