# 第 2 章：从 CRD 到 Kubebuilder（对应教程第 12–21 集）

课程的后半部分依次是：CRD（第 12 集）、code-generator（第 13 集）、controller-tools（第 14 集）、api 与 apimachinery（第 15 集）、CRD 实战（第 16 集）、kubebuilder 脚手架（第 17 集）、controller-runtime（第 18–21 集）、Webhook（第 22、24 集）、Controller 实现（第 23 集）和 Operator-SDK（第 25 集）。

本章按这个顺序展开，每一节都使用课程仓库里的示例，并改写成 v1.36 的版本：

| 集 | 讲义标题 | 课程仓库里的示例 | 本章小节 |
|---|---|---|---|
| 12 | CRD 介绍 | `12/crd.yml`、`12/cr.yml` | 2.1 |
| 13 | code-generator 介绍 | `13/`（为 Foo 生成的客户端） | 2.2 |
| 14 | controller-tools 介绍 | `14/`（手写标记，生成 CRD） | 2.3 |
| 15 | api 和 apimachinery 介绍 | 无代码 | 2.4 |
| 16 | CRD 实战 | `16/app-controller` | 2.2 的结尾 |
| 17 | kubebuilder 脚手架 | `kubebuilder-demo` | 2.5 |
| 18–21 | controller-runtime、Manager、Controller、Cluster/Client/Cache | `kubebuilder-demo/main.go` | 2.6 |
| 22、24 | Webhook | `kubebuilder-demo/api/v1beta1/app_webhook.go` | 2.7 |
| 23 | Controller 实现 | `kubebuilder-demo/controllers/app_controller.go` | 2.6、第 3 章 |
| 25 | Operator-SDK | `operator-sdk/` | 2.8 |

课程使用的工具版本与本章使用的版本：

| 工具 | 课程 | 本章 | 主要变化 |
|---|---|---|---|
| Kubernetes、client-go | v1.23.3、v0.23.3 | v1.36、v0.36.7 | 见第 0 章 |
| code-generator | v0.23.3 | v0.36.7 | `generate-groups.sh` 已删除，改用 `kube_codegen.sh` |
| controller-tools | v0.8.0 | v0.21.0 | CRD 输出参数的写法变了；不允许在 CRD 中使用浮点数 |
| kubebuilder | v3 | v4.15.0 | 目录结构从 `main.go` 加 `controllers/` 变为 `cmd/main.go` 加 `internal/controller/` |
| controller-runtime | v0.11 | v0.24.1 | Manager 选项、Webhook 接口都有变化 |

## 2.1 CRD：给 Kubernetes 增加一种资源（第 12 集）

### 原理

课程第 12 集把 CRD 的用法分成三步：

1. **注册自定义资源**：提交一个 `CustomResourceDefinition`。此后 Kubernetes 就知道这种资源的存在。
2. **使用自定义资源**：像使用 Pod 一样提交这种资源的对象（Custom Resource，简称 CR）。
3. **删除自定义资源**：不再需要时删除 CRD。

```
① 注册：kubectl apply -f crd.yaml
   CustomResourceDefinition
        name: demos.example.com
        group: example.com      versions: [v1]      names: {plural: demos, kind: Demo}
                 │
                 │  API Server 里的 apiextensions 模块为它建立 REST 路径
                 ▼
   /apis/example.com/v1/demos
                 │
② 使用：kubectl apply -f cr.yaml
                 │  API Server 先用 CRD 里的 schema 校验，通过后存入 etcd
                 ▼
   Demo 对象 crd-demo
                 │
                 │  可以像内置资源一样 get、list、watch
                 ▼
③ 删除：kubectl delete -f crd.yaml（CRD 下的所有 CR 也会被删除）
```

课程讲义列出的 CRD 的几项功能，以及它们在 YAML 里的位置：

| 功能 | 字段 | 作用 |
|---|---|---|
| 合法性验证 | `schema.openAPIV3Schema` 里每个字段的 `pattern`、`type`、`minimum` 等 | 不满足要求的对象会被 API Server 拒绝 |
| 设置默认值 | 字段上的 `default` | 创建对象时没有填写的字段自动取这个值 |
| 附加字段（打印列） | `additionalPrinterColumns` | `kubectl get` 时显示的列 |
| 子资源 | `subresources.status`、`subresources.scale` | 启用 `/status` 和 `/scale` 子资源 |
| Finalizers | 对象的 `metadata.finalizers` | 删除对象前先执行清理逻辑 |
| 多版本 | 多个 `versions` 加 `conversion` | 不同版本之间的转换，需要 Webhook |

**子资源**：CRD 只支持 `status` 和 `scale` 两种子资源。启用 `status` 子资源之后，对主资源的修改不再影响 `status`，`status` 只能通过 `/status` 路径单独读写。这样使用者和控制器可以各自修改自己负责的部分，不会互相覆盖。

**Finalizer**：对象的 `metadata.finalizers` 列表非空时，执行删除操作只会设置 `metadata.deletionTimestamp`，对象仍然存在。控制器看到 `deletionTimestamp` 之后执行清理，然后从 `finalizers` 里移除自己；列表变空时对象才真正被删除。第 3、4 章的两个 Operator 都用到它。

**多版本**（课程讲义的写法，v1.36 不变）：

```yaml
versions:
- name: v1
  served: true
  storage: true
- name: v2
  served: true
  storage: false
conversion:
  strategy: Webhook
  webhook:
    conversionReviewVersions: ["v1"]
    clientConfig:
      service:
        namespace: default
        name: example-conversion-webhook-server
        path: /crdconvert
```

存储版本只能有一个。客户端使用哪个版本，API Server 就通过 Webhook 在存储版本和客户端版本之间转换。

### 代码

下面是课程 `12/crd.yml` 的扩展版本，补全了讲义中提到的校验、默认值、打印列和子资源。v1.36 上仍然使用 `apiextensions.k8s.io/v1`。

```yaml
# 课程第 12 集的 Demo CRD，补全了讲义里提到的几项功能：
# 字段校验（pattern）、默认值（default）、附加打印列（additionalPrinterColumns）、子资源（status、scale）。
# v1.36 上仍然使用 apiextensions.k8s.io/v1，与课程相比只有结构化 schema 的写法要求更严格。
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  # 名字必须是 <复数资源名>.<组名>
  name: demos.example.com
spec:
  # 组名，对应的 REST 路径是 /apis/<组>/<版本>
  group: example.com
  names:
    plural: demos
    singular: demo
    kind: Demo
    shortNames:
    - dm
  scope: Namespaced
  versions:
  - name: v1
    served: true
    storage: true
    subresources:
      # 启用 status 子资源之后，status 只能通过 /status 单独读写
      status: {}
      # 启用 scale 子资源之后，可以 kubectl scale
      scale:
        specReplicasPath: .spec.replicas
        statusReplicasPath: .status.availableReplicas
    schema:
      openAPIV3Schema:
        type: object
        properties:
          spec:
            type: object
            properties:
              name:
                type: string
                # 合法性验证：只接受 test
                pattern: '^test$'
              replicas:
                type: integer
                minimum: 0
                # 设置默认值
                default: 3
          status:
            type: object
            properties:
              availableReplicas:
                type: integer
              ready:
                type: boolean
    additionalPrinterColumns:
    - name: CR-Name
      type: string
      jsonPath: .spec.name
    - name: Replicas
      type: integer
      jsonPath: .spec.replicas
    - name: Ready
      type: boolean
      jsonPath: .status.ready
```

使用它的自定义资源（课程 `12/cr.yml`）：

```yaml
apiVersion: "example.com/v1"
kind: Demo
metadata:
  name: crd-demo
spec:
  name: test
```

一个不满足校验规则的自定义资源：

```yaml
apiVersion: "example.com/v1"
kind: Demo
metadata:
  name: crd-invalid
spec:
  name: something-else
```

### 验证

```bash
kubectl apply -f crd.yaml
kubectl wait --for=condition=Established crd/demos.example.com --timeout=30s
kubectl api-resources --api-group=example.com

kubectl apply -f cr.yaml
kubectl get dm                                   # dm 是 shortNames 里定义的简称

kubectl apply -f cr-invalid.yaml

# status 子资源
kubectl patch dm crd-demo --type merge -p '{"status":{"ready":true}}'
kubectl patch dm crd-demo --subresource=status --type merge -p '{"status":{"ready":true}}'

# scale 子资源
kubectl scale dm crd-demo --replicas=5

# finalizer
kubectl patch dm crd-demo --type merge -p '{"metadata":{"finalizers":["example.com/finalizer"]}}'
kubectl delete dm crd-demo --wait=false
kubectl get dm crd-demo -o jsonpath='{.metadata.deletionTimestamp}{"\n"}'
kubectl patch dm crd-demo --type merge -p '{"metadata":{"finalizers":null}}'
```

在 kind v1.36.4 上的实际输出：

```
--- 1) 注册 CRD
customresourcedefinition.apiextensions.k8s.io/demos.example.com created
NAME    SHORTNAMES   APIVERSION       NAMESPACED   KIND
demos   dm           example.com/v1   true         Demo
--- 2) 创建一个合法的自定义资源
demo.example.com/crd-demo created
   默认值：replicas=3（yaml 里没有写这个字段）
NAME       CR-NAME   REPLICAS   READY
crd-demo   test      3
--- 3) 创建一个不满足 pattern 的资源
   The Demo "crd-invalid" is invalid: spec.name: Invalid value: "something-else": spec.name in body should match '^test$'
--- 4) status 子资源：只能通过 /status 写入
   通过主资源修改 status，结果 ready=
   通过 /status 修改，结果 ready=true
NAME       CR-NAME   REPLICAS   READY
crd-demo   test      3          true
--- 5) scale 子资源
   scale 之后 spec.replicas=5
--- 6) finalizer：清理完成之前删除不会生效
   带有 finalizer 的对象执行 delete 之后：
   deletionTimestamp=2026-12-06T17:15:28Z finalizers=["example.com/finalizer"]
   移除 finalizer 之后：No resources found in default namespace.
```

- **2）** `replicas` 没有填写，API Server 按照默认值补成了 3；`kubectl get dm` 显示的列来自 `additionalPrinterColumns`。
- **3）** `spec.name` 不满足 `pattern`，API Server 拒绝创建。
- **4）** 通过主资源修改 `status` 不起作用，通过 `/status` 修改才生效。
- **6）** 带有 finalizer 的对象执行删除之后，`deletionTimestamp` 被设置，对象仍然存在；移除 finalizer 之后对象才消失。

## 2.2 code-generator：为自定义资源生成客户端（第 13 集）

### 原理

课程第 13 集提出的问题是：client-go 为每种内置资源提供了 clientset 和 informer，怎样对自定义资源做同样的事？有两种方式：

| 方式 | 做法 | 特点 |
|---|---|---|
| DynamicClient | 用 GVR 描述资源，操作 `Unstructured` | 不需要生成代码；字段都要用字符串访问，没有编译期检查 |
| code-generator | 根据 Go 类型生成 clientset、informer、lister | 使用方式与内置资源完全相同；修改类型之后需要重新生成 |

**code-generator 生成的文件**

```
pkg/apis/crd.example.com/v1/          需要自己写的部分
├── doc.go                             包级别的标记
├── types.go                           资源的 Go 类型，带有 +genclient 等标记
├── register.go                        SchemeGroupVersion、AddToScheme
└── zz_generated.deepcopy.go           ← deepcopy-gen 生成

pkg/generated/                         由生成器产生，不要手动修改
├── clientset/versioned/               ← client-gen：typed 客户端和 clientset
├── informers/externalversions/        ← informer-gen：SharedInformerFactory
├── listers/crd.example.com/v1/        ← lister-gen：带类型、带名字空间的读取接口
└── applyconfiguration/                ← applyconfiguration-gen：Server Side Apply 使用的配置对象
```

**常用的标记**（课程讲义的内容，v0.36 含义不变）

| 标记 | 写在哪里 | 作用 |
|---|---|---|
| `+k8s:deepcopy-gen=package` | `doc.go` | 为这个包里的所有类型生成 DeepCopy |
| `+groupName=crd.example.com` | `doc.go` | 声明 API 组名 |
| `+genclient` | 资源类型上方 | 为它生成客户端 |
| `+k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object` | 资源类型和 List 类型上方 | 生成 `DeepCopyObject` 方法，使它满足 `runtime.Object` 接口 |
| `+genclient:noStatus` | 资源类型上方 | 不生成 `UpdateStatus` 方法 |
| `+genclient:nonNamespaced` | 资源类型上方 | 集群级资源 |
| `+genclient:noVerbs` | 资源类型上方 | 不生成任何操作方法，只用 `+genclient:method` 指定的方法 |
| `+genclient:onlyVerbs=create,delete` | 资源类型上方 | 只生成列出的方法 |
| `+genclient:skipVerbs=get,list,...` | 资源类型上方 | 不生成列出的方法 |
| `+genclient:method=Create,verb=create,result=...` | 资源类型上方 | 自定义一个方法 |

**v1.36 的命令变化。** 课程使用的 `generate-groups.sh` 在 v0.36 的 code-generator 里已经被删除，运行它会提示：

```
ERROR: generate-groups.sh has been removed.
ERROR: Please use k8s.io/code-generator/kube_codegen.sh instead.
```

`kube_codegen.sh` 不再使用 `--output-base` 和 GOPATH 式的目录，它提供三个函数：

| 函数 | 生成什么 | 常用参数 |
|---|---|---|
| `kube::codegen::gen_helpers` | deepcopy、默认值、转换等 | `<输入目录>` |
| `kube::codegen::gen_client` | clientset、informer、lister、applyconfiguration | `--output-dir`、`--output-pkg`、`--with-watch`、`--with-applyconfig`、`<输入目录>` |
| `kube::codegen::gen_openapi` | OpenAPI 定义 | 本教程没有使用 |

在这台 Windows 机器上实际运行时还遇到三个问题，都已经在下面的脚本里处理：

1. 生成器加载 Go 包之前需要完整的 `go.sum`，所以必须先执行 `go mod tidy`。
2. v0.36.7 的 code-generator 仓库里没有脚本默认使用的 `hack/boilerplate.go.txt`，需要用 `--boilerplate` 指定自己的文件头。
3. `informer-gen` 在 Windows 上会把 3 个文件的 `package` 声明写成带反斜杠的路径。文件已经生成，只需要把这 3 行改回来。在 Linux 或 macOS 上没有这个问题。

### 代码

**资源的 Go 类型**（课程 `13/` 的写法，v0.36 不需要修改）：

```go
// +k8s:deepcopy-gen=package
// +groupName=crd.example.com
package v1
```

```go
package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Foo is a specification for a Foo resource
type Foo struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   FooSpec   `json:"spec"`
	Status FooStatus `json:"status"`
}

// FooSpec is the spec for a Foo resource
type FooSpec struct {
	DeploymentName string `json:"deploymentName"`
	Replicas       *int32 `json:"replicas"`
}

// FooStatus is the status for a Foo resource
type FooStatus struct {
	AvailableReplicas int32 `json:"availableReplicas"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// FooList is a list of Foo resources
type FooList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata"`

	Items []Foo `json:"items"`
}
```

```go
// Package v1 contains API Schema definitions for the crd v1 API group.
package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// SchemeGroupVersion is group version used to register these objects.
var SchemeGroupVersion = schema.GroupVersion{Group: "crd.example.com", Version: "v1"}

// Kind takes an unqualified kind and returns back a Group qualified GroupKind.
func Kind(kind string) schema.GroupKind {
	return SchemeGroupVersion.WithKind(kind).GroupKind()
}

// Resource takes an unqualified resource and returns a Group qualified GroupResource.
func Resource(resource string) schema.GroupResource {
	return SchemeGroupVersion.WithResource(resource).GroupResource()
}

var (
	// SchemeBuilder initializes a scheme builder.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)
	// AddToScheme is a global function that registers this API group & version to a scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

// Adds the list of known types to Scheme.
func addKnownTypes(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(SchemeGroupVersion,
		&Foo{},
		&FooList{},
	)
	metav1.AddToGroupVersion(scheme, SchemeGroupVersion)
	return nil
}
```

**生成脚本**（课程 `hack/update-codegen.sh` 的 v0.36 版本）：

```bash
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
```

**使用生成的客户端**（课程 `13/github.com/operator-crd/main.go` 的完整版本）：

```go
// code-generator-demo：课程第 13 集的示例，按 v0.36 改写。
// Foo 这个自定义资源的 clientset、informer、lister 都由 code-generator 生成，
// 使用方式与内置资源完全相同。运行：go run . -kubeconfig <kind 集群的 kubeconfig 文件>
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"

	fooV1 "github.com/pro12221/operator-crd/pkg/apis/crd.example.com/v1"
	clientset "github.com/pro12221/operator-crd/pkg/generated/clientset/versioned"
	informers "github.com/pro12221/operator-crd/pkg/generated/informers/externalversions"
	listers "github.com/pro12221/operator-crd/pkg/generated/listers/crd.example.com/v1"
)

func main() {
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig 文件路径")
	flag.Parse()

	config, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		fmt.Fprintln(os.Stderr, "读取 kubeconfig 失败:", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1) 生成的 clientset：CrdV1() 对应 API 组 crd.example.com 的 v1 版本。
	client, err := clientset.NewForConfig(config)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 clientset 失败:", err)
		os.Exit(1)
	}
	list, err := client.CrdV1().Foos("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "List Foo 失败:", err)
		os.Exit(1)
	}
	for i := range list.Items {
		fmt.Printf("List:   %s deploymentName=%q\n", list.Items[i].Name, list.Items[i].Spec.DeploymentName)
	}

	// 2) 生成的 Informer 和 Lister：与第 1 章里内置资源的用法相同。
	factory := informers.NewSharedInformerFactory(client, 0)
	foos := factory.Crd().V1().Foos()
	var fooLister listers.FooLister = foos.Lister()
	_, _ = foos.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			foo := obj.(*fooV1.Foo)
			// Lister 读取的是 Informer 的本地缓存。
			cached, err := fooLister.Foos(foo.Namespace).Get(foo.Name)
			if err == nil {
				fmt.Printf("Watch:  ADDED %s，缓存里的 replicas=%v\n", cached.Name, replicas(cached))
			}
		},
		UpdateFunc: func(_, newObj interface{}) {
			foo := newObj.(*fooV1.Foo)
			fmt.Printf("Watch:  MODIFIED %s replicas=%v\n", foo.Name, replicas(foo))
		},
		DeleteFunc: func(obj interface{}) {
			foo := obj.(*fooV1.Foo)
			fmt.Printf("Watch:  DELETED %s\n", foo.Name)
		},
	})

	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), foos.Informer().HasSynced) {
		fmt.Fprintln(os.Stderr, "等待缓存同步失败")
		os.Exit(1)
	}
	fmt.Println(">>> Foo 的缓存已同步，创建或修改 Foo 即可看到事件（Ctrl+C 退出）")
	<-ctx.Done()
}

func replicas(foo *fooV1.Foo) int32 {
	if foo.Spec.Replicas == nil {
		return 0
	}
	return *foo.Spec.Replicas
}
```

| 生成的内容 | 使用位置 |
|---|---|
| clientset | `clientset.NewForConfig`、`client.CrdV1().Foos("default").List(...)` |
| Informer | `informers.NewSharedInformerFactory`、`factory.Crd().V1().Foos().Informer()` |
| Lister | `foos.Lister()`、`fooLister.Foos(namespace).Get(name)` |

### 验证

```bash
# 获取 code-generator，并切换到与 client-go 一致的版本（这台机器上 GitHub 的 HTTPS 访问不通，使用 SSH 地址）
git clone --branch v0.36.7 --depth 1 git@github.com:kubernetes/code-generator.git

# 在工程根目录下执行（CODEGEN_DIR 指向 code-generator 仓库）
CODEGEN_DIR=/path/to/code-generator KUBE_CODEGEN_TAG=v0.36.7 bash hack/update-codegen.sh
```

脚本的实际输出（省略了下载依赖的行）：

```
Generating deepcopy code for 1 targets
Generating applyconfig code for 1 targets
Generating client code for 1 targets
Generating lister code for 1 targets
Generating informer code for 1 targets
F1207 01:27:07.463731    20648 main.go:56] Error: failed executing generator: ... illegal character U+005C '\' ...
代码生成完成
```

最后一行之前的 `Error` 来自 `informer-gen`，也就是上面说的第 3 个问题。文件已经全部生成，脚本随后修正了 `package` 声明，并用 `go build ./...` 确认结果可以编译。生成之后 `pkg/generated` 下有 26 个 Go 文件。

在集群上使用：

```bash
kubectl apply -f manifests/crd.yaml
kubectl apply -f manifests/example-foo.yaml
go run . -kubeconfig <kind 集群的 kubeconfig 文件>
```

实际输出：

```
List:   crd-test deploymentName="nginx"
Watch:  ADDED crd-test，缓存里的 replicas=3
>>> Foo 的缓存已同步，创建或修改 Foo 即可看到事件（Ctrl+C 退出）
Watch:  ADDED foo-2，缓存里的 replicas=1
Watch:  MODIFIED crd-test replicas=5
```

- 第一行是生成的 clientset 直接访问 API Server 的结果。
- `ADDED` 两行来自 Informer 的初始数据和新创建的 `foo-2`；`foo-2` 没有填写 `replicas`，取的是 CRD 里的默认值 1。
- `MODIFIED` 是修改 `crd-test` 的 `replicas` 之后收到的事件。

**课程第 16 集的 CRD 实战**（`16/app-controller`）是同一个思路的完整版本：用 code-generator 为 `App` 资源生成客户端，然后按第 1 章 1.9 节的结构编写控制器，为每个 App 创建 Deployment、Service 和 Ingress。它的控制器代码使用的也是 `workqueue.NewNamedRateLimitingQueue`、`wait.Until`、`runtime.HandleError` 这些 v0.23 的写法，按 1.9 节的对照表替换即可。

**kubebuilder 工程为什么不需要 code-generator**：controller-runtime 的 `client.Client` 通过 Scheme 识别类型，用同一套 `Get`、`List`、`Patch` 方法就能操作任何资源。kubebuilder 只用 controller-tools 生成 deepcopy、CRD 和 RBAC，见下一节。

## 2.3 controller-tools：根据标记生成 CRD 和 deepcopy（第 14 集）

### 原理

课程第 14 集的做法是：在 Go 类型上写标记，再用 `controller-gen` 生成 CRD 和 deepcopy。

| 课程（controller-tools v0.8.0） | v0.21.0 |
|---|---|
| `go install ./cmd/controller-gen` 和 `type-scaffold` | `go install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0`；`type-scaffold` 已不再需要 |
| `controller-gen crd paths=./... output:crd:dir=config/crds` | `controller-gen crd paths=<模块路径>/... output:crd:artifacts:config=config/crd/bases` |
| `controller-gen object paths=./...` | `controller-gen object:headerFile="hack/boilerplate.go.txt" paths=<模块路径>/...` |

`controller-gen` 根据标记做三类事情：

| 参数 | 生成什么 | 依据的标记 |
|---|---|---|
| `object` | `zz_generated.deepcopy.go` | `+kubebuilder:object:root=true` |
| `crd` | `config/crd/bases/` 下的 CRD YAML | 字段上的 `+kubebuilder:validation:*`，类型上的 `+kubebuilder:resource`、`+kubebuilder:subresource`、`+kubebuilder:printcolumn` |
| `rbac` | `config/rbac/role.yaml` | Reconciler 类型上方的 `+kubebuilder:rbac` |

**`zz_generated.deepcopy.go` 是做什么的**

Informer 缓存里的一个对象会被多个地方同时读取。任何想要修改对象的地方都必须先拿到自己的一份副本，否则会改到缓存里的数据，或者与其他读取者发生数据竞争。这份文件为每个类型实现两个方法：

- `DeepCopy()`：返回一个新的、完全独立的对象。
- `DeepCopyInto(out)`：把自己完整复制到另一个对象里。

控制器每次从缓存读取对象时（例如 controller-runtime 的 `r.Get`），底层都会调用 `DeepCopyObject()`，它内部调用的就是这些方法。

修改了 `_types.go` 之后必须重新生成这个文件，否则新增的字段不会被复制，编译时也可能报 `missing method DeepCopyObject`。

**常用的校验标记**

| 标记 | 生成的 CRD 内容 | 作用 |
|---|---|---|
| `+kubebuilder:validation:Required` | `required` 列表里加上这个字段 | 必填 |
| `+optional` | 不加入 `required` | 可选；需要与 json 标签里的 `omitempty` 或 `omitzero` 一致 |
| `+kubebuilder:validation:Minimum=0`、`Maximum=900` | `minimum`、`maximum` | 数值范围 |
| `+kubebuilder:validation:MinProperties=1` | `minProperties` | map 至少有几个键 |
| `+kubebuilder:validation:Pattern=...` | `pattern` | 字符串的正则表达式 |
| `+kubebuilder:validation:Enum=Planned;Evicted;Blocked` | `enum` | 只能取列出的值 |
| `+kubebuilder:validation:XValidation:rule="...",message="..."` | `x-kubernetes-validations` | CEL 表达式，可以跨多个字段 |
| `+kubebuilder:default=true` | `default` | 默认值 |
| `+listType=map`、`+listMapKey=type` | `x-kubernetes-list-type`、`x-kubernetes-list-map-key` | 列表按照指定的键保持唯一 |
| `+kubebuilder:validation:Type=string` | `type` | 强制指定类型，常用于枚举 |

**类型上的标记**

| 标记 | 作用 |
|---|---|
| `+kubebuilder:object:root=true` | 这是一个资源类型，为它生成 deepcopy |
| `+kubebuilder:subresource:status` | 启用 `/status` 子资源 |
| `+kubebuilder:resource:scope=Cluster` | 集群级资源；默认是名字空间级 |
| `+kubebuilder:resource:path=oversellpolicies,shortName=osp` | URL 中使用的复数名和 `kubectl get` 的简称 |
| `+kubebuilder:printcolumn:name=...,type=...,JSONPath=...` | `kubectl get` 显示的列 |

**RBAC 标记**（写在 Reconciler 类型上方）：

```go
// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
```

| 字段 | 含义 |
|---|---|
| `groups` | API 组；核心组（Pod、Node、Service 等）写成空字符串 `""` |
| `resources` | 资源名，用复数形式；子资源写成 `nodes/status`、`pods/eviction` |
| `verbs` | 允许的操作：`get`、`list`、`watch`、`create`、`update`、`patch`、`delete` |

原则是只给控制器实际用到的权限。

### 代码

下面是 kubebuilder 工程里的类型定义（`api/oversell/v1/oversellpolicy_types.go`，省略了文件头）。它同时用到了上面三类标记：

```go
package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// OversellPolicySpec defines the desired state of OversellPolicy.
type OversellPolicySpec struct {
	// nodeSelector selects the nodes this policy applies to. Every label must match.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinProperties=1
	NodeSelector map[string]string `json:"nodeSelector"`

	// cpuOvercommit is the extra CPU advertised on each selected node, as a percentage
	// of the physical allocatable CPU.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=900
	CPUOvercommit int32 `json:"cpuOvercommit"`
}

// OversellPolicyStatus defines the observed state of OversellPolicy.
type OversellPolicyStatus struct {
	// matchedNodes is the number of nodes that match spec.nodeSelector.
	// +optional
	MatchedNodes int32 `json:"matchedNodes"`

	// conditions represent the current state of the OversellPolicy resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="CPU-Extra",type=integer,JSONPath=`.spec.cpuOvercommit`
// +kubebuilder:printcolumn:name="Matched",type=integer,JSONPath=`.status.matchedNodes`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// OversellPolicy is the Schema for the oversellpolicies API
type OversellPolicy struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of OversellPolicy
	// +required
	Spec OversellPolicySpec `json:"spec"`

	// status defines the observed state of OversellPolicy
	// +optional
	Status OversellPolicyStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// OversellPolicyList contains a list of OversellPolicy
type OversellPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []OversellPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &OversellPolicy{}, &OversellPolicyList{})
		return nil
	})
}
```

对应的 RBAC 标记在 Reconciler 上方：

```go
// OversellPolicyReconciler reconciles a OversellPolicy object.
type OversellPolicyReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
```

### 验证

```powershell
# 安装工具（通过 goproxy.cn 下载并编译，不需要访问 GitHub）
go install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0

# 在工程根目录下执行
controller-gen object:headerFile="hack/boilerplate.go.txt" paths="github.com/pro12221/shell-operator/..."
controller-gen rbac:roleName=manager-role crd paths="github.com/pro12221/shell-operator/..." output:crd:artifacts:config=config/crd/bases
```

> `paths` 必须写成「模块路径/...」的形式。在这台机器上写成 Makefile 里的 `./...` 会报 `no Go files in <目录>`；`output` 的值里不能带有盘符。

标记与生成的 CRD 的对应关系（节选自 `config/crd/bases/oversell.example.com_oversellpolicies.yaml`）：

```yaml
              cpuOvercommit:
                description: cpuOvercommit is the extra CPU advertised on each selected node, as a
                  percentage of the physical allocatable CPU.
                maximum: 900          # +kubebuilder:validation:Maximum=900
                minimum: 0            # +kubebuilder:validation:Minimum=0
                type: integer
              nodeSelector:
                description: nodeSelector selects the nodes this policy applies to. Every label must
                  match.
                minProperties: 1       # +kubebuilder:validation:MinProperties=1
                type: object
            required:                 # +kubebuilder:validation:Required
            - cpuOvercommit
            - nodeSelector
```

RBAC 标记生成的 `config/rbac/role.yaml`（节选）：

```yaml
- apiGroups:
  - ""
  resources:
  - nodes
  verbs:
  - get
  - list
  - watch
- apiGroups:
  - oversell.example.com
  resources:
  - oversellpolicies/status
  verbs:
  - get
  - patch
  - update
```

向集群提交不满足规则的对象时，API Server 返回的错误（实测）：

```
The OversellPolicy "invalid-policy" is invalid: spec.cpuOvercommit: Invalid value: 1000: spec.cpuOvercommit in body should be less than or equal to 900
```

**一条必须遵守的约定：CRD 里不要使用浮点数。** controller-gen v0.21 对 `float64` 字段直接报错 `found float, the usage of which is highly discouraged`。所以本教程里的比例和百分比都是 `int32`。

## 2.4 api 与 apimachinery（第 15 集）

### 原理

课程第 15 集介绍了两个代码仓库：

| 仓库 | 内容 |
|---|---|
| `k8s.io/api` | 内置资源对象的定义，以及它们的注册 |
| `k8s.io/apimachinery` | 服务端和客户端共用的基础库 |

讲义在 api 部分留了一个问题：**自定义的类型怎样注册？** 答案在 apimachinery 的 Scheme 里，见下文。

**apimachinery 包含的内容**（课程讲义）

```
apimachinery
├── ObjectMeta 与 TypeMeta     所有对象共有的元数据
├── Scheme                     Go 类型的注册表，负责 Go 类型与 GVK 的转换
├── RESTMapper                 负责 GVK 与 GVR 的转换
├── 编码与解码                 JSON、protobuf
└── 版本转换                   不同版本之间的转换
```

**ObjectMeta 与 TypeMeta**

每个 Kubernetes 对象的 YAML 都包含这几个部分，它们与 Go 结构的对应关系是：

```
apiVersion: v1            ← TypeMeta.APIVersion
kind: Node                ← TypeMeta.Kind
metadata:                 ← ObjectMeta
  name: gpu-01
  namespace: default
  labels: ...
  resourceVersion: "900"
  uid: ...
spec: ...                 ← 各个资源自己的 Spec
status: ...               ← 各个资源自己的 Status
```

`TypeMeta` 和 `ObjectMeta` 都满足 `metav1.Object` 接口，所以像 `metav1.GetControllerOf`、`client.ObjectKey` 这样的通用工具可以对任何资源使用。

**Scheme**

Scheme 是一张双向的对照表：

| 方向 | 用到的函数 | 例子 |
|---|---|---|
| Go 类型 → GVK | `scheme.ObjectKinds(obj)` | `*corev1.Node` 对应 `/v1, Kind=Node` |
| GVK → Go 类型 | `scheme.New(gvk)` | `/v1, Kind=Pod` 创建出 `*corev1.Pod` |

注册内置类型的代码是 `clientgoscheme.AddToScheme(scheme)`。注册自定义类型的代码由 kubebuilder 生成，在每个 API 版本的 `groupversion_info.go` 里：

```go
var (
	SchemeBuilder = &scheme.Builder{GroupVersion: SchemeGroupVersion}
	AddToScheme   = SchemeBuilder.AddToScheme
)
```

然后在 `cmd/main.go` 的 `init` 函数里调用 `utilruntime.Must(oversellv1.AddToScheme(scheme))`。

讲义里提到 Scheme 的四项职责：

1. 注册类型对象。
2. 在类型对象与 GVK 之间转换。
3. 注册默认值处理方法。
4. 注册版本转换方法。

controller-runtime 的 Client 正是通过 Scheme 知道一个 Go 类型对应哪个 API 组和资源，然后用同一套 `Get`、`List`、`Create` 去操作它。

**RESTMapper**

RESTMapper 负责另一组对应关系：

```
GVK（Group、Version、Kind）          GVR（Group、Version、Resource）
/v1, Kind=Node             ──────▶   /v1, Resource=nodes      作用域 root
/v1, Kind=Pod              ──────▶   /v1, Resource=pods       作用域 namespace
apps/v1, Kind=Deployment   ──────▶   apps/v1, Resource=deployments
```

GVR 决定了 HTTP 请求的路径：`/api/v1/nodes`、`/api/v1/namespaces/default/pods`、`/apis/apps/v1/deployments`。真实程序里的对照表来自 DiscoveryClient，controller-runtime 在 Manager 启动时获取它。

**三个概念的分工**

| 概念 | 由谁定义 | 用途 |
|---|---|---|
| Kind | Go 类型 | 代码里使用的类型名 |
| Resource | API Server | URL 里的路径名，通常是 Kind 的小写复数 |
| GVK 与 GVR 的转换 | RESTMapper | 把代码里的类型变成 HTTP 请求的路径 |

### 代码

```go
// apimachinery：课程第 15 集"api 和 apimachinery 介绍"的演示。
// 展示 TypeMeta 与 ObjectMeta、Scheme（Go 类型与 GVK 的对应）、RESTMapper（GVK 与 GVR 的对应）和编码。
// 运行：go run .
package main

import (
	"bytes"
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
)

func main() {
	// ---------- 1) TypeMeta 与 ObjectMeta ----------
	// 每个 Kubernetes 对象的 Go 结构里都有这两部分，对应 YAML 里的 apiVersion/kind 和 metadata。
	node := &corev1.Node{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-01", Labels: map[string]string{"gpu": "true"}, ResourceVersion: "900"},
		Status:     corev1.NodeStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
	}
	data, _ := json.Marshal(node)
	fmt.Printf("① 对象序列化成 JSON：\n%s\n\n", data)

	// ---------- 2) Scheme：Go 类型与 GVK 的双向对应 ----------
	scheme := runtime.NewScheme()
	// clientgoscheme 里注册了全部内置资源。
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	// 自定义资源用自己的注册函数，例如 kubebuilder 生成的代码：
	//     utilruntime.Must(oversellv1.AddToScheme(scheme))

	// Go 类型 → GVK
	gvks, _, err := scheme.ObjectKinds(node)
	fmt.Printf("② Go 类型 %T 对应的 GVK：%v（错误：%v）\n", node, gvks, err)

	// GVK → Go 类型
	podGVK := corev1.SchemeGroupVersion.WithKind("Pod")
	obj, err := scheme.New(podGVK)
	fmt.Printf("③ 由 GVK %v 创建的对象类型：%T（错误：%v）\n", podGVK, obj, err)

	// 没有注册过的类型无法识别。
	unknown := schema.GroupVersionKind{Group: "oversell.example.com", Version: "v1", Kind: "OversellPolicy"}
	fmt.Printf("④ 自定义类型 %v 是否已注册：%v\n\n", unknown, scheme.Recognizes(unknown))

	// ---------- 3) RESTMapper：GVK 与 GVR 的对应 ----------
	// 真实程序里的 RESTMapper 通过 DiscoveryClient 从 API Server 获得，这里手工登记两个资源。
	mapper := restmapper()
	nodeGVK := corev1.SchemeGroupVersion.WithKind("Node")
	mapping, err := mapper.RESTMapping(nodeGVK.GroupKind(), nodeGVK.Version)
	fmt.Printf("⑤ GVK %v 对应 GVR %v，作用域 %s\n", nodeGVK, mapping.Resource, mapping.Scope.Name())

	podGVK2 := corev1.SchemeGroupVersion.WithKind("Pod")
	mapping, err = mapper.RESTMapping(podGVK2.GroupKind(), podGVK2.Version)
	fmt.Printf("⑥ GVK %v 对应 GVR %v，作用域 %s\n", podGVK2, mapping.Resource, mapping.Scope.Name())

	// ---------- 4) 编码：序列化时自动补全 apiVersion 和 kind ----------
	plain := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"}}
	withoutMeta, _ := json.Marshal(plain)
	fmt.Printf("⑦ 直接用 encoding/json 编码：%s\n", withoutMeta)

	codecs := serializer.NewCodecFactory(scheme)
	encoded := &bytes.Buffer{}
	err = codecs.LegacyCodec(corev1.SchemeGroupVersion).Encode(plain, encoded)
	fmt.Printf("   通过 CodecFactory 编码：%s（错误：%v）\n", encoded.String(), err)
}
```

### 验证

```powershell
go run .
```

实际输出：

```
① 对象序列化成 JSON：
{"kind":"Node","apiVersion":"v1","metadata":{"name":"gpu-01","resourceVersion":"900","labels":{"gpu":"true"}},"spec":{},"status":{"allocatable":{"cpu":"4"}, ...}}

② Go 类型 *v1.Node 对应的 GVK：[/v1, Kind=Node]（错误：<nil>）
③ 由 GVK /v1, Kind=Pod 创建的对象类型：*v1.Pod（错误：<nil>）
④ 自定义类型 oversell.example.com/v1, Kind=OversellPolicy 是否已注册：false

⑤ GVK /v1, Kind=Node 对应 GVR /v1, Resource=nodes，作用域 root
⑥ GVK /v1, Kind=Pod 对应 GVR /v1, Resource=pods，作用域 namespace
⑦ 直接用 encoding/json 编码：{"metadata":{"name":"demo","namespace":"default"},"spec":{"containers":null},"status":{}}
   通过 CodecFactory 编码：{"kind":"Pod","apiVersion":"v1","metadata":{"name":"demo","namespace":"default"},"spec":{"containers":null},"status":{}}
```

- **②③** Scheme 可以在 Go 类型和 GVK 之间双向查找。
- **④** 自定义类型在没有调用它的 `AddToScheme` 之前不在 Scheme 里。
- **⑤⑥** RESTMapper 把 Kind 转换成 URL 里使用的 Resource，并给出资源是集群级还是名字空间级。
- **⑦** 直接使用 `encoding/json` 时 `apiVersion` 和 `kind` 不会出现在结果里；通过 CodecFactory 编码时它们会被补上。与 API Server 通信必须使用后一种方式。

## 2.5 Kubebuilder 脚手架：工程的骨架（第 17 集）

### 原理

kubebuilder 是一组脚手架工具，它做三件事：

| 功能 | 具体内容 |
|---|---|
| 生成工程骨架 | `cmd/main.go`、API 类型、Reconciler、`config/` 下的部署清单、`Makefile` |
| 调用 controller-gen | `make generate` 生成 deepcopy，`make manifests` 生成 CRD 和 RBAC |
| 提供部署清单 | `config/` 下用 kustomize 组织的 YAML，`make deploy` 把它们部署到集群 |

课程的 `kubebuilder-demo` 使用 kubebuilder v3，生成的文件放在工程的根目录。v4 把它们分到了 `cmd/`、`api/<组>/<版本>/` 和 `internal/controller/<组>/` 下：

| 职责 | 课程（kubebuilder v3） | v4.15.0（`--multigroup`） |
|---|---|---|
| 程序入口 | `main.go` | `cmd/main.go` |
| API 类型 | `api/v1beta1/app_types.go` | `api/<组>/<版本>/<类型>_types.go` |
| 控制器 | `controllers/app_controller.go` | `internal/controller/<组>/<类型>_controller.go` |
| 部署清单 | `config/` | `config/` |
| 工程描述 | `PROJECT`（`layout: go.kubebuilder.io/v3`） | `PROJECT`（`layout: go.kubebuilder.io/v4`，`multigroup: true`） |

**目录结构**（下面是实际执行脚手架命令之后得到的结果，标注了哪些需要自己编写）

```
shell-operator/
├── cmd/main.go                              入口：创建 Manager，注册每个 Controller      自己修改
├── api/                                      API 类型，每种资源一个目录
│   └── oversell/v1/
│       ├── oversellpolicy_types.go           资源的 Go 类型和标记                       自己编写
│       ├── groupversion_info.go              组名、版本号、AddToScheme                  生成后不改
│       └── zz_generated.deepcopy.go          DeepCopy 方法                            make generate 生成
├── internal/controller/                      控制器，每种资源一个目录
│   └── oversell/oversellpolicy_controller.go Reconcile 和 RBAC 标记                     自己编写
├── config/                                   部署清单
│   ├── crd/bases/                            CRD                                        make manifests 生成
│   ├── rbac/role.yaml                        由 RBAC 标记汇总出的权限                   make manifests 生成
│   ├── manager/manager.yaml                  运行 Manager 的 Deployment                 生成后按需修改
│   ├── samples/                              自定义资源的示例                           自己修改
│   └── default/kustomization.yaml            把上面各项组合起来                         kubectl apply -k 使用
├── Makefile                                  generate、manifests、run、deploy 等目标
├── PROJECT                                   kubebuilder 的工程索引
└── go.mod                                    go 1.26.0，controller-runtime v0.24.1，k8s.io/* v0.36.0
```

**命令序列与每条命令生成的文件**

```powershell
# 1) 安装工具（通过 goproxy.cn 下载并编译）
go install sigs.k8s.io/kubebuilder/v4@v4.15.0
go install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0

# 2) 初始化工程。--multigroup 允许一个工程里有多个 API 组
mkdir D:\k8s-operator-lab\02-shell-operator
cd D:\k8s-operator-lab\02-shell-operator
kubebuilder init --domain example.com --repo github.com/pro12221/shell-operator --project-name shell-operator --multigroup

# 3) 为每种资源创建 API 和控制器
kubebuilder create api --group oversell --version v1 --kind OversellPolicy --resource --controller --namespaced=false

# 4) 修改 oversellpolicy_types.go 和 oversellpolicy_controller.go 之后，生成代码和清单
#    （Makefile 里的 make generate 和 make manifests 实际执行的就是这两条命令）
controller-gen object:headerFile="hack/boilerplate.go.txt" paths="github.com/pro12221/shell-operator/..."
controller-gen rbac:roleName=manager-role crd paths="github.com/pro12221/shell-operator/..." output:crd:artifacts:config=config/crd/bases

# 5) 给 cmd/main.go 加上 --kubeconfig 参数：在 import 里增加
#      "sigs.k8s.io/controller-runtime/pkg/client/config"
#    并在 flag.Parse() 之前增加一行 config.RegisterFlags(flag.CommandLine)
#    （原因和完整代码见 2.6 节）

# 6) 修改 oversellpolicy_types.go、oversellpolicy_controller.go 和 config/samples 里的示例之后，在集群外运行
go run ./cmd/main.go --kubeconfig D:\k8s-operator-lab\kubeconfig-gpu-ops
```

| 命令或参数 | 生成了什么 |
|---|---|
| `init --domain example.com` | `go.mod`、`Makefile`、`PROJECT`、`cmd/main.go`、`config/`、`hack/boilerplate.go.txt`。API 组名由 `<组>.<domain>` 组成 |
| `init --multigroup` | API 放在 `api/<组>/<版本>/`，控制器放在 `internal/controller/<组>/`。不加这个参数时，第二个 API 组会报 `multiple groups are not allowed by default` |
| `--repo` | Go 模块路径，所有 import 的前缀 |
| `create api --group oversell --version v1 --kind OversellPolicy` | `api/oversell/v1/` 下的三个文件、`internal/controller/oversell/` 下的控制器、`config/samples/` 里的示例，并在 `cmd/main.go` 里登记 Scheme 和控制器 |
| `--resource`、`--controller` | 分别表示生成 API 相关的文件和控制器文件 |
| `--namespaced=false` | 集群级资源（类型上的标记是 `+kubebuilder:resource:scope=Cluster`） |
| `controller-gen object` | `zz_generated.deepcopy.go` |
| `controller-gen crd` | `config/crd/bases/*.yaml` |
| `controller-gen rbac` | `config/rbac/role.yaml` |

**这台 Windows 机器上的三个实际情况**

1. `kubebuilder` 每次运行都会打印 `ERROR could not get plugins root ... host not supported: windows`。这只是它找不到可选的外部插件，不影响内置功能。
2. 本机没有 `make`。`kubebuilder create api` 会先生成全部文件，再尝试执行 `make generate`，最后报 `exec: "make": executable file not found in %PATH%`。文件已经生成好了，之后手动执行第 4 步的两条命令即可。
3. Makefile 里的 `paths="./..."` 在本机会报 `no Go files in <工程根目录>`，改成 `paths="<模块路径>/..."` 就正常。

**部署到集群**

```bash
# 在 WSL 里执行，<工程目录> 是 Windows 上的工程目录
cd /mnt/d/<工程目录>

# 1) 构建 linux 版本的程序（在 Windows 上执行：GOOS=linux go build -o bin/manager ./cmd）
# 2) 构建镜像并导入 kind
docker build -t shell-operator:dev -f Dockerfile.alpine bin
kind load docker-image shell-operator:dev --name <集群名>

# 3) 指定镜像名，等同于 make deploy 里的 kustomize edit set image controller=<镜像>
cat >> config/manager/kustomization.yaml <<'EOF'
images:
- name: controller
  newName: shell-operator
  newTag: dev
EOF

# 4) 部署。config/default 已经包含了 CRD、RBAC 和 Deployment
kubectl --kubeconfig <你的 kubeconfig> apply --server-side -k config/default
kubectl --kubeconfig <你的 kubeconfig> -n shell-operator-system get pods
```

kubebuilder 生成的 `Dockerfile` 使用 `gcr.io/distroless/static:nonroot` 作为最终镜像，这台机器访问不了 gcr.io，所以上面的命令使用了 `Dockerfile.alpine`：

```dockerfile
# kubebuilder 生成的 Dockerfile 使用 gcr.io/distroless/static:nonroot 作为最终镜像，
# 这台机器访问不了 gcr.io，所以换成 alpine。程序本身是静态编译的，不依赖基础镜像里的任何库。
FROM alpine:3.21
WORKDIR /
COPY manager /manager
# 65532 是 distroless 的 nonroot 用户使用的 UID，这里保持一致。
USER 65532:65532
ENTRYPOINT ["/manager"]
```

在 kind v1.36.4 上的实际输出：

```
namespace/shell-operator-system serverside-applied
customresourcedefinition.apiextensions.k8s.io/oversellpolicies.oversell.example.com serverside-applied
serviceaccount/shell-operator-controller-manager serverside-applied
clusterrole.rbac.authorization.k8s.io/shell-operator-manager-role serverside-applied
clusterrolebinding.rbac.authorization.k8s.io/shell-operator-manager-rolebinding serverside-applied
service/shell-operator-controller-manager-metrics-service serverside-applied
deployment.apps/shell-operator-controller-manager serverside-applied
NAME                                                 READY   STATUS    RESTARTS   AGE
shell-operator-controller-manager-7fd895d68f-l8p29   1/1     Running    0          12s
NAME                    CPU-EXTRA   MATCHED   AGE
oversellpolicy-sample   100         1         5s
```

- `kubectl apply -k config/default` 一次创建了名字空间、CRD、ServiceAccount、角色和绑定、指标服务、Deployment。
- Pod 使用 `65532` 这个非 root 用户运行，说明 RBAC 标记生成的权限足够它读取 Node 并更新 Policy 的 status。

## 2.6 controller-runtime：Manager、Controller、Cache、Client（第 18–21 集）

### 原理

第 1 章里由我们自己完成的那些工作（创建 Informer、注册回调、创建队列、写 worker 循环），在 controller-runtime 里都被封装了起来。我们只需要写一个 `Reconcile` 函数。

**运行时的协作关系**

```
Manager（一个进程；由 cmd/main.go 创建，调用 mgr.Start 启动）
│
├── Cache：需要用到的每种资源各有一个 Informer
│     └── Indexer（本地缓存）
│
├── Controller（每种资源一个；例如 "oversell-oversellpolicy"）
│     │
│     │  ① 启动时向 Cache 说明自己关心哪些资源（For、Watches、Owns）
│     │     Cache 为这些资源创建 Informer：List + Watch，写入 Indexer     ← 第 1 章的 ①②③④
│     │
│     │  ② 资源发生变化时，把对象的名字放进队列                            ← 第 1 章的 ⑤⑥
│     │
│     │  ③ worker 从队列取出名字，调用我们写的 Reconcile(ctx, req)          ← 第 1 章的 ⑦
│     │
│     │  ④ Reconcile 调用 r.Get、r.List：读取 Cache 里的 Indexer            ← 第 1 章的 ⑧（读）
│     │
│     │  ⑤ Reconcile 调用 r.Create、r.Patch、r.Status().Update：访问 API Server
│     │
│     └── ⑥ 写入引起的变化被 ① 中的 Watch 捕获，再次触发 ②
│
└── Webhook Server（默认端口 9443；只有注册了 Webhook 时才会用到）
```

| 组件 | 课程 | 它是什么 | controller-runtime v0.24.1 中的入口 |
|---|---|---|---|
| Manager | 第 19 集 | 进程的容器。持有一个 Cache、一个 Client 和若干 Controller，负责它们的启动顺序、健康检查和选主 | `ctrl.NewManager(cfg, ctrl.Options{...})`、`mgr.Start(ctx)` |
| Controller | 第 20 集 | 第 1 章那套「EventHandler + WorkQueue + worker」的封装，把我们要写的逻辑抽象成 `Reconcile` | `ctrl.NewControllerManagedBy(mgr).For(...).Complete(r)` |
| Cache | 第 21 集 | Informer 的集合，相当于第 1 章的 `SharedInformerFactory` | `mgr.GetCache()`、`mgr.GetFieldIndexer().IndexField(...)` |
| Client | 第 21 集 | 带类型的读写接口。读操作走 Cache，写操作走 API Server | `r.Get`、`r.List`、`r.Patch`、`r.Status().Update` |
| Webhook | 第 22 集 | 准入回调的 HTTP 服务 | `ctrl.NewWebhookManagedBy(mgr)` |

**Manager 启动时做了什么**（对应 `ctrl.NewManager` 和 `mgr.Start`）

1. 把各个 API 包注册到 Scheme 里（`init` 函数里的 `AddToScheme`）。
2. 通过 DiscoveryClient 取得资源列表，建立 RESTMapper。
3. 创建 Cache 和 Client。
4. 启动健康检查服务（默认 `:8081`）、指标服务（默认关闭）和 Webhook 服务（默认端口 9443）。
5. 启动 Cache，等各个 Informer 的缓存同步完成。
6. 启动每个 Controller。开启了选主（`LeaderElection`）时，只有持有 Lease 的那个副本会启动 Controller。

**Controller 内部怎样调用 Reconcile**（`pkg/internal/controller/controller.go` 的 `reconcileHandler`）

| `Reconcile` 的返回值 | Controller 接下来做什么 |
|---|---|
| `ctrl.Result{}, nil` | 成功。调用 `Forget`，等待下一次事件 |
| `ctrl.Result{}, err`（err 不为 nil） | 失败。以限速的方式把名字重新放入队列（等同于 `AddRateLimited`） |
| `ctrl.Result{RequeueAfter: d}, nil` | 清除失败计数，在 `d` 之后再把名字放入队列 |
| 返回值里同时有 `RequeueAfter` 和错误 | 只按错误处理，`RequeueAfter` 被忽略 |

也就是说，`Reconcile` 返回错误等同于第 1 章里的 `AddRateLimited`；返回 `RequeueAfter` 等同于定时再来一次。

**Client 的读和写走不同的路**（`pkg/client`、`pkg/cache/internal/cache_reader.go`）

| 操作 | 实际发生的事 |
|---|---|
| `r.Get(ctx, key, &policy)` | `CacheReader.Get`：用 `indexer.GetByKey` 从缓存取出对象，执行 `DeepCopyObject` 后返回 |
| `r.List(ctx, &nodeList)` | 遍历缓存；带 `MatchingFields` 时改用 `ByIndex` |
| `r.Create`、`r.Update`、`r.Patch` | 通过 RESTClient 向 API Server 发出请求，并把响应写回传入的对象 |
| `r.Status().Update(ctx, obj)` | 请求发到 `/status` 子资源 |
| 对 `Unstructured` 对象的读操作 | 不走缓存，直接访问 API Server |

所以第 1 章的三条规则在这里同样成立：读到的对象可能与 API Server 有短暂的时间差；从缓存拿到的对象是副本，可以放心修改；写操作返回后，对象里带有 API Server 分配的新 `resourceVersion`。

**第 1 章的写法与 controller-runtime 的写法对照**

| 第 1 章手写的部分 | controller-runtime 中的写法 |
|---|---|
| `factory.Core().V1().Nodes().Informer()` | `For(&OversellPolicy{})`；`Watches(&corev1.Node{}, ...)`。Controller 启动时由 Cache 创建 Informer |
| `AddEventHandler` 里 `queue.Add(key)` | `For(&Policy{})` 的默认行为：这种资源有变化时，把对象的名字放入队列 |
| 手写「Node 变了，把 Policy 入队」 | `Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(fn))` |
| 手写 worker 里的 `Get`、`Done`、`AddRateLimited`、`Forget` | 写 `Reconcile`：返回 `nil` 表示成功，返回错误表示限速重试，返回 `RequeueAfter` 表示定时再来 |
| `AddIndexers(cache.Indexers{...})` | `mgr.GetFieldIndexer().IndexField(ctx, &corev1.Pod{}, "spec.nodeName", fn)` |
| `indexer.GetByKey(key)` | `r.Get(ctx, req.NamespacedName, &policy)` |
| `cache.WaitForCacheSync` | Manager 在启动 Controller 之前自动完成 |

**课程的 `main.go` 与 v0.24.1 的差异**

| 课程（controller-runtime v0.11） | v0.24.1 |
|---|---|
| `MetricsBindAddress: ":8080"` | `Metrics: metricsserver.Options{BindAddress: metricsAddr, SecureServing: secureMetrics}` |
| `Port: 9443` | `WebhookServer: webhook.NewServer(webhook.Options{...})` |
| `options.CertDir = path + "/certs"` | `webhookServerOptions.CertDir = ...` |
| 没有 HTTP/2 的设置 | 默认关闭 HTTP/2（`enable-http2` 参数） |

`Reconcile` 里使用的 `r.Get`、`controllerutil.SetControllerReference`、`r.Create`、`r.Update`、`r.Delete`，以及 `For`、`Owns`，在 v0.24.1 里的用法没有变化。

### 代码

**`cmd/main.go`**（脚手架生成的内容，只多了一个 import 和带注释的两行，见代码之后表格下方的说明）：

```go
package main

import (
	"crypto/tls"
	"flag"
	"os"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	oversellv1 "github.com/pro12221/shell-operator/api/oversell/v1"
	oversellcontroller "github.com/pro12221/shell-operator/internal/controller/oversell"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(oversellv1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	// 注册 --kubeconfig 参数（脚手架生成的代码里没有这一行）。不指定时，controller-runtime
	// 依次查找 KUBECONFIG 环境变量、~/.kube/config，在集群内运行时使用 ServiceAccount。
	config.RegisterFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts
	webhookServerOptions := webhook.Options{
		TLSOpts: webhookTLSOpts,
	}

	if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}

	webhookServer := webhook.NewServer(webhookServerOptions)

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "20db00eb.example.com",
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	if err := (&oversellcontroller.OversellPolicyReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "oversell-oversellpolicy")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
```

| 图中的部分 | 代码位置 |
|---|---|
| 创建 Manager | `ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{...})` |
| 把 API 类型注册到 Scheme | `init` 函数 |
| 创建 Controller 并交给 Manager | `(&oversellcontroller.OversellPolicyReconciler{...}).SetupWithManager(mgr)` |
| 健康检查 | `mgr.AddHealthzCheck`、`mgr.AddReadyzCheck` |
| 启动 Manager | `mgr.Start(ctrl.SetupSignalHandler())` |

**`--kubeconfig` 参数是本教程加上去的。** 脚手架生成的 `main.go` 里没有它，连接哪个集群由 `ctrl.GetConfigOrDie()` 决定，查找顺序是：`KUBECONFIG` 环境变量，然后是 `~/.kube/config`，在集群内运行时使用 ServiceAccount。要在本机选择集群，就要在 `flag.Parse()` 之前调用 `config.RegisterFlags(flag.CommandLine)`。controller-runtime 提供的这个函数只做一件事：注册 `--kubeconfig` 参数，并让 `GetConfigOrDie()` 优先使用它。

本章后面运行 Manager 的命令都写成 `go run ./cmd/main.go --kubeconfig <kubeconfig 文件>`。不指定这个参数时，Windows 上没有 `~/.kube/config`，程序会打印 `unable to load in-cluster config` 和一段调用栈，然后退出。这是没有找到 kubeconfig，不是别的问题；加上 `--kubeconfig` 参数，或者先执行 `$env:KUBECONFIG = "<kubeconfig 文件>"`，都可以解决。

**`internal/controller/oversell/oversellpolicy_controller.go`**（在脚手架生成的文件上修改了 `Reconcile` 的内容，并添加了读取 Node 的 RBAC 标记）：

```go
package oversell

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	oversellv1 "github.com/pro12221/shell-operator/api/oversell/v1"
)

// OversellPolicyReconciler reconciles a OversellPolicy object.
type OversellPolicyReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// Reconcile 是调谐函数：每次有与这个 Policy 相关的事件，Manager 都会带着对象的名字调用它一次。
// 注释里的【①】【②】【③】对应第 2 章运行时图里的三个步骤。
func (r *OversellPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// 【①】按名字读取 Policy。r.Get 对内置资源和自定义资源都读本地缓存，不访问 API Server。
	var policy oversellv1.OversellPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		// 对象可能已经被删除，这时不做任何事。
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// 【②】读取全部 Node（同样来自缓存），统计有多少个匹配 spec.nodeSelector。
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList); err != nil {
		return ctrl.Result{}, err
	}
	selector := labels.SelectorFromSet(policy.Spec.NodeSelector)
	var matched int32
	for i := range nodeList.Items {
		if selector.Matches(labels.Set(nodeList.Items[i].Labels)) {
			matched++
		}
	}

	// 【③】把结果写进 status。写操作直接发给 API Server；内容没变时不写，避免无意义的更新。
	if policy.Status.MatchedNodes != matched {
		policy.Status.MatchedNodes = matched
		if err := r.Status().Update(ctx, &policy); err != nil {
			return ctrl.Result{}, err
		}
	}

	logger.Info("reconciled OversellPolicy", "cpuOvercommit", policy.Spec.CPUOvercommit, "matchedNodes", matched)
	return ctrl.Result{}, nil
}

// SetupWithManager describes which objects this controller watches and how it processes them.
// For(&OversellPolicy{}) means: every add, update or delete of an OversellPolicy puts its name into the queue.
func (r *OversellPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&oversellv1.OversellPolicy{}).
		Named("oversell-oversellpolicy").
		Complete(r)
}
```

| 图中的部分 | 代码位置 |
|---|---|
| ① 说明关心的资源 | `SetupWithManager` 里的 `For(&oversellv1.OversellPolicy{})` |
| ②③⑥ | 在 `Complete(r)` 内部完成，代码里看不到 |
| ④ 读缓存 | `r.Get(ctx, req.NamespacedName, &policy)`、`r.List(ctx, &nodeList)` |
| ⑤ 写 API Server | `r.Status().Update(ctx, &policy)` |

这个空壳 Operator 的逻辑是：读取 Policy，从缓存里统计有多少个 Node 匹配 `spec.nodeSelector`，把数量写进 `status.matchedNodes`。它没有修改 Node，那是第 3 章的内容。

### 验证

```powershell
# 安装 CRD（在 WSL 里执行；也可以在本机运行 manager 之后再安装，见下面的说明）
kubectl --kubeconfig <你的 kubeconfig> apply -f config/crd/bases/

# 在 Windows 上运行
go run ./cmd/main.go --kubeconfig D:\k8s-operator-lab\kubeconfig-gpu-ops

# 在 WSL 里创建 Policy，并给一个节点打上标签
kubectl --kubeconfig <你的 kubeconfig> apply -f config/samples/oversell_v1_oversellpolicy.yaml
kubectl --kubeconfig <你的 kubeconfig> label node <worker 节点名> oversell=true
kubectl --kubeconfig <你的 kubeconfig> annotate oversellpolicy oversellpolicy-sample touch=1
```

实际输出（manager 的日志，每行只保留主要部分）：

```
INFO  setup      Starting manager
INFO  starting server    {"name": "health probe", "addr": "[::]:8081"}
INFO  Starting EventSource    {"controller": "oversell-oversellpolicy", "source": "kind source: *v1.OversellPolicy"}
INFO  Starting Controller     {"controller": "oversell-oversellpolicy", ...}
INFO  Starting workers        {"controller": "oversell-oversellpolicy", ..., "worker count": 1}
INFO  reconciled OversellPolicy   {..., "name": "oversellpolicy-sample", "cpuOvercommit": 100, "matchedNodes": 0}
INFO  reconciled OversellPolicy   {..., "name": "oversellpolicy-sample", "cpuOvercommit": 100, "matchedNodes": 1}
INFO  reconciled OversellPolicy   {..., "name": "oversellpolicy-sample", "cpuOvercommit": 100, "matchedNodes": 1}
```

依次执行下面的操作，观察 `kubectl get oversellpolicy` 的结果：

```
NAME                    CPU-EXTRA   MATCHED   AGE
oversellpolicy-sample   100                   3s      ← 创建 Policy，此时没有匹配的节点

NAME                    CPU-EXTRA   MATCHED   AGE
oversellpolicy-sample   100                   7s      ← 给节点打上 oversell=true 标签之后，没有变化

NAME                    CPU-EXTRA   MATCHED   AGE
oversellpolicy-sample   100         1         10s     ← 给 Policy 加一个注解之后，变成了 1
```

- **`Starting EventSource ... kind source: *v1.OversellPolicy`**：Controller 只关心 OversellPolicy 这一种资源。
- **节点打标签之后 `MATCHED` 没有变化**：空壳没有监听 Node，节点的变化不会触发 `Reconcile`。第 3 章会加上 `Watches(&corev1.Node{}, ...)`。
- **修改 Policy 之后出现了两条相同的日志**：一条由 Policy 的修改触发；另一条由控制器自己写入 `status` 触发。第二次调谐发现内容没有变化，于是不再写入，循环到此结束。这说明了调谐函数的一条基本要求：**内容没有变化时不要写入**。

**常见错误与排查**

| 现象 | 原因与处理 |
|---|---|
| manager 启动后报 `failed to get informer from cache ... no matches for oversell.example.com/v1` | CRD 还没有安装。先安装 CRD 再启动 manager；或者保持 manager 运行，安装 CRD 之后它会自动恢复 |
| 创建 Policy 时报 `no matches for kind "OversellPolicy" in version "oversell.example.com/v1"` | 同上，CRD 没有安装 |
| manager 日志里出现 `forbidden: User ... cannot get resource "nodes"` | RBAC 里缺少读取 Node 的权限。在 Reconciler 上方添加 `+kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch`，重新生成 `role.yaml` 并重新部署 |
| 修改了 `_types.go` 之后编译报 `missing method DeepCopyObject` | 没有重新执行 `controller-gen object` |
| `kubectl get oversellpolicy` 不显示自定义的列 | CRD 是修改打印列标记之前安装的。重新生成并重新安装 CRD |
| 不带 `--kubeconfig` 启动，日志里出现 `unable to load in-cluster config` 和一段调用栈，程序退出 | 没有找到 kubeconfig。Windows 上没有 `~/.kube/config`，必须带上 `--kubeconfig <文件>`，或者先设置环境变量 `KUBECONFIG` |
| 启动时报 `error listening on :8081` 和 `Only one usage of each socket address` | 健康检查的端口 8081 被占用，通常是上一个 manager 窗口没有关闭。关闭它；两个 manager 也不能同时在本机运行 |
| 创建示例时报 `spec.memoryOvercommit: Required value` | 集群里安装的是第 3、4 章工程（`gpu-ops-operators`）的同名 CRD。两个工程的 CRD 不能装在同一个集群里，处理办法见 3.5 节 |

**课程第 23 集的经验：无条件更新会造成死循环**

课程的 `kubebuilder-demo` 在 `Reconcile` 里对 Deployment 无条件执行 `r.Update`，同时在 `SetupWithManager` 里用 `Owns(&v1.Deployment{})` 监听了 Deployment。于是「更新 Deployment」触发一次调谐，调谐又更新 Deployment，循环往复。课程的代码注释里记录了这个现象和两种修复方法。

根本的解决办法是让调谐满足两个条件：

1. **幂等**：对同一个对象执行任意多次调谐，结果都相同。
2. **只在有差异时写入**：先比较缓存的当前状态和期望状态，不同才调用写接口。

第 3、4 章的两个 Operator 都遵守这两条。

## 2.7 Webhook：在对象写入之前介入（第 22、24 集）

### 原理

课程的 `kubebuilder-demo` 为 App 资源实现了两种 Webhook：

| Webhook | 接口 | 作用 | 课程的例子 |
|---|---|---|---|
| Mutating | `Defaulter` | 在对象被写入之前修改它，通常用来填写默认值 | `Default()` 里把 `EnableIngress` 取反 |
| Validating | `Validator` | 检查对象是否满足要求，不满足就拒绝 | `ValidateCreate` 等方法里检查「启用 Ingress 时必须启用 Service」 |

```
kubectl apply
    │
    ▼
API Server ──── 准入阶段 ────▶ Mutating Webhook（修改对象）
    │                              │
    │                         Validating Webhook（检查对象）
    │                              │
    ▼                              ▼
  写入 etcd                   Manager 的 Webhook Server（:9443，TLS）
```

**v0.24.1 的接口变化**：Webhook 的接口改成了泛型，并且增加了 `ctx` 参数，返回值里增加了警告信息。

```go
// 课程（controller-runtime v0.11）
type Defaulter interface{ Default() }
type Validator interface {
	ValidateCreate() error
	ValidateUpdate(old runtime.Object) error
	ValidateDelete() error
}

// v0.24.1（包路径 sigs.k8s.io/controller-runtime/pkg/webhook/admission）
type Defaulter[T runtime.Object] interface {
	Default(ctx context.Context, obj T) error
}
type Validator[T runtime.Object] interface {
	ValidateCreate(ctx context.Context, obj T) (warnings Warnings, err error)
	ValidateUpdate(ctx context.Context, oldObj, newObj T) (warnings Warnings, err error)
	ValidateDelete(ctx context.Context, obj T) (warnings Warnings, err error)
}
```

注册方法仍然是 `ctrl.NewWebhookManagedBy(mgr).For(r)...Complete()`，标记的写法与课程相同：

```go
// +kubebuilder:webhook:path=/mutate-ingress-baiding-tech-v1beta1-app,mutating=true,failurePolicy=fail,sideEffects=None,groups=ingress.baiding.tech,resources=apps,verbs=create;update,versions=v1beta1,name=mapp.kb.io,admissionReviewVersions=v1
```

| 字段 | 含义 |
|---|---|
| `path` | Webhook Server 上处理这个请求的路径 |
| `mutating` | `true` 是 Mutating Webhook，`false` 是 Validating Webhook |
| `failurePolicy` | Webhook 不可用时怎么办：`Fail` 拒绝请求，`Ignore` 放行 |
| `groups`、`resources`、`verbs`、`versions` | 对哪些资源的哪些操作生效 |
| `sideEffects` | 是否有副作用，Webhook 必须声明为 `None` |
| `admissionReviewVersions` | 使用的 AdmissionReview 版本 |

Webhook 需要证书：API Server 通过 HTTPS 调用 Webhook Server，并且只信任 `MutatingWebhookConfiguration` 里配置的 CA 签发的证书。kubebuilder 生成的 `config/` 里使用 cert-manager 来管理证书，需要在集群里安装 cert-manager。本教程的两个项目都没有使用 Webhook，这部分没有在本机运行验证。

**为什么 Oversell Operator 不用 Webhook 去修改 Node 的 status**，以及 v1.36 里可以替代 Webhook 的 `MutatingAdmissionPolicy`，见第 3 章 3.2 节。

## 2.8 Operator-SDK（第 25 集）

课程第 25 集介绍了 Operator-SDK 的两个用法：

| 用法 | 说明 |
|---|---|
| Go 类型的 Operator | 底层使用的就是 kubebuilder，生成的工程与本章相同 |
| Helm 类型的 Operator | 不写 Go 代码。`watches.yaml` 里声明「哪种 CR 对应哪个 Helm Chart」，Operator-SDK 负责安装和升级 Chart |

课程还介绍了用 OLM 管理 Operator 的生命周期，以及 Helm、Ansible、Java、KOPF 等其他编写 Operator 的方式。这部分与 client-go 和 controller-runtime 的原理无关，本章不展开。

### 自测

1. 提交一个自定义资源时，API Server 用什么来校验它？在哪里定义？
2. 启用了 `status` 子资源之后，通过主资源修改 `status` 会怎样？
3. `zz_generated.deepcopy.go` 是由哪个生成器产生的？为什么需要它？
4. code-generator 和 controller-tools 分别生成哪些内容？kubebuilder 工程为什么不需要 code-generator？
5. Scheme 和 RESTMapper 分别负责哪两个概念之间的转换？
6. `r.Get` 读取一个内置资源时，数据来自哪里？`r.Patch` 呢？
7. `Reconcile` 返回错误和返回 `RequeueAfter` 有什么区别？
8. 为什么调谐函数必须在内容没有变化时不执行写入？

<details>
<summary>答案</summary>

1. CRD 里的 `schema.openAPIV3Schema`。手写 CRD 时直接写在这个字段里；使用 kubebuilder 时由 Go 类型上的 `+kubebuilder:validation:*` 标记生成。
2. 修改不生效，`status` 只能通过 `/status` 子资源修改。
3. `controller-gen object`（底层是 deepcopy-gen）。Informer 缓存里的对象被多处共享，任何要修改对象的地方都需要一份独立的副本。
4. code-generator 生成 clientset、informer、lister、applyconfiguration 和 deepcopy；controller-tools 生成 deepcopy、CRD 和 RBAC。controller-runtime 的 `client.Client` 通过 Scheme 识别类型，不需要为每种资源单独生成客户端。
5. Scheme 负责 Go 类型与 GVK 之间的转换；RESTMapper 负责 GVK 与 GVR 之间的转换。
6. `r.Get` 读取本地缓存（返回的是缓存的深拷贝）；`r.Patch` 向 API Server 发出请求。
7. 返回错误时，对象以限速的方式重新入队，等待时间随连续失败的次数增加；返回 `RequeueAfter` 时，在指定的时间之后再次调谐，失败计数被清除。
8. 写入会改变对象，从而触发一次新的调谐。无条件写入会形成「调谐、写入、再调谐」的循环。

</details>
