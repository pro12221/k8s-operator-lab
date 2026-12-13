# k8s-operator-lab

Kubernetes Operator 教程和参考代码，版本固定在 Kubernetes v1.36。教程按照 B 站课程《2022年最新k8s编程operator篇》的顺序编写，把课程里的示例改写为 v1.36 的写法，文档是中文的。

A hands-on Kubernetes Operator tutorial pinned to v1.36, with runnable reference code. The documentation is in Chinese.

| 组件 | 版本 |
|---|---|
| Kubernetes（kind 集群） | v1.36.4 |
| client-go、api、apimachinery | v0.36.7（kubebuilder 生成的两个工程里是 v0.36.0） |
| controller-runtime | v0.24.1 |
| kubebuilder | v4.15.0 |
| Go | 1.26 |

## 内容

| 目录 | 内容 |
|---|---|
| [`docs/`](docs/README.md) | 教程文档，共 6 篇：版本对照与环境、client-go 原理、kubebuilder 与 controller-runtime、Oversell Operator、GPU Defragmenter、仓库结构与分步练习 |
| `_reference/nodewatcher/` | client-go 的可运行程序：四种客户端、Reflector、DeltaFIFO、Indexer、SharedInformer、WorkQueue 的演示，最小 Node Controller，课程项目 ingress-manager |
| `_reference/shell-operator/` | kubebuilder 脚手架生成的空壳 Operator |
| `_reference/crd-demo/` | 手写的 CRD 和 `MutatingAdmissionPolicy` 的示例 |
| `_reference/code-generator-demo/` | 用 code-generator 为自定义资源生成客户端 |
| `_reference/apimachinery-demo/` | Scheme、RESTMapper 和编码的演示 |
| [`_reference/gpu-ops-operators/`](_reference/gpu-ops-operators/README.md) | 两个完整的 Operator：Oversell Operator 和 GPU Defragmenter |

## 运行

每个目录是一个独立的 Go 模块，进入目录后直接运行。下面七个演示不需要集群（`fakeserver` 演示的是后面几个程序共用的假 API Server）：

```sh
cd _reference/nodewatcher
go run ./fakeserver
go run ./reflector
go run ./resync
go run ./deltas
go run ./indexer
go run ./shared
go run ./workqueue
```

最小 Node Controller 需要一个 v1.36 集群：

```sh
go run . -kubeconfig <kubeconfig 文件>
```

两个 Operator 的运行和测试方法见 [`_reference/gpu-ops-operators/README.md`](_reference/gpu-ops-operators/README.md)。

## 说明

- 所有示例都在本机的 kind v1.36.4 集群上运行过。哪些验证过、哪些没有，见 [`docs/00-overview.md`](docs/00-overview.md) 的 0.3 节。
- 文档中的命令按「Windows 上的 Go 加 WSL 里的 kind 和 kubectl」这一环境编写，其他环境需要把路径换成自己的。
