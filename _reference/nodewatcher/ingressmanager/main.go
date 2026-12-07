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
