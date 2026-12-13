// ingress-manager：课程第 10–11 集"client-go 项目实战"的项目，按 client-go v0.36 改写。
//
// 需求（来自课程第 10 集讲义）：开发团队给 Service 加上注解 ingress/http: "true"，
// 控制器就为它创建一个 Ingress；注解被去掉时删除 Ingress；Service 被删除时 Ingress 随之删除。
//
// 运行：go run ./ingressmanager -kubeconfig <kind 集群的 kubeconfig 文件>
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"context"   // ctx：停止一切
	"flag"      // 解析 -kubeconfig
	"log"       // 带时间戳的日志输出
	"os"        // os.Interrupt
	"os/signal" // 信号 → ctx 取消
	"syscall"   // SIGTERM
	// 第二组：k8s.io
	"k8s.io/client-go/informers"       // SharedInformerFactory
	"k8s.io/client-go/kubernetes"      // Clientset
	"k8s.io/client-go/rest"            // rest.InClusterConfig
	"k8s.io/client-go/tools/cache"     // WaitForCacheSync
	"k8s.io/client-go/tools/clientcmd" // 读 kubeconfig
) // import 结束

func main() { // 程序入口
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig 文件路径；在集群内运行时不需要") // 返回 *string
	flag.Parse()                                                              // 解析命令行

	// 1. 配置：先读 kubeconfig，读不到就按"运行在集群里"处理（使用 ServiceAccount 的凭据）。
	config, err := clientcmd.BuildConfigFromFlags("", *kubeconfig) // 第一次尝试：kubeconfig 文件
	if err != nil {                                                // 读不到
		inClusterConfig, err := rest.InClusterConfig() // 第二次尝试：Pod 内的 ServiceAccount 凭据
		if err != nil {                                // 两种都失败
			log.Fatalln("既读不到 kubeconfig，也不在集群内运行:", err) // Fatalln：打印后退出
		} // if 结束
		config = inClusterConfig // 用集群内配置
	} // if 结束

	// 2. 客户端：写操作（创建、删除 Ingress）用它直接访问 API Server。
	clientset, err := kubernetes.NewForConfig(config) // 由配置构造 Clientset
	if err != nil {                                   // 构造失败
		log.Fatalln("创建 clientset 失败:", err) // 打印后退出
	} // if 结束

	// 3. Informer：Service 和 Ingress 各一个，由同一个 factory 管理。读操作都走它们的缓存。
	factory := informers.NewSharedInformerFactory(clientset, 0) // 0 = 不做 resync（这个控制器靠事件就够）
	services := factory.Core().V1().Services()                  // Service 的 Informer 句柄
	ingresses := factory.Networking().V1().Ingresses()          // Ingress 的 Informer 句柄

	// 4. 控制器：注册 EventHandler，把事件翻译成队列里的 key。
	controller := NewController(clientset, services, ingresses) // 构造函数在 controller.go 里

	// Ctrl+C 或收到 SIGTERM 时取消 ctx，进程随之退出。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM) // 信号 → ctx
	defer stop()                                                                           // 退出时恢复信号处理

	// 5. 启动 Informer，等缓存同步完成之后再启动 worker。
	factory.Start(ctx.Done())                                                                               // 非阻塞：为每个 Informer 启动 goroutine
	if !cache.WaitForCacheSync(ctx.Done(), services.Informer().HasSynced, ingresses.Informer().HasSynced) { // 两个缓存都要同步完
		log.Fatalln("等待缓存同步失败") // 同步失败就退出
	} // if 结束
	log.Println("ingress-manager 已启动，开始监听 Service") // 输出启动信息
	controller.Run(ctx)                             // 阻塞运行 worker，直到 ctx 取消
	log.Println("ingress-manager 已退出")              // 打印退出信息
} // main 结束
