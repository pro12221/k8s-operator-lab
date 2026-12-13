// code-generator-demo：课程第 13 集的示例，按 v0.36 改写。
// Foo 这个自定义资源的 clientset、informer、lister 都由 code-generator 生成，
// 使用方式与内置资源完全相同。运行：go run . -kubeconfig <kind 集群的 kubeconfig 文件>
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"context"   // ctx
	"flag"      // 解析 -kubeconfig
	"fmt"       // 输出
	"os"        // stderr、退出码
	"os/signal" // 信号 → ctx
	"syscall"   // SIGTERM
	// 第二组：k8s.io
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // ListOptions
	"k8s.io/client-go/tools/cache"                // EventHandler、WaitForCacheSync
	"k8s.io/client-go/tools/clientcmd"            // 读 kubeconfig
	// 第三组：本项目由 code-generator 生成的代码（pkg/generated 下全是 DO NOT EDIT）
	fooV1 "github.com/pro12221/operator-crd/pkg/apis/crd.example.com/v1"                  // 手写的 API 类型
	clientset "github.com/pro12221/operator-crd/pkg/generated/clientset/versioned"        // 生成的 clientset
	informers "github.com/pro12221/operator-crd/pkg/generated/informers/externalversions" // 生成的 informer 工厂
	listers "github.com/pro12221/operator-crd/pkg/generated/listers/crd.example.com/v1"   // 生成的 lister
) // import 结束

func main() { // 程序入口
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig 文件路径") // 返回 *string
	flag.Parse()                                                   // 解析命令行

	config, err := clientcmd.BuildConfigFromFlags("", *kubeconfig) // 读 kubeconfig
	if err != nil {                                                // 读不到
		fmt.Fprintln(os.Stderr, "读取 kubeconfig 失败:", err) // 打印原因
		os.Exit(1)                                        // 退出码 1
	} // if 结束
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM) // 信号 → ctx
	defer stop()                                                                           // 退出时恢复信号处理

	// 1) 生成的 clientset：CrdV1() 对应 API 组 crd.example.com 的 v1 版本。
	client, err := clientset.NewForConfig(config) // 用法和 kubernetes.NewForConfig 完全一样
	if err != nil {                               // 构造失败
		fmt.Fprintln(os.Stderr, "创建 clientset 失败:", err) // 打印原因
		os.Exit(1)                                       // 退出码 1
	} // if 结束
	list, err := client.CrdV1().Foos("default").List(ctx, metav1.ListOptions{}) // List default 下的 Foo
	if err != nil {                                                             // List 失败
		fmt.Fprintln(os.Stderr, "List Foo 失败:", err) // 打印原因
		os.Exit(1)                                   // 退出码 1
	} // if 结束
	for i := range list.Items { // 遍历每个 Foo
		fmt.Printf("List:   %s deploymentName=%q\n", list.Items[i].Name, list.Items[i].Spec.DeploymentName) // 打印名字和字段
	} // for 结束

	// 2) 生成的 Informer 和 Lister：与第 1 章里内置资源的用法相同。
	factory := informers.NewSharedInformerFactory(client, 0)                // 0 = 不做 resync
	foos := factory.Crd().V1().Foos()                                       // Foo 的 Informer 句柄
	var fooLister listers.FooLister = foos.Lister()                         // 显式声明接口类型：演示生成的 Lister 类型
	_, _ = foos.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{ // 三种事件的回调
		AddFunc: func(obj interface{}) { // 新增
			foo := obj.(*fooV1.Foo) // 断言回 Foo
			// Lister 读取的是 Informer 的本地缓存。
			cached, err := fooLister.Foos(foo.Namespace).Get(foo.Name) // 从缓存查同一个对象
			if err == nil {                                            // 缓存里已经有了
				fmt.Printf("Watch:  ADDED %s，缓存里的 replicas=%v\n", cached.Name, replicas(cached)) // 打印缓存里的值
			} // if 结束
		}, // AddFunc 结束
		UpdateFunc: func(_, newObj interface{}) { // 更新：只看新版本
			foo := newObj.(*fooV1.Foo)                                               // 断言
			fmt.Printf("Watch:  MODIFIED %s replicas=%v\n", foo.Name, replicas(foo)) // 打印名字和副本数
		}, // UpdateFunc 结束
		DeleteFunc: func(obj interface{}) { // 删除
			foo := obj.(*fooV1.Foo)                      // 断言
			fmt.Printf("Watch:  DELETED %s\n", foo.Name) // 打印名字
		}, // DeleteFunc 结束
	}) // EventHandler 结束

	factory.Start(ctx.Done())                                           // 启动全部 Informer
	if !cache.WaitForCacheSync(ctx.Done(), foos.Informer().HasSynced) { // 等首次同步
		fmt.Fprintln(os.Stderr, "等待缓存同步失败") // 打印原因
		os.Exit(1)                          // 退出码 1
	} // if 结束
	fmt.Println(">>> Foo 的缓存已同步，创建或修改 Foo 即可看到事件（Ctrl+C 退出）") // 提示
	<-ctx.Done()                                              // 阻塞到退出信号
} // main 结束

func replicas(foo *fooV1.Foo) int32 { // 辅助函数：Replicas 是 *int32，nil 表示没设
	if foo.Spec.Replicas == nil { // 没设
		return 0 // 按 0 处理
	} // if 结束
	return *foo.Spec.Replicas // 解引用取值
} // replicas 结束
