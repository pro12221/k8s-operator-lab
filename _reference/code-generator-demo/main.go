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
