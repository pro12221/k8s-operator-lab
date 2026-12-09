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
