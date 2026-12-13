// fakeserver：单独演示 internal/fakeapi 这个"假的 API Server"，不涉及 Reflector 和 Informer。
// 第 1 章后面的演示都靠它来驱动，所以先把它看明白。
//
// 运行：go run ./fakeserver
package main // 每个可执行程序都必须有且只有一个 package main

import ( // 第一组：标准库
	"fmt"     // Printf / Println：输出
	"strings" // strings.Join：把节点名列表拼成一行
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                    // corev1.Node / NodeList：节点对象的类型
	apierrors "k8s.io/apimachinery/pkg/api/errors" // apierrors.FromObject 等：把 Status 对象转成 error
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"  // ListOptions：List / Watch 请求的参数
	"k8s.io/apimachinery/pkg/watch"                // watch.Added 等事件类型的常量
	// 第三组：本仓库自己的包
	"nodewatcher/internal/fakeapi" // 上文注释过的"假 API Server"
) // import 结束

func main() { // 程序入口
	// ---------- 第 1 部分：List ----------
	// NewServer 相当于"创建一个集群"，里面一开始就有两个节点，resourceVersion 依次是 1 和 2。
	api := fakeapi.NewServer(fakeapi.Node("node-a", true), fakeapi.Node("node-b", true)) // := 声明并赋值；api 是 *fakeapi.Server

	// List 的返回值声明为 runtime.Object（一个接口），拿到之后要转回具体的类型 *corev1.NodeList。
	obj, err := api.ListerWatcher().List(metav1.ListOptions{}) // 第一次调接口方法：x.(T) 之外的错误检查模式是 if err != nil
	if err != nil {                                            // err 非 nil 表示出错
		panic(err) // 演示程序出错就直接崩溃，方便定位
	} // if 结束
	nodeList := obj.(*corev1.NodeList)              // 类型断言 obj.(T)：把接口里的值取出来当作 *corev1.NodeList 用
	names := make([]string, 0, len(nodeList.Items)) // 收集要打印的名字，预分配容量
	for _, n := range nodeList.Items {              // 遍历每个节点
		names = append(names, fmt.Sprintf("%s(rv=%s)", n.Name, n.ResourceVersion)) // 拼成 "node-a(rv=1)" 这样的字符串
	} // for 结束
	fmt.Printf("① List 返回 %d 个节点，列表的 resourceVersion = %s：%s\n", // 打印统计信息和名字列表
		len(nodeList.Items), nodeList.ResourceVersion, strings.Join(names, " ")) // Printf 的参数在下一行继续

	// ---------- 第 2 部分：Watch ----------
	// Watch 返回的 watcher 里有一个 channel（ResultChan）。之后"服务器"每产生一个事件，事件就出现在这个 channel 里。
	watcher, err := api.ListerWatcher().Watch(metav1.ListOptions{ResourceVersion: nodeList.ResourceVersion}) // 从 List 给出的版本开始 Watch
	if err != nil {                                                                                          // 出错就崩溃
		panic(err) // 演示程序出错就直接崩溃
	} // if 结束
	events := watcher.ResultChan() // 拿到只读的事件通道

	// 下面三行扮演"集群里发生了变化"。它们会往上面那个 channel 里各放一个事件。
	api.Modify("node-a", func(n *corev1.Node) { n.Annotations = map[string]string{"demo": "1"} }) // 匿名函数作为参数：修改注解
	api.AddNode(fakeapi.Node("node-c", false))                                                    // 新增一个 NotReady 的节点
	api.DeleteNode("node-b")                                                                      // 删除 node-b

	fmt.Println("② 修改 node-a、新增 node-c、删除 node-b 之后，从事件流里读出 3 个事件：") // 输出小节的标题行
	for i := 0; i < 3; i++ {                                         // 只读 3 次，因为只发生了 3 个变化
		event := <-events                                                               // 从通道读一个事件；没有事件时会阻塞在这里
		node := event.Object.(*corev1.Node)                                             // 事件里只有接口类型，断言回具体类型才能取 Name
		fmt.Printf("   %-8s %-7s rv=%s\n", event.Type, node.Name, node.ResourceVersion) // %-8s 左对齐占 8 格
	} // for 结束

	// ---------- 第 3 部分：410 Gone ----------
	// 真实的服务器发现客户端带的 resourceVersion 太旧时，会用一个 Error 事件结束这条 watch。
	api.ExpireWatch()                                                     // 手动触发"版本太旧"
	event := <-events                                                     // 读到的是 Error 事件
	status := event.Object.(*metav1.Status)                               // 错误事件的 Object 是 metav1.Status
	fmt.Printf("③ ExpireWatch 之后收到 %s 事件：code=%d reason=%s message=%q\n", // 输出错误事件的三个关键字段
		event.Type, status.Code, status.Reason, status.Message) // Printf 的参数在下一行继续

	// Reflector（reflector.go 的 isExpiredError）就是这样判断的：
	err = apierrors.FromObject(event.Object)                                                   // 把 Status 包装成标准的 API 错误
	fmt.Printf("   apierrors.IsResourceExpired(err) = %v\n", apierrors.IsResourceExpired(err)) // true 表示识别成功

	// ---------- 第 4 部分：带 sendInitialEvents 的 Watch（watch-list） ----------
	// 客户端不先 List，而是在 Watch 请求里要求"先把现有对象都发给我"。
	sendInitial := true                                          // 局部变量，取地址后作为 *bool 传进去
	watcher, err = api.ListerWatcher().Watch(metav1.ListOptions{ // 注意这里是 = 而不是 :=：复用上面已声明的 watcher
		SendInitialEvents:    &sendInitial,                            // &sendInitial 取变量地址
		ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan, // watch-list 要求带上这个参数
	}) // ListOptions 字面量结束
	if err != nil { // 出错就崩溃
		panic(err) // 演示程序出错就直接崩溃
	} // if 结束
	events = watcher.ResultChan()                      // 换成新连接的事件通道（旧的还在，但不再使用）
	fmt.Println("④ 带 sendInitialEvents=true 的 Watch：") // 输出小节的标题行
	for {                                              // 无限循环，靠下面的 break 跳出
		event := <-events   // 逐个读事件
		switch event.Type { // switch 按事件类型分支
		case watch.Added: // 初始数据：每个现有对象一条 Added
			node := event.Object.(*corev1.Node)                                             // 断言回节点类型
			fmt.Printf("   %-8s %-7s rv=%s\n", event.Type, node.Name, node.ResourceVersion) // 和第 2 部分相同的打印格式
		case watch.Bookmark: // 标记"初始数据发完了"的特殊事件
			node := event.Object.(*corev1.Node)                     // Bookmark 的 Object 也是 Node（只有元数据有内容）
			fmt.Printf("   %-8s 注解 %s=%q，表示初始数据已经发完\n", event.Type, // 输出 Bookmark 事件
				metav1.InitialEventsAnnotationKey, node.Annotations[metav1.InitialEventsAnnotationKey]) // 打印注解的键和值 // 打印注解的键和值
		default: // 其他类型（这个演示里不会出现）
			fmt.Printf("   %s\n", event.Type) // 只打印事件类型本身
		} // switch 结束
		if event.Type == watch.Bookmark { // 看到 Bookmark 就说明初始数据齐了
			break // 跳出无限 for 循环
		} // if 结束
	} // for 结束

	// ---------- 第 5 部分：服务器记录了客户端发来的请求 ----------
	lists, watches, opts := api.Stats()                               // 一次接三个返回值
	fmt.Printf("⑤ 统计：List 被调用 %d 次，Watch 被调用 %d 次\n", lists, watches) // 输出统计
	for i, o := range opts {                                          // 遍历每一次 Watch 请求的参数
		send := "false"                                         // 默认显示 false
		if o.SendInitialEvents != nil && *o.SendInitialEvents { // *bool 先判空再取值
			send = "true" // 这次请求要求先推全量
		} // if 结束
		fmt.Printf("   Watch #%d 的参数：resourceVersion=%q sendInitialEvents=%s\n", i+1, o.ResourceVersion, send) // %q 给字符串加引号
	} // for 结束
} // main 结束
