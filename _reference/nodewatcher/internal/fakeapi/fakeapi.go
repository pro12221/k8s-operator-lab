// Package fakeapi 用内存里的一个 map 模拟 API Server 的 List 和 Watch。
// 第 1 章的演示程序通过它驱动 Reflector 和 Informer，所以不需要真实集群。
package fakeapi // 包名 fakeapi，别的包用 import "nodewatcher/internal/fakeapi" 引用它

import ( // import 块开始：第一组是标准库
	"fmt"      // fmt.Sprintf：把 resourceVersion 拼进错误信息
	"net/http" // http.StatusGone = 410，模拟「resourceVersion 太旧」的状态码
	"sort"     // sort.Slice / sort.Strings：让 List 的结果顺序稳定
	"strconv"  // strconv.Itoa：整数 resourceVersion 与字符串之间转换
	"sync"     // sync.Mutex：同一时刻只允许一个 goroutine 改服务器状态
	// 空行分隔：下面一组是外部依赖（k8s.io）
	corev1 "k8s.io/api/core/v1"                   // Node、NodeList 等 API 对象的类型定义
	"k8s.io/apimachinery/pkg/api/resource"        // resource.MustParse：把 "4" "16Gi" 解析成资源数量
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // ListOptions、ListMeta、Status 等元数据类型
	"k8s.io/apimachinery/pkg/runtime"             // runtime.Object：所有 API 对象都满足的空接口
	"k8s.io/apimachinery/pkg/watch"               // watch.Event、watch.Interface：事件流的类型
	"k8s.io/client-go/tools/cache"                // cache.ListerWatcher：Reflector 要求客户端提供的接口
) // import 块结束

// Server 扮演 API Server：保存"集群里的当前状态"，并记录客户端发来的 List / Watch 请求。
type Server struct { // 一个结构体 = 一台只管 Node 的迷你 API Server
	mu         sync.Mutex              // 互斥锁：objects、nextRV 等字段不允许两个 goroutine 同时改
	objects    map[string]*corev1.Node // key 是节点名，value 是集群里的当前对象
	nextRV     int                     // 下一个可分配的 resourceVersion
	listCalls  int                     // List 一共被调用了几次
	watchCalls int                     // Watch 一共被调用了几次
	watchOpts  []metav1.ListOptions    // 每次 Watch 请求携带的参数
	watcher    *fakeWatcher            // 最近一次 Watch 建立的连接
} // Server 结构体结束

// NewServer 创建一个"集群"，里面已经有传入的节点，resourceVersion 从 1 开始依次分配。
func NewServer(nodes ...*corev1.Node) *Server { // ... 表示可变参数：可以传任意多个节点
	s := &Server{objects: map[string]*corev1.Node{}, nextRV: 1} // & 取地址：拿到指针，后续都通过它改同一个 Server
	for _, n := range nodes {                                   // range 遍历传入的每个节点；_ 丢弃下标，只要元素
		n.ResourceVersion = strconv.Itoa(s.nextRV) // 给这个节点分配版本号：第 1 个是 "1"
		s.nextRV++                                 // 版本计数器加一，下一个节点用更大的版本号
		s.objects[n.Name] = n.DeepCopy()           // DeepCopy 复制一份存进 map，调用方之后改原对象不影响"集群"
	} // for 循环结束
	return s // 返回这台"集群"的指针
} // NewServer 结束

// Node 构造一个节点对象，ready 决定它的 NodeReady 条件。
func Node(name string, ready bool) *corev1.Node { // 返回 *corev1.Node：指向节点对象的指针
	status := corev1.ConditionFalse // 先默认 NotReady
	if ready {                      // ready 为 true 时改成 Ready
		status = corev1.ConditionTrue // 条件成立：改成 ConditionTrue
	} // if 结束
	quantities := corev1.ResourceList{ // ResourceList 是 map[资源名]数量
		corev1.ResourceCPU:    resource.MustParse("4"),    // 4 个 CPU 核
		corev1.ResourceMemory: resource.MustParse("16Gi"), // 16 GiB 内存
	} // quantities 定义结束
	return &corev1.Node{ // 用复合字面量一次性填好整个结构体，& 返回它的指针
		ObjectMeta: metav1.ObjectMeta{Name: name}, // 元数据：只有名字
		Status: corev1.NodeStatus{ // 状态部分
			Capacity:    quantities,                                                       // 节点的总容量
			Allocatable: quantities,                                                       // 可分配量（演示里和容量相同）
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}, // Ready 条件
		}, // Status 结束
	} // return 的对象字面量结束
} // Node 结束

// ListerWatcher 把服务器以 cache.ListerWatcher 的身份交给 Reflector 或 Informer。
// cache.ListerWatcher 只要求两个方法：List 和 Watch。*Server 正好有这两个方法，签名也一致，
// 所以 Go 自动认为它实现了这个接口，不需要另外声明。
func (s *Server) ListerWatcher() cache.ListerWatcher { return s } // (s *Server) 是接收者：相当于其他语言的 this；接口实现是隐式的

// List 返回全量对象。list.metadata.resourceVersion 是"这份数据的版本"，客户端应从这个版本开始 Watch。
func (s *Server) List(options metav1.ListOptions) (runtime.Object, error) { // 签名必须和 cache.ListerWatcher 里定义的一致
	s.mu.Lock()         // 进临界区前先加锁
	defer s.mu.Unlock() // defer：函数返回时才解锁，中间任何一行 return 都不会忘记解锁
	s.listCalls++       // 统计：List 被调用的次数加一

	list := &corev1.NodeList{ListMeta: metav1.ListMeta{ResourceVersion: strconv.Itoa(s.nextRV - 1)}} // s.nextRV-1 = 当前已分配的最大版本号
	for _, n := range s.objects {                                                                    // 把 map 里的每个节点都放进返回值
		list.Items = append(list.Items, *n.DeepCopy()) // DeepCopy 再解引用：给出去的是副本，不是集群里的原对象
	} // for 循环结束
	sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name }) // 按节点名排序，保证每次 List 顺序一致
	return list, nil                                                                               // error 返回 nil 表示没有出错
} // List 结束

// Watch 建立一条事件流。之后的修改会通过这条流推送给客户端。
func (s *Server) Watch(options metav1.ListOptions) (watch.Interface, error) { // 返回 watch.Interface：客户端只认识这个接口
	s.mu.Lock()                                // 加锁保护 watchOpts、watcher 等字段
	defer s.mu.Unlock()                        // 函数返回时解锁
	s.watchCalls++                             // 统计：Watch 被调用的次数加一
	s.watchOpts = append(s.watchOpts, options) // 记下这次请求的参数，供 Stats 和演示程序检查

	w := newFakeWatcher(options.ResourceVersion) // 建一条新的事件连接（带缓冲的通道）
	s.watcher = w                                // 服务器只记得最近一条连接：notify 只推给它

	// 流式 List（watch-list）：客户端带上 sendInitialEvents=true 时，服务端先推送全量的合成 Added 事件，
	// 再推送一个带 k8s.io/initial-events-end 注解的 Bookmark，表示"初始数据发完了"。
	if options.SendInitialEvents != nil && *options.SendInitialEvents { // SendInitialEvents 是 *bool：先判空再取值
		names := make([]string, 0, len(s.objects)) // 收集所有节点名，容量预分配避免多次扩容
		for name := range s.objects {              // 只用 map 的 key，所以只有一个循环变量
			names = append(names, name) // 追加到切片末尾
		} // for 循环结束
		sort.Strings(names)          // 排序后推送顺序稳定
		for _, name := range names { // 按排好的顺序逐个推送
			w.send(watch.Event{Type: watch.Added, Object: s.objects[name].DeepCopy()}) // 每个现有对象发一条合成的 Added 事件
		} // for 循环结束
		w.send(watch.Event{Type: watch.Bookmark, Object: &corev1.Node{ObjectMeta: metav1.ObjectMeta{ // 最后一条 Bookmark 事件
			ResourceVersion: strconv.Itoa(s.nextRV - 1),                                   // 告诉客户端当前版本号
			Annotations:     map[string]string{metav1.InitialEventsAnnotationKey: "true"}, // 这个注解表示「初始数据发完了」
		}}}) // Bookmark 事件结束
	} // if（sendInitialEvents）结束
	return w, nil // 返回这条连接；客户端通过 ResultChan() 读事件
} // Watch 结束

// Modify 修改一个节点：分配新的 resourceVersion，并向客户端推送 Modified 事件。
func (s *Server) Modify(name string, mutate func(*corev1.Node)) { // mutate 是函数参数：由调用方决定改什么字段
	s.mu.Lock()                    // 整个「读-改-写-推送」都在锁内完成
	defer s.mu.Unlock()            // 函数返回时解锁
	current, ok := s.objects[name] // map 取值有两个返回值：ok=false 表示节点不存在
	if !ok {                       // 不存在就静默返回（演示程序不会传错名字）
		return // 节点不存在：直接返回
	} // if 结束
	updated := current.DeepCopy()                                           // 在副本上改，改成功才替换
	mutate(updated)                                                         // 调用调用方传入的修改函数
	updated.ResourceVersion = strconv.Itoa(s.nextRV)                        // 修改后的对象拿到新的版本号
	s.nextRV++                                                              // 版本计数器加一
	s.objects[name] = updated                                               // 用新对象替换 map 里的旧对象
	s.notify(watch.Event{Type: watch.Modified, Object: updated.DeepCopy()}) // 向 Watch 客户端推送 Modified 事件
} // Modify 结束

// AddNode 新增一个节点，并向客户端推送 Added 事件。
func (s *Server) AddNode(node *corev1.Node) { // 与 Modify 同一套「加锁-改-推送」的流程
	s.mu.Lock()                                                       // 加锁
	defer s.mu.Unlock()                                               // 函数返回时解锁
	node.ResourceVersion = strconv.Itoa(s.nextRV)                     // 新节点也分配版本号
	s.nextRV++                                                        // 版本计数器加一
	s.objects[node.Name] = node.DeepCopy()                            // 存进 map = 出现在"集群"里
	s.notify(watch.Event{Type: watch.Added, Object: node.DeepCopy()}) // 推送 Added 事件
} // AddNode 结束

// DeleteNode 删除一个节点，并向客户端推送 Deleted 事件。
func (s *Server) DeleteNode(name string) { // 与 Modify 同一套「加锁-改-推送」的流程
	s.mu.Lock()                    // 加锁
	defer s.mu.Unlock()            // 函数返回时解锁
	current, ok := s.objects[name] // 先取出来，推 Deleted 事件时要带上这个对象
	if !ok {                       // 不存在就无事可做
		return // 节点不存在：直接返回
	} // if 结束
	delete(s.objects, name)                                                // 从 map 删掉 = 从"集群"里消失
	s.notify(watch.Event{Type: watch.Deleted, Object: current.DeepCopy()}) // 推送 Deleted 事件
} // DeleteNode 结束

// ExpireWatch 模拟"客户端携带的 resourceVersion 太旧"：服务端结束这条 watch，并返回 410 Gone。
func (s *Server) ExpireWatch() { // 演示程序在需要时手动调用它
	s.mu.Lock()           // 加锁
	defer s.mu.Unlock()   // 函数返回时解锁
	if s.watcher == nil { // 还没有任何 Watch 连接时无事可做
		return // 没有连接：直接返回
	} // if 结束
	s.watcher.send(watch.Event{Type: watch.Error, Object: &metav1.Status{ // 发一条 Error 类型的事件
		Status:  metav1.StatusFailure,                                                              // "Failure"：这是一个失败状态
		Code:    http.StatusGone,                                                                   // 410
		Reason:  metav1.StatusReasonExpired,                                                        // "Expired"：Reflector 靠它识别出要重新 List
		Message: fmt.Sprintf("too old resource version: %s (%d)", s.watcher.requestedRV, s.nextRV), // 和真实 API Server 同款的错误文本
	}}) // Error 事件结束
} // ExpireWatch 结束

// notify 把一个事件推给当前的 watch 连接。
// 调用方必须已经持有 s.mu。
func (s *Server) notify(event watch.Event) { // 小写开头：只在 fakeapi 包内部使用
	if s.watcher != nil { // 没有客户端在 Watch 时事件直接丢弃（真实 API Server 也只保证推给已建立的连接）
		s.watcher.send(event) // 把事件塞进连接的通道
	} // if 结束
} // notify 结束

// Stats 返回 List、Watch 的调用次数，以及每次 Watch 请求的参数。
func (s *Server) Stats() (listCalls, watchCalls int, watchOpts []metav1.ListOptions) { // 命名返回值：不用先声明三个变量
	s.mu.Lock()                                                                         // 加锁
	defer s.mu.Unlock()                                                                 // 函数返回时解锁
	return s.listCalls, s.watchCalls, append([]metav1.ListOptions(nil), s.watchOpts...) // ... 展开切片：复制一份，避免调用方改到内部数据
} // Stats 结束

// fakeWatcher 是一条 watch 连接：一个带缓冲的事件通道。
type fakeWatcher struct { // 实现 watch.Interface 的两个方法：Stop 和 ResultChan
	mu          sync.Mutex       // 保护 closed 字段：Stop 和 send 可能在不同 goroutine 里同时执行
	ch          chan watch.Event // 事件通道：服务器往里发，客户端从里读
	closed      bool             // 是否已被 Stop 关闭
	requestedRV string           // 客户端建立这条连接时携带的 resourceVersion，只用于拼出错误信息
} // fakeWatcher 结构体结束

func newFakeWatcher(requestedRV string) *fakeWatcher { // 构造函数：缓冲区 200，服务器推事件时几乎不会阻塞
	return &fakeWatcher{ch: make(chan watch.Event, 200), requestedRV: requestedRV} // make 的第二个参数就是缓冲区大小
} // newFakeWatcher 结束

func (w *fakeWatcher) ResultChan() <-chan watch.Event { return w.ch } // <-chan 表示只收不发：客户端拿到的是单向只读通道

func (w *fakeWatcher) Stop() { // 实现 watch.Interface 要求的第二个方法：关闭这条连接
	w.mu.Lock()         // 加锁
	defer w.mu.Unlock() // 函数返回时解锁
	if !w.closed {      // closed 标志保证只 close 一次：close 已关闭的通道会 panic
		w.closed = true // 先立标志
		close(w.ch)     // 关闭通道后，客户端的 range 循环会自然结束
	} // if 结束
} // Stop 结束

func (w *fakeWatcher) send(event watch.Event) { // 小写开头：只有 fakeapi 包内部（notify、ExpireWatch）调用它
	w.mu.Lock()         // 加锁
	defer w.mu.Unlock() // 函数返回时解锁
	if !w.closed {      // 连接已关闭就丢弃事件：往已关闭的通道发送会 panic
		w.ch <- event // 发送事件（通道有 200 缓冲，一般不会阻塞）
	} // if 结束
} // send 结束
