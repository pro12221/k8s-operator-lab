package main // controller.go 与 main.go 同属 package main

import ( // 第一组：标准库
	"context" // ctx：贯穿所有方法
	"reflect" // reflect.DeepEqual：比较新旧对象
	"time"    // worker 的重启周期
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                                    // corev1.Service：要监听的对象
	networkingv1 "k8s.io/api/networking/v1"                        // networkingv1.Ingress：要维护的对象
	apierrors "k8s.io/apimachinery/pkg/api/errors"                 // apierrors.IsNotFound 等：判断错误类型
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"                  // ObjectMeta、OwnerReference、GetControllerOf
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"             // utilruntime.HandleError：统一的错误记录
	"k8s.io/apimachinery/pkg/util/wait"                            // wait.UntilWithContext
	coreinformers "k8s.io/client-go/informers/core/v1"             // ServiceInformer 接口
	networkinginformers "k8s.io/client-go/informers/networking/v1" // IngressInformer 接口
	"k8s.io/client-go/kubernetes"                                  // kubernetes.Interface
	corelisters "k8s.io/client-go/listers/core/v1"                 // ServiceLister：读 Service 缓存
	networkinglisters "k8s.io/client-go/listers/networking/v1"     // IngressLister：读 Ingress 缓存
	"k8s.io/client-go/tools/cache"                                 // key 函数、EventHandler
	"k8s.io/client-go/util/workqueue"                              // 限速队列
) // import 结束

const ( // 常量块
	// exposeAnnotation 写在 Service 上。值为 "true" 时，控制器为这个 Service 维护一个 Ingress。
	exposeAnnotation = "ingress/http" // 注解的键

	// workers 是同时处理队列的 goroutine 数量。
	workers = 5 // 并发 worker 数

	// maxRetries 是同一个 key 处理失败多少次后放弃。
	maxRetries = 10 // 重试上限
) // 常量块结束

// Controller 监听 Service，保证"Ingress 是否存在"与"Service 是否要求对外暴露"一致。
type Controller struct { // 控制器的全部状态
	// client 用来写 API Server。读操作一律走下面两个 lister，也就是走本地缓存。
	client        kubernetes.Interface            // 接口而不是具体类型：方便测试时替换成 fake
	serviceLister corelisters.ServiceLister       // 读 Service 的本地缓存
	ingressLister networkinglisters.IngressLister // 读 Ingress 的本地缓存

	// queue 是限速队列，里面只放 key（namespace/name），不放对象。
	queue workqueue.TypedRateLimitingInterface[string] // 泛型接口：队列里是 string
} // Controller 结束

// NewController 创建控制器并注册 EventHandler。必须在 Informer 启动之前调用。
func NewController(client kubernetes.Interface, services coreinformers.ServiceInformer, // 参数用接口：只要能提供 Lister/Informer 就行
	ingresses networkinginformers.IngressInformer) *Controller { // 返回 *Controller
	c := &Controller{ // 构造结构体
		client:        client,             // 写 API Server 用
		serviceLister: services.Lister(),  // 从 Informer 拿 Lister
		ingressLister: ingresses.Lister(), // 同上
		// 课程里的写法是 workqueue.NewNamedRateLimitingQueue(DefaultControllerRateLimiter(), name)。
		// v0.36 改成了带类型参数的版本，队列里放什么类型由 [string] 指定。
		queue: workqueue.NewTypedRateLimitingQueueWithConfig( // 构造限速队列
			workqueue.DefaultTypedControllerRateLimiter[string](),                  // 默认限速器
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "ingressManager"}, // 队列名（出现在性能分析里）
		), // 队列构造结束
	} // 结构体结束

	// Service 新增、变化：把这个 Service 入队。
	_, _ = services.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{ // 忽略返回的注册句柄和错误
		AddFunc: func(obj interface{}) { c.enqueueService(obj) }, // 新增
		UpdateFunc: func(oldObj, newObj interface{}) { // 更新：新旧两个对象
			// 内容没有变化的更新（例如重新 List 之后产生的通知）不需要处理。
			if reflect.DeepEqual(oldObj, newObj) { // 深度比较：两个对象完全一样
				return // 跳过，不入队
			} // if 结束
			c.enqueueService(newObj) // 有实质变化：入队
		}, // UpdateFunc 结束
	}) // EventHandler 结束

	// Ingress 被删除（例如有人手动删掉了）：把它所属的 Service 入队，由 syncService 重新创建。
	_, _ = ingresses.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{ // 只注册 DeleteFunc
		DeleteFunc: func(obj interface{}) { c.enqueueOwnerService(obj) }, // 只关心删除
	}) // EventHandler 结束

	return c // 返回控制器
} // NewController 结束

// enqueueService 把一个 Service 对象变成队列里的一个 key。
func (c *Controller) enqueueService(obj interface{}) { // ⑥：对象 → key
	// 删除事件里拿到的可能是"墓碑"（DeletedFinalStateUnknown），DeletionHandlingMetaNamespaceKeyFunc 会处理它。
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj) // 能同时处理正常对象和墓碑的 key 函数
	if err != nil {                                             // 对象类型不对
		utilruntime.HandleError(err) // 记录错误，不 panic
		return                       // 丢弃这个事件
	} // if 结束
	c.queue.Add(key) // 入队
} // enqueueService 结束

// enqueueOwnerService 在 Ingress 被删除时，找到它的属主 Service 并入队。
func (c *Controller) enqueueOwnerService(obj interface{}) { // 删除事件的回调
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok { // 先拆墓碑
		obj = tombstone.Obj // 换成原对象
	} // if 结束
	ingress, ok := obj.(*networkingv1.Ingress) // 断言回 Ingress
	if !ok {                                   // 不是 Ingress（不该发生）
		return // 丢弃
	} // if 结束
	owner := metav1.GetControllerOf(ingress)     // 从 OwnerReference 里找控制器属主
	if owner == nil || owner.Kind != "Service" { // 没有属主，或属主不是 Service
		return // 不管它
	} // if 结束
	c.queue.Add(ingress.Namespace + "/" + ingress.Name) // Ingress 与 Service 同名同 namespace：直接拼出 Service 的 key
} // enqueueOwnerService 结束

// Run 启动 worker 并阻塞，直到 ctx 被取消。
func (c *Controller) Run(ctx context.Context) { // 控制器的入口，main.go 里调用
	defer utilruntime.HandleCrashWithContext(ctx) // worker panic 时记录而不是整个进程崩溃
	defer c.queue.ShutDown()                      // Run 返回时关闭队列，worker 随之退出

	// 课程里的写法是 go wait.Until(c.worker, time.Minute, stopCh)。
	// v0.36 的等价写法是 wait.UntilWithContext；worker 只在队列关闭时才返回，所以这个周期平时不起作用。
	for i := 0; i < workers; i++ { // 启动 5 个并发 worker
		go wait.UntilWithContext(ctx, c.runWorker, time.Minute) // worker 意外返回时 1 分钟后重启
	} // for 结束
	<-ctx.Done() // 阻塞等待退出信号
} // Run 结束

// runWorker 不停地从队列取任务，直到队列关闭。
func (c *Controller) runWorker(ctx context.Context) { // 每个并发 worker 跑的都是它
	for c.processNextItem(ctx) { // 每次处理一个 key
	} // for 结束（processNextItem 返回 false 时退出）
} // runWorker 结束

// processNextItem 取出一个 key 交给 syncService；失败则限速重试。返回 false 表示队列已关闭。
func (c *Controller) processNextItem(ctx context.Context) bool { // ⑦：取一个 key、处理一个 key
	key, shutdown := c.queue.Get() // 取一个 key；shutdown=true 表示队列已关闭
	if shutdown {                  // 队列关闭
		return false // 让 worker 退出
	} // if 结束
	// Done 必须调用，否则这个 key 会一直被当作"处理中"，以后无法再次入队。
	defer c.queue.Done(key) // 无论成败都要 Done

	if err := c.syncService(ctx, key); err != nil { // 真正的处理
		c.handleError(ctx, key, err) // 失败：安排重试或放弃
	} // if 结束
	return true // 继续处理下一个
} // processNextItem 结束

// syncService 是"调谐"：读取 Service 当前的状态，决定要不要创建或删除 Ingress。
// 所有读取都来自本地缓存，只有创建和删除会访问 API Server。
func (c *Controller) syncService(ctx context.Context, key string) error { // ⑧：期望状态 vs 当前状态
	namespace, name, err := cache.SplitMetaNamespaceKey(key) // 把 key 拆回 namespace 和 name
	if err != nil {                                          // key 格式不对
		return err // key 无法解析：直接失败
	} // if 结束

	service, err := c.serviceLister.Services(namespace).Get(name) // 从本地缓存读 Service
	if apierrors.IsNotFound(err) {                                // Service 已经不存在
		// Service 已经不存在。Ingress 上有指向 Service 的 OwnerReference，
		// 垃圾回收器会自动删除它，这里不需要做任何事。
		return nil // 什么都不用做
	} // if 结束
	if err != nil { // 其他读取错误
		return err // 原样返回，让上层处理
	} // if 结束

	wantsIngress := service.Annotations[exposeAnnotation] == "true" // 期望状态：注解是否要求暴露
	ingress, err := c.ingressLister.Ingresses(namespace).Get(name)  // 当前状态：从缓存读 Ingress
	switch {                                                        // 无表达式的 switch：四种组合
	case wantsIngress && apierrors.IsNotFound(err): // 要 Ingress，但还没有
		// 缓存里还没有这个 Ingress：创建它。如果它其实已经存在（缓存还没收到它的事件），
		// API Server 会返回 AlreadyExists，这也算处理完成。
		_, err := c.client.NetworkingV1().Ingresses(namespace).Create(ctx, newIngress(service), metav1.CreateOptions{}) // 写 API Server
		if apierrors.IsAlreadyExists(err) {                                                                             // 已经存在：不算错误
			return nil // 目的已经达成
		} // if 结束
		return err // 其他错误原样返回
	case wantsIngress: // 要 Ingress，而且已经存在
		// Ingress 已经存在，不需要处理；如果是别的读取错误，原样返回。
		return err // err 为 nil 时返回 nil（不用做任何事）
	case err == nil: // 不要 Ingress，但它存在
		// Service 不再要求对外暴露：删除 Ingress。
		return c.client.NetworkingV1().Ingresses(namespace).Delete(ctx, ingress.Name, metav1.DeleteOptions{}) // 写 API Server
	case apierrors.IsNotFound(err): // 不要 Ingress，也没有 Ingress
		// 本来就没有 Ingress。
		return nil // 无事可做
	default: // 读 Ingress 时出了别的错
		return err // 原样返回
	} // switch 结束
} // syncService 结束

// handleError 在失败时安排一次限速重试；重试次数达到上限后放弃这个 key。
func (c *Controller) handleError(ctx context.Context, key string, err error) { // 由 processNextItem 在失败时调用
	if c.queue.NumRequeues(key) < maxRetries { // 还没到上限
		c.queue.AddRateLimited(key) // 按指数退避安排重试
		return                      // 等待重试
	} // if 结束
	utilruntime.HandleErrorWithContext(ctx, err, "重试次数已达上限，放弃处理", "key", key) // 记录放弃
	c.queue.Forget(key)                                                       // 清掉失败计数
} // handleError 结束

// newIngress 根据 Service 构造出要创建的 Ingress。
func newIngress(service *corev1.Service) *networkingv1.Ingress { // 纯函数：只依赖入参
	pathType, ingressClassName := networkingv1.PathTypePrefix, "nginx" // 两个局部变量一起赋值
	return &networkingv1.Ingress{                                      // 复合字面量填整个对象
		ObjectMeta: metav1.ObjectMeta{ // 元数据
			Name:      service.Name,      // Ingress 与 Service 同名
			Namespace: service.Namespace, // 同 namespace
			// OwnerReference 的作用：Service 被删除时，垃圾回收器自动删除这个 Ingress。
			OwnerReferences: []metav1.OwnerReference{ // 指向属主 Service
				*metav1.NewControllerRef(service, corev1.SchemeGroupVersion.WithKind("Service")), // 解引用：数组元素要值不是指针
			}, // OwnerReferences 结束
		}, // ObjectMeta 结束
		Spec: networkingv1.IngressSpec{ // 规格部分
			IngressClassName: &ingressClassName, // 用 nginx 这个 IngressClass（& 取地址，字段要求指针）
			Rules: []networkingv1.IngressRule{{ // 路由规则列表，只有一条
				Host: "example.com", // 演示用的固定域名
				IngressRuleValue: networkingv1.IngressRuleValue{ // 规则的值
					HTTP: &networkingv1.HTTPIngressRuleValue{ // HTTP 规则
						Paths: []networkingv1.HTTPIngressPath{{ // 只有一条路径规则
							Path:     "/",       // 根路径
							PathType: &pathType, // Prefix 匹配
							Backend: networkingv1.IngressBackend{ // 流量转发到哪
								Service: &networkingv1.IngressServiceBackend{ // 转给一个 Service
									Name: service.Name,                                // 转给这个 Service
									Port: networkingv1.ServiceBackendPort{Number: 80}, // 80 端口
								}, // Service 结束
							}, // Backend 结束
						}}, // Paths 结束（列表和唯一的路径一起关）
					}, // HTTP 结束
				}, // IngressRuleValue 结束
			}}, // Rules 结束（列表和唯一的规则一起关）
		}, // Spec 结束
	} // Ingress 字面量结束
} // newIngress 结束
