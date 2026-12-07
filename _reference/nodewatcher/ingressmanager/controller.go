package main

import (
	"context"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	coreinformers "k8s.io/client-go/informers/core/v1"
	networkinginformers "k8s.io/client-go/informers/networking/v1"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	networkinglisters "k8s.io/client-go/listers/networking/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

const (
	// exposeAnnotation 写在 Service 上。值为 "true" 时，控制器为这个 Service 维护一个 Ingress。
	exposeAnnotation = "ingress/http"

	// workers 是同时处理队列的 goroutine 数量。
	workers = 5

	// maxRetries 是同一个 key 处理失败多少次后放弃。
	maxRetries = 10
)

// Controller 监听 Service，保证"Ingress 是否存在"与"Service 是否要求对外暴露"一致。
type Controller struct {
	// client 用来写 API Server。读操作一律走下面两个 lister，也就是走本地缓存。
	client        kubernetes.Interface
	serviceLister corelisters.ServiceLister
	ingressLister networkinglisters.IngressLister

	// queue 是限速队列，里面只放 key（namespace/name），不放对象。
	queue workqueue.TypedRateLimitingInterface[string]
}

// NewController 创建控制器并注册 EventHandler。必须在 Informer 启动之前调用。
func NewController(client kubernetes.Interface, services coreinformers.ServiceInformer,
	ingresses networkinginformers.IngressInformer) *Controller {
	c := &Controller{
		client:        client,
		serviceLister: services.Lister(),
		ingressLister: ingresses.Lister(),
		// 课程里的写法是 workqueue.NewNamedRateLimitingQueue(DefaultControllerRateLimiter(), name)。
		// v0.36 改成了带类型参数的版本，队列里放什么类型由 [string] 指定。
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "ingressManager"},
		),
	}

	// Service 新增、变化：把这个 Service 入队。
	_, _ = services.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueueService(obj) },
		UpdateFunc: func(oldObj, newObj interface{}) {
			// 内容没有变化的更新（例如重新 List 之后产生的通知）不需要处理。
			if reflect.DeepEqual(oldObj, newObj) {
				return
			}
			c.enqueueService(newObj)
		},
	})

	// Ingress 被删除（例如有人手动删掉了）：把它所属的 Service 入队，由 syncService 重新创建。
	_, _ = ingresses.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		DeleteFunc: func(obj interface{}) { c.enqueueOwnerService(obj) },
	})

	return c
}

// enqueueService 把一个 Service 对象变成队列里的一个 key。
func (c *Controller) enqueueService(obj interface{}) {
	// 删除事件里拿到的可能是"墓碑"（DeletedFinalStateUnknown），DeletionHandlingMetaNamespaceKeyFunc 会处理它。
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		utilruntime.HandleError(err)
		return
	}
	c.queue.Add(key)
}

// enqueueOwnerService 在 Ingress 被删除时，找到它的属主 Service 并入队。
func (c *Controller) enqueueOwnerService(obj interface{}) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	ingress, ok := obj.(*networkingv1.Ingress)
	if !ok {
		return
	}
	owner := metav1.GetControllerOf(ingress)
	if owner == nil || owner.Kind != "Service" {
		return
	}
	c.queue.Add(ingress.Namespace + "/" + ingress.Name)
}

// Run 启动 worker 并阻塞，直到 ctx 被取消。
func (c *Controller) Run(ctx context.Context) {
	defer utilruntime.HandleCrashWithContext(ctx)
	defer c.queue.ShutDown()

	// 课程里的写法是 go wait.Until(c.worker, time.Minute, stopCh)。
	// v0.36 的等价写法是 wait.UntilWithContext；worker 只在队列关闭时才返回，所以这个周期平时不起作用。
	for i := 0; i < workers; i++ {
		go wait.UntilWithContext(ctx, c.runWorker, time.Minute)
	}
	<-ctx.Done()
}

// runWorker 不停地从队列取任务，直到队列关闭。
func (c *Controller) runWorker(ctx context.Context) {
	for c.processNextItem(ctx) {
	}
}

// processNextItem 取出一个 key 交给 syncService；失败则限速重试。返回 false 表示队列已关闭。
func (c *Controller) processNextItem(ctx context.Context) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	// Done 必须调用，否则这个 key 会一直被当作"处理中"，以后无法再次入队。
	defer c.queue.Done(key)

	if err := c.syncService(ctx, key); err != nil {
		c.handleError(ctx, key, err)
	}
	return true
}

// syncService 是"调谐"：读取 Service 当前的状态，决定要不要创建或删除 Ingress。
// 所有读取都来自本地缓存，只有创建和删除会访问 API Server。
func (c *Controller) syncService(ctx context.Context, key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return err
	}

	service, err := c.serviceLister.Services(namespace).Get(name)
	if apierrors.IsNotFound(err) {
		// Service 已经不存在。Ingress 上有指向 Service 的 OwnerReference，
		// 垃圾回收器会自动删除它，这里不需要做任何事。
		return nil
	}
	if err != nil {
		return err
	}

	wantsIngress := service.Annotations[exposeAnnotation] == "true"
	ingress, err := c.ingressLister.Ingresses(namespace).Get(name)
	switch {
	case wantsIngress && apierrors.IsNotFound(err):
		// 缓存里还没有这个 Ingress：创建它。如果它其实已经存在（缓存还没收到它的事件），
		// API Server 会返回 AlreadyExists，这也算处理完成。
		_, err := c.client.NetworkingV1().Ingresses(namespace).Create(ctx, newIngress(service), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	case wantsIngress:
		// Ingress 已经存在，不需要处理；如果是别的读取错误，原样返回。
		return err
	case err == nil:
		// Service 不再要求对外暴露：删除 Ingress。
		return c.client.NetworkingV1().Ingresses(namespace).Delete(ctx, ingress.Name, metav1.DeleteOptions{})
	case apierrors.IsNotFound(err):
		// 本来就没有 Ingress。
		return nil
	default:
		return err
	}
}

// handleError 在失败时安排一次限速重试；重试次数达到上限后放弃这个 key。
func (c *Controller) handleError(ctx context.Context, key string, err error) {
	if c.queue.NumRequeues(key) < maxRetries {
		c.queue.AddRateLimited(key)
		return
	}
	utilruntime.HandleErrorWithContext(ctx, err, "重试次数已达上限，放弃处理", "key", key)
	c.queue.Forget(key)
}

// newIngress 根据 Service 构造出要创建的 Ingress。
func newIngress(service *corev1.Service) *networkingv1.Ingress {
	pathType, ingressClassName := networkingv1.PathTypePrefix, "nginx"
	return &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      service.Name,
			Namespace: service.Namespace,
			// OwnerReference 的作用：Service 被删除时，垃圾回收器自动删除这个 Ingress。
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(service, corev1.SchemeGroupVersion.WithKind("Service")),
			},
		},
		Spec: networkingv1.IngressSpec{
			IngressClassName: &ingressClassName,
			Rules: []networkingv1.IngressRule{{
				Host: "example.com",
				IngressRuleValue: networkingv1.IngressRuleValue{
					HTTP: &networkingv1.HTTPIngressRuleValue{
						Paths: []networkingv1.HTTPIngressPath{{
							Path:     "/",
							PathType: &pathType,
							Backend: networkingv1.IngressBackend{
								Service: &networkingv1.IngressServiceBackend{
									Name: service.Name,
									Port: networkingv1.ServiceBackendPort{Number: 80},
								},
							},
						}},
					},
				},
			}},
		},
	}
}
