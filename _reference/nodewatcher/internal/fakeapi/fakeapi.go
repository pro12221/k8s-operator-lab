// Package fakeapi 用内存里的一个 map 模拟 API Server 的 List 和 Watch。
// 第 1 章的演示程序通过它驱动 Reflector 和 Informer，所以不需要真实集群。
package fakeapi

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

// Server 扮演 API Server：保存"集群里的当前状态"，并记录客户端发来的 List / Watch 请求。
type Server struct {
	mu         sync.Mutex
	objects    map[string]*corev1.Node // key 是节点名，value 是集群里的当前对象
	nextRV     int                     // 下一个可分配的 resourceVersion
	listCalls  int                     // List 一共被调用了几次
	watchCalls int                     // Watch 一共被调用了几次
	watchOpts  []metav1.ListOptions    // 每次 Watch 请求携带的参数
	watcher    *fakeWatcher            // 最近一次 Watch 建立的连接
}

// NewServer 创建一个"集群"，里面已经有传入的节点，resourceVersion 从 1 开始依次分配。
func NewServer(nodes ...*corev1.Node) *Server {
	s := &Server{objects: map[string]*corev1.Node{}, nextRV: 1}
	for _, n := range nodes {
		n.ResourceVersion = strconv.Itoa(s.nextRV)
		s.nextRV++
		s.objects[n.Name] = n.DeepCopy()
	}
	return s
}

// Node 构造一个节点对象，ready 决定它的 NodeReady 条件。
func Node(name string, ready bool) *corev1.Node {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	quantities := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("4"),
		corev1.ResourceMemory: resource.MustParse("16Gi"),
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{
			Capacity:    quantities,
			Allocatable: quantities,
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}},
		},
	}
}

// ListerWatcher 把服务器以 cache.ListerWatcher 的身份交给 Reflector 或 Informer。
// cache.ListerWatcher 只要求两个方法：List 和 Watch。*Server 正好有这两个方法，签名也一致，
// 所以 Go 自动认为它实现了这个接口，不需要另外声明。
func (s *Server) ListerWatcher() cache.ListerWatcher { return s }

// List 返回全量对象。list.metadata.resourceVersion 是"这份数据的版本"，客户端应从这个版本开始 Watch。
func (s *Server) List(options metav1.ListOptions) (runtime.Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++

	list := &corev1.NodeList{ListMeta: metav1.ListMeta{ResourceVersion: strconv.Itoa(s.nextRV - 1)}}
	for _, n := range s.objects {
		list.Items = append(list.Items, *n.DeepCopy())
	}
	sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
	return list, nil
}

// Watch 建立一条事件流。之后的修改会通过这条流推送给客户端。
func (s *Server) Watch(options metav1.ListOptions) (watch.Interface, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.watchCalls++
	s.watchOpts = append(s.watchOpts, options)

	w := newFakeWatcher(options.ResourceVersion)
	s.watcher = w

	// 流式 List（watch-list）：客户端带上 sendInitialEvents=true 时，服务端先推送全量的合成 Added 事件，
	// 再推送一个带 k8s.io/initial-events-end 注解的 Bookmark，表示"初始数据发完了"。
	if options.SendInitialEvents != nil && *options.SendInitialEvents {
		names := make([]string, 0, len(s.objects))
		for name := range s.objects {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			w.send(watch.Event{Type: watch.Added, Object: s.objects[name].DeepCopy()})
		}
		w.send(watch.Event{Type: watch.Bookmark, Object: &corev1.Node{ObjectMeta: metav1.ObjectMeta{
			ResourceVersion: strconv.Itoa(s.nextRV - 1),
			Annotations:     map[string]string{metav1.InitialEventsAnnotationKey: "true"},
		}}})
	}
	return w, nil
}

// Modify 修改一个节点：分配新的 resourceVersion，并向客户端推送 Modified 事件。
func (s *Server) Modify(name string, mutate func(*corev1.Node)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.objects[name]
	if !ok {
		return
	}
	updated := current.DeepCopy()
	mutate(updated)
	updated.ResourceVersion = strconv.Itoa(s.nextRV)
	s.nextRV++
	s.objects[name] = updated
	s.notify(watch.Event{Type: watch.Modified, Object: updated.DeepCopy()})
}

// AddNode 新增一个节点，并向客户端推送 Added 事件。
func (s *Server) AddNode(node *corev1.Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	node.ResourceVersion = strconv.Itoa(s.nextRV)
	s.nextRV++
	s.objects[node.Name] = node.DeepCopy()
	s.notify(watch.Event{Type: watch.Added, Object: node.DeepCopy()})
}

// DeleteNode 删除一个节点，并向客户端推送 Deleted 事件。
func (s *Server) DeleteNode(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.objects[name]
	if !ok {
		return
	}
	delete(s.objects, name)
	s.notify(watch.Event{Type: watch.Deleted, Object: current.DeepCopy()})
}

// ExpireWatch 模拟"客户端携带的 resourceVersion 太旧"：服务端结束这条 watch，并返回 410 Gone。
func (s *Server) ExpireWatch() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.watcher == nil {
		return
	}
	s.watcher.send(watch.Event{Type: watch.Error, Object: &metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    http.StatusGone,
		Reason:  metav1.StatusReasonExpired,
		Message: fmt.Sprintf("too old resource version: %s (%d)", s.watcher.requestedRV, s.nextRV),
	}})
}

// notify 把一个事件推给当前的 watch 连接。
// 调用方必须已经持有 s.mu。
func (s *Server) notify(event watch.Event) {
	if s.watcher != nil {
		s.watcher.send(event)
	}
}

// Stats 返回 List、Watch 的调用次数，以及每次 Watch 请求的参数。
func (s *Server) Stats() (listCalls, watchCalls int, watchOpts []metav1.ListOptions) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listCalls, s.watchCalls, append([]metav1.ListOptions(nil), s.watchOpts...)
}

// fakeWatcher 是一条 watch 连接：一个带缓冲的事件通道。
type fakeWatcher struct {
	mu          sync.Mutex
	ch          chan watch.Event
	closed      bool
	requestedRV string // 客户端建立这条连接时携带的 resourceVersion，只用于拼出错误信息
}

func newFakeWatcher(requestedRV string) *fakeWatcher {
	return &fakeWatcher{ch: make(chan watch.Event, 200), requestedRV: requestedRV}
}

func (w *fakeWatcher) ResultChan() <-chan watch.Event { return w.ch }

func (w *fakeWatcher) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed {
		w.closed = true
		close(w.ch)
	}
}

func (w *fakeWatcher) send(event watch.Event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed {
		w.ch <- event
	}
}
