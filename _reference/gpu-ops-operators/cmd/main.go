/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main // Operator 的入口

import ( // 标准库
	"crypto/tls" // TLS 配置
	"flag"       // 命令行参数
	"os"         // os.Exit

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth" // 空导入：注册各种认证插件

	"k8s.io/client-go/kubernetes" // kubernetes.Clientset：Eviction API 需要它

	"k8s.io/apimachinery/pkg/runtime"                                 // runtime.Scheme
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"                // utilruntime.Must
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"               // 内置资源的类型注册
	ctrl "sigs.k8s.io/controller-runtime"                             // Manager 等
	"sigs.k8s.io/controller-runtime/pkg/client/config"                // config.RegisterFlags：--kubeconfig
	"sigs.k8s.io/controller-runtime/pkg/healthz"                      // 健康检查
	"sigs.k8s.io/controller-runtime/pkg/log/zap"                      // zap 日志
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"              // metrics 认证过滤器
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server" // metrics 服务配置
	"sigs.k8s.io/controller-runtime/pkg/webhook"                      // webhook 配置

	defragv1 "github.com/pro12221/gpu-ops-operators/api/defrag/v1"                          // GPUDefragPolicy 类型
	oversellv1 "github.com/pro12221/gpu-ops-operators/api/oversell/v1"                      // OversellPolicy 类型
	defragcontroller "github.com/pro12221/gpu-ops-operators/internal/controller/defrag"     // 碎片整理控制器
	oversellcontroller "github.com/pro12221/gpu-ops-operators/internal/controller/oversell" // 超卖控制器
	// +kubebuilder:scaffold:imports // 新控制器的 import 插在这行前面
) // import 结束

var ( // 两个包级变量
	scheme   = runtime.NewScheme()        // 类型注册表
	setupLog = ctrl.Log.WithName("setup") // 初始化日志
) // var 结束

func init() { // 包初始化
	utilruntime.Must(clientgoscheme.AddToScheme(scheme)) // 登记内置类型

	utilruntime.Must(oversellv1.AddToScheme(scheme)) // 登记 OversellPolicy
	utilruntime.Must(defragv1.AddToScheme(scheme))   // 登记GPUDefragPolicy
	// +kubebuilder:scaffold:scheme // 新 API 的注册插在这行前面
} // init 结束

// nolint:gocyclo
func main() { // 程序入口
	var metricsAddr string                                                                                   // metrics 监听地址
	var metricsCertPath, metricsCertName, metricsCertKey string                                              // metrics 证书
	var webhookCertPath, webhookCertName, webhookCertKey string                                              // webhook 证书
	var enableLeaderElection bool                                                                            // 是否选主
	var probeAddr string                                                                                     // 健康检查地址
	var secureMetrics bool                                                                                   // metrics 是否 HTTPS
	var enableHTTP2 bool                                                                                     // 是否允许 HTTP/2
	var tlsOpts []func(*tls.Config)                                                                          // TLS 微调函数
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+ // 参数说明跨两行
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.") // 默认 0 = 关闭
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.") // :8081
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,                                                   // 是否选主
		"Enable leader election for controller manager. "+ // 说明跨两行
			"Enabling this will ensure there is only one active controller manager.") // 默认关
	flag.BoolVar(&secureMetrics, "metrics-secure", true, // metrics 是否 HTTPS
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.") // 默认开
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.") // webhook 证书目录
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")     // 证书文件名
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")               // 私钥文件名
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",                                                         // metrics 证书目录
		"The directory that contains the metrics server certificate.") // 说明在下一行
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.") // 证书名
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")           // 私钥名
	flag.BoolVar(&enableHTTP2, "enable-http2", false,                                                                    // 是否允许 HTTP/2
		"If set, HTTP/2 will be enabled for the metrics and webhook servers") // 默认禁用
	opts := zap.Options{ // zap 日志选项
		Development: true, // 开发模式
	} // 选项结束
	opts.BindFlags(flag.CommandLine) // zap 选项转命令行参数
	// 注册 --kubeconfig 参数（脚手架生成的代码里没有这一行）。不指定时，controller-runtime
	// 依次查找 KUBECONFIG 环境变量、~/.kube/config，在集群内运行时使用 ServiceAccount。
	config.RegisterFlags(flag.CommandLine) // 本教程加的一行
	flag.Parse()                           // 解析全部参数

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts))) // 创建全局 logger

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) { // 关掉 HTTP/2
		setupLog.Info("Disabling HTTP/2")   // 打日志
		c.NextProtos = []string{"http/1.1"} // 只留 HTTP/1.1
	} // 函数结束

	if !enableHTTP2 { // 默认走这里
		tlsOpts = append(tlsOpts, disableHTTP2) // 加进列表
	} // if 结束

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts                // webhook 复用同一组 TLS 选项
	webhookServerOptions := webhook.Options{ // webhook 服务器选项
		TLSOpts: webhookTLSOpts, // TLS 微调
	} // 选项结束

	if len(webhookCertPath) > 0 { // 给了 webhook 证书目录
		setupLog.Info("Initializing webhook certificate watcher using provided certificates", // 打日志
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey) // 参数在下一行

		webhookServerOptions.CertDir = webhookCertPath  // 证书目录
		webhookServerOptions.CertName = webhookCertName // 证书文件
		webhookServerOptions.KeyName = webhookCertKey   // 私钥文件
	} // if 结束

	webhookServer := webhook.NewServer(webhookServerOptions) // 创建 webhook 服务器（本项目未注册 webhook）

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{ // metrics 服务器选项
		BindAddress:   metricsAddr,   // 监听地址
		SecureServing: secureMetrics, // 是否 HTTPS
		TLSOpts:       tlsOpts,       // TLS 微调
	} // 选项结束

	if secureMetrics { // HTTPS 时
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization // 要求认证/授权
	} // if 结束

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 { // 给了 metrics 证书目录
		setupLog.Info("Initializing metrics certificate watcher using provided certificates", // 打日志
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey) // 参数在下一行

		metricsServerOptions.CertDir = metricsCertPath  // 证书目录
		metricsServerOptions.CertName = metricsCertName // 证书文件
		metricsServerOptions.KeyName = metricsCertKey   // 私钥文件
	} // if 结束

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{ // 创建 Manager
		Scheme:                 scheme,                 // 类型注册表
		Metrics:                metricsServerOptions,   // metrics 配置
		WebhookServer:          webhookServer,          // webhook 配置
		HealthProbeBindAddress: probeAddr,              // 健康检查地址
		LeaderElection:         enableLeaderElection,   // 是否选主
		LeaderElectionID:       "a8f0523d.example.com", // 选主 Lease 名
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	}) // 选项结束
	if err != nil { // 创建失败
		setupLog.Error(err, "Failed to start manager") // 打错误
		os.Exit(1)                                     // 退出
	} // if 结束

	if err := (&oversellcontroller.OversellPolicyReconciler{ // 构造超卖 Reconciler
		Client: mgr.GetClient(), // Manager 的缓存客户端
		Scheme: mgr.GetScheme(), // Manager 的 scheme
	}).SetupWithManager(mgr); err != nil { // 注册
		setupLog.Error(err, "Failed to create controller", "controller", "oversell-oversellpolicy") // 打错误
		os.Exit(1)                                                                                  // 退出
	} // if 结束
	// The Eviction API is a subresource that the controller-runtime client does not expose,
	// so the defrag controller gets a typed clientset for it.
	kubeClient, err := kubernetes.NewForConfig(mgr.GetConfig()) // 另建一个类型化 clientset
	if err != nil {                                             // 创建失败
		setupLog.Error(err, "Failed to create clientset") // 打错误
		os.Exit(1)                                        // 退出
	} // if 结束
	if err := (&defragcontroller.GPUDefragPolicyReconciler{ // 构造碎片整理 Reconciler
		Client:  mgr.GetClient(),                         // 缓存客户端
		Scheme:  mgr.GetScheme(),                         // scheme
		Evicter: defragcontroller.NewEvicter(kubeClient), // 驱逐实现（见 eviction.go）
	}).SetupWithManager(mgr); err != nil { // 注册
		setupLog.Error(err, "Failed to create controller", "controller", "defrag-gpudefragpolicy") // 打错误
		os.Exit(1)                                                                                 // 退出
	} // if 结束
	// +kubebuilder:scaffold:builder // 新控制器的注册插在这行前面

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil { // 存活探针
		setupLog.Error(err, "Failed to set up health check") // 打错误
		os.Exit(1)                                           // 退出
	} // if 结束
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil { // 就绪探针
		setupLog.Error(err, "Failed to set up ready check") // 打错误
		os.Exit(1)                                          // 退出
	} // if 结束

	setupLog.Info("Starting manager")                            // 启动日志
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil { // 阻塞运行，优雅退出
		setupLog.Error(err, "Failed to run manager") // 打错误
		os.Exit(1)                                   // 退出
	} // if 结束
} // main 结束
