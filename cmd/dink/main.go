package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/takutakahashi/dink/internal/engine"
	"k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	endpoint := flag.String("listen", "unix:///tmp/dink.sock", "unix:// socket path or loopback TCP address")
	kubeconfig := flag.String("kubeconfig", "", "path to a kubeconfig")
	kubeQPS := flag.Float64("kube-qps", 50, "client-side Kubernetes request rate limit; concurrent Compose waits poll Pod and record state, so client-go's 5 QPS default is too low")
	kubeBurst := flag.Int("kube-burst", 100, "client-side Kubernetes burst above --kube-qps")
	namespace := flag.String("namespace", "", "Kubernetes namespace (defaults to kubeconfig context)")
	slots := flag.Int("reserved-slots", 0, "reserved names per kind (0 disables)")
	scope := flag.String("scope", "default", "dink instance name within the namespace")
	dnsDomain := flag.String("dns-domain", "dink.local", "domain used for scoped container aliases")
	clusterDomain := flag.String("cluster-domain", "cluster.local", "Kubernetes cluster DNS domain that the scoped resolver must deny")
	coreDNSImage := flag.String("coredns-image", "coredns/coredns:1.11.3", "CoreDNS image for the scoped resolver")
	clusterDNSNamespace := flag.String("cluster-dns-namespace", "kube-system", "namespace of the cluster DNS service used for upstream forwarding")
	shimImage := flag.String("shim-image", "busybox:1.37-musl", "static BusyBox image used to stage the shared-network process shim for network_mode container:/service:")
	volumeSize := flag.String("volume-size", "1Gi", "default size for named volumes (PVCs)")
	podCIDRs := flag.String("pod-cidrs", "", "comma-separated pod CIDRs excluded from external egress; omit to deny external egress")
	serviceCIDRs := flag.String("service-cidrs", "", "comma-separated service CIDRs excluded from external egress; omit to deny external egress")
	registryPush := flag.String("registry-push", "", "base repository for images loaded through /images/load; dink appends an instance- and image-isolated path (for example 127.0.0.1:5000/dink)")
	registryRuntime := flag.String("registry-runtime", "", "base repository visible to Kubernetes for loaded images; defaults to --registry-push and is also the BuildKit runtime fallback")
	registryPushAuthFile := flag.String("registry-push-auth-file", "", "path to a static Docker config JSON auth file for configured registries; mount it from an operator Secret, never a ConfigMap")
	registryRuntimeSecret := flag.String("registry-runtime-secret", "", "name of an operator-created dockerconfigjson Secret used by kubelet to pull loaded or built images; for BuildKit builds dink also reads it in memory to verify the runtime tag, without mounting it into the builder")
	registryAllowHTTP := flag.Bool("registry-allow-http", false, "TEST ONLY: permit plain HTTP to configured push/runtime registries; loopback and RFC1918 addresses are otherwise rejected because the registry client would silently use HTTP")
	imageLoadMaxBytes := flag.Int64("image-load-max-bytes", 4<<30, "maximum Docker image archive size accepted by /images/load")
	archiveMaxBytes := flag.Int64("container-archive-max-bytes", 1<<30, "maximum compressed wire or decoded tar archive size accepted by the container archive/copy API")
	metricsSource := flag.String("metrics-source", "", "optional container statistics source for docker stats; \"kubernetes\" reads CPU and memory from metrics.k8s.io")
	var bindRoots stringList
	flag.Var(&bindRoots, "bind-source-root", "daemon-authorized root for read-only Compose bind/config/secret sources; repeat for multiple roots; dink snapshots contents into Pod-scoped Kubernetes Secrets and never creates hostPath volumes")
	var bindPVCMappings stringList
	flag.Var(&bindPVCMappings, "bind-pvc-mapping", "operator mapping ROOT=PVC:SUBPATH for writable binds; ROOT must be the PVC mounted into the daemon Pod; repeat for multiple roots; dink verifies the PVC by name and UID and never creates, mutates, adopts, or deletes it")
	bindSourceMaxBytes := flag.Int64("bind-source-max-bytes", 512<<10, "maximum raw bytes per read-only bind snapshot")
	buildKitEndpoint := flag.String("buildkit-endpoint", "", "explicit BuildKit control endpoint for Buildx (tls://host:port, or h2c:// only on loopback)")
	buildKitCAFile := flag.String("buildkit-ca-file", "", "CA bundle for a TLS BuildKit endpoint")
	buildKitCertFile := flag.String("buildkit-cert-file", "", "client certificate for mutual-TLS BuildKit")
	buildKitKeyFile := flag.String("buildkit-key-file", "", "client key for mutual-TLS BuildKit")
	buildKitServerName := flag.String("buildkit-server-name", "", "TLS server name for the BuildKit endpoint")
	buildKitPush := flag.String("buildkit-push", "", "builder-visible registry base repository for translated build exports; defaults to --registry-push")
	buildKitRuntime := flag.String("buildkit-runtime", "", "runtime-visible registry base repository for built images; defaults to --registry-runtime and works without --registry-push")
	buildKitImage := flag.String("buildkit-image", "", "opt-in managed rootless BuildKit Pod image (for example moby/buildkit:v0.26.1-rootless)")
	buildKitSeccomp := flag.String("buildkit-seccomp-profile", "RuntimeDefault", "seccomp profile for the managed BuildKit Pod (RuntimeDefault, Unconfined, or Localhost); relaxing requires operator authorization")
	buildKitAppArmor := flag.String("buildkit-apparmor-profile", "RuntimeDefault", "AppArmor profile for the managed BuildKit Pod (RuntimeDefault, Unconfined, or Localhost); relaxing requires operator authorization")
	buildKitInsecureRegistry := flag.Bool("buildkit-insecure-registry", false, "TEST ONLY: configure the managed builder to use plain HTTP for its builder-visible registry")
	buildKitRegistryNamespace := flag.String("buildkit-registry-namespace", "", "namespace of the operator-owned registry Pods the managed builder may reach; defaults to the dink namespace")
	buildKitRegistryPodSelector := flag.String("buildkit-registry-pod-selector", "", "key=value[,key=value] label selector for the operator-owned registry Pods the managed builder may reach; needed when the CNI does not match Pod IPs via ipBlock")
	buildKitPushSecret := flag.String("buildkit-push-secret", "", "optional operator-created dockerconfigjson Secret for authenticated managed-builder pushes; read in memory and used only as a scoped /session fallback when Buildx supplies no credentials for the configured builder registry; never mounted into the builder or persisted")
	buildKitAllowSetuidHelper := flag.Bool("buildkit-allow-setuid-helper", false, "opt-in: clear no_new_privs and add SETUID/SETGID for the managed rootless builder so newuidmap/newgidmap can create a user namespace; never enables privileged, host namespaces, hostPath, or token mounts")
	printRole := flag.Bool("print-slot-role", false, "print the reserved-slot Role as JSON and exit")
	flag.Parse()
	if *printRole {
		role, err := engine.SlotRole(*namespace, *scope, *slots)
		if err != nil {
			log.Fatal(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(role); err != nil {
			log.Fatal(err)
		}
		return
	}

	loading := clientcmd.NewDefaultClientConfigLoadingRules()
	loading.ExplicitPath = *kubeconfig
	config := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loading, &clientcmd.ConfigOverrides{})
	restConfig, err := config.ClientConfig()
	if err != nil {
		log.Fatal(err)
	}
	if err := applyKubeRateLimits(restConfig, *kubeQPS, *kubeBurst); err != nil {
		log.Fatal(err)
	}
	if *namespace == "" {
		*namespace, _, err = config.Namespace()
		if err != nil {
			log.Fatal(err)
		}
	}
	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	handler, err := engine.New(ctx, engine.Config{
		Namespace: *namespace, Scope: *scope, ReservedSlots: *slots, CoreDNSImage: *coreDNSImage, DNSDomain: *dnsDomain, ClusterDomain: *clusterDomain,
		ClusterDNSNamespace: *clusterDNSNamespace, ShimImage: *shimImage, VolumeSize: *volumeSize,
		PodCIDRs: splitList(*podCIDRs), ServiceCIDRs: splitList(*serviceCIDRs),
		RegistryPush: *registryPush, RegistryRuntime: *registryRuntime,
		RegistryPushAuthFile: *registryPushAuthFile, RegistryRuntimeSecret: *registryRuntimeSecret,
		RegistryAllowHTTP: *registryAllowHTTP,
		ImageLoadMaxBytes: *imageLoadMaxBytes, ArchiveMaxBytes: *archiveMaxBytes, MetricsSource: *metricsSource,
		BindRoots: []string(bindRoots), BindPVCMappings: []string(bindPVCMappings), BindSourceMaxBytes: *bindSourceMaxBytes,
		BuildKitEndpoint: *buildKitEndpoint, BuildKitCAFile: *buildKitCAFile,
		BuildKitCertFile: *buildKitCertFile, BuildKitKeyFile: *buildKitKeyFile,
		BuildKitServerName: *buildKitServerName, BuildKitPush: *buildKitPush, BuildKitRuntime: *buildKitRuntime,
		BuildKitImage: *buildKitImage, BuildKitSeccompProfile: *buildKitSeccomp, BuildKitAppArmorProfile: *buildKitAppArmor,
		BuildKitInsecureRegistry: *buildKitInsecureRegistry, BuildKitPushSecret: *buildKitPushSecret,
		BuildKitAllowSetuidHelper: *buildKitAllowSetuidHelper,
		BuildKitRegistryNamespace: *buildKitRegistryNamespace, BuildKitRegistryPodSelector: *buildKitRegistryPodSelector,
	}, engine.Dependencies{Client: client, RestConfig: restConfig})
	if err != nil {
		log.Fatal(err)
	}
	defer handler.Close()

	var listener net.Listener
	if path, ok := strings.CutPrefix(*endpoint, "unix://"); ok {
		_ = os.Remove(path)
		// Set the mask before bind so an untrusted user never has socket access.
		mask := syscall.Umask(0077)
		listener, err = net.Listen("unix", path)
		syscall.Umask(mask)
	} else {
		host, _, parseErr := net.SplitHostPort(*endpoint)
		if ip := net.ParseIP(host); parseErr != nil || ip == nil || !ip.IsLoopback() {
			log.Fatal("TCP listener must use a loopback IP address")
		}
		listener, err = net.Listen("tcp", *endpoint)
	}
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	log.Printf("listening on %s (namespace %s, scope %s)", listener.Addr(), *namespace, *scope)
	if err := server.Serve(listener); err != http.ErrServerClosed {
		log.Print(err)
	}
}

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(value string) error {
	*s = append(*s, value)
	return nil
}

func splitList(value string) []string {
	result := []string{}
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			result = append(result, item)
		}
	}
	return result
}

func applyKubeRateLimits(config *restclient.Config, qps float64, burst int) error {
	if config == nil {
		return fmt.Errorf("Kubernetes REST config is required")
	}
	if math.IsNaN(qps) || math.IsInf(qps, 0) || qps <= 0 {
		return fmt.Errorf("--kube-qps must be a finite positive number")
	}
	if burst < 1 {
		return fmt.Errorf("--kube-burst must be at least 1")
	}
	config.QPS = float32(qps)
	config.Burst = burst
	return nil
}
