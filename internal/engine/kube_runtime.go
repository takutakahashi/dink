package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	executil "k8s.io/client-go/util/exec"
)

type KubeRuntime struct {
	client      kubernetes.Interface
	namespace   string
	restConfig  *restclient.Config
	instanceUID types.UID
	scopeHash   string
}

func NewKubeRuntime(client kubernetes.Interface, namespace string, restConfig *restclient.Config, instanceUID types.UID, scopeHash string) (*KubeRuntime, error) {
	if client == nil || restConfig == nil {
		return nil, errors.New("Kubernetes client and REST config are required for exec/attach")
	}
	if instanceUID == "" || scopeHash == "" {
		return nil, errors.New("instance UID and scope hash are required for streaming ownership checks")
	}
	return &KubeRuntime{client: client, namespace: namespace, restConfig: restConfig, instanceUID: instanceUID, scopeHash: scopeHash}, nil
}

func (k *KubeRuntime) ownedPod(ctx context.Context, name string, uid types.UID) (*core.Pod, error) {
	pod, err := k.client.CoreV1().Pods(k.namespace).Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, fail(409, "Kubernetes pod is no longer available")
	}
	if err != nil {
		return nil, err
	}
	if uid == "" {
		return nil, fail(409, "expected pod UID is required for streaming access")
	}
	if pod.UID != uid {
		return nil, fail(409, "Kubernetes pod identity changed; refusing to access it")
	}
	if pod.Labels[baseLabel] != "true" || pod.Labels[ownerLabel] != string(k.instanceUID) || pod.Labels[scopeHashLabel] != k.scopeHash || pod.Labels[kindLabel] != "pod" {
		return nil, fail(409, "Kubernetes pod is not a dink workload")
	}
	return pod, nil
}

func (k *KubeRuntime) Logs(ctx context.Context, pod string, uid types.UID, container string, options LogOptions) (io.ReadCloser, error) {
	if _, err := k.ownedPod(ctx, pod, uid); err != nil {
		return nil, err
	}
	opts := &core.PodLogOptions{Container: container, Follow: options.Follow, Timestamps: options.Timestamps}
	if options.Tail >= 0 {
		tail := options.Tail
		opts.TailLines = &tail
	}
	if !options.Since.IsZero() {
		seconds := int64(time.Since(options.Since).Seconds())
		if seconds < 1 {
			seconds = 1
		}
		opts.SinceSeconds = &seconds
	}
	if !options.Until.IsZero() {
		opts.TailLines = nil
	}
	stream, err := k.client.CoreV1().Pods(k.namespace).GetLogs(pod, opts).Stream(ctx)
	if err != nil {
		return nil, fmt.Errorf("stream pod logs: %w", err)
	}
	return stream, nil
}

func (k *KubeRuntime) Attach(ctx context.Context, request AttachRequest) error {
	pod, err := k.ownedPod(ctx, request.Pod, request.PodUID)
	if err != nil {
		return err
	}
	req := k.client.CoreV1().RESTClient().Post().Resource("pods").Namespace(k.namespace).Name(pod.Name).SubResource("attach")
	req.VersionedParams(&core.PodAttachOptions{
		Container: request.Container, Stdin: request.Stdin, Stdout: request.Stdout, Stderr: request.Stderr, TTY: request.Tty,
	}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(k.restConfig, http.MethodPost, req.URL())
	if err != nil {
		return fmt.Errorf("attach: %w", err)
	}
	attachOptions := remotecommand.StreamOptions{
		Stdin: request.In, Stdout: request.Out, Stderr: request.Err, Tty: request.Tty,
	}
	if request.Tty && request.Resize != nil {
		attachOptions.TerminalSizeQueue = terminalSizeQueue(request.Resize)
	}
	err = executor.StreamWithContext(ctx, attachOptions)
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.EOF) {
		return fmt.Errorf("attach stream: %w", err)
	}
	return nil
}

func (k *KubeRuntime) Exec(ctx context.Context, request ExecRequest) (int, error) {
	pod, err := k.ownedPod(ctx, request.Pod, request.PodUID)
	if err != nil {
		return -1, err
	}
	command := request.Command
	if len(command) == 0 {
		return -1, fail(400, "exec command is empty")
	}
	if len(request.Env) > 0 || request.WorkingDir != "" {
		command, err = shellWrappedCommand(request)
		if err != nil {
			return -1, err
		}
	}
	req := k.client.CoreV1().RESTClient().Post().Resource("pods").Namespace(k.namespace).Name(pod.Name).SubResource("exec")
	req.VersionedParams(&core.PodExecOptions{
		Container: request.Container, Command: command, Stdin: request.Stdin != nil,
		Stdout: request.Stdout != nil, Stderr: request.Stderr != nil, TTY: request.Tty,
	}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(k.restConfig, http.MethodPost, req.URL())
	if err != nil {
		return -1, fmt.Errorf("exec: %w", err)
	}
	streamOptions := remotecommand.StreamOptions{
		Stdin: request.Stdin, Stdout: request.Stdout, Stderr: request.Stderr, Tty: request.Tty,
	}
	if request.Tty {
		streamOptions.TerminalSizeQueue = terminalSizeQueue(request.Resize)
	}
	err = executor.StreamWithContext(ctx, streamOptions)
	if err == nil {
		return 0, nil
	}
	var exitErr executil.CodeExitError
	if errors.As(err, &exitErr) {
		return exitErr.Code, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return -1, ctxErr
	}
	if errors.Is(err, io.EOF) {
		return 0, nil
	}
	return -1, fmt.Errorf("exec stream: %w", err)
}

// terminalSizeQueue adapts the engine's size channel to the remotecommand
// interface. A nil channel yields a nil queue, and a closed channel tells
// remotecommand that no more resizes will arrive.
type terminalSizeQueue <-chan TerminalSize

func (q terminalSizeQueue) Next() *remotecommand.TerminalSize {
	if q == nil {
		return nil
	}
	size, ok := <-q
	if !ok {
		return nil
	}
	return &remotecommand.TerminalSize{Width: size.Width, Height: size.Height}
}

func shellWrappedCommand(request ExecRequest) ([]string, error) {
	var script strings.Builder
	if request.WorkingDir != "" {
		script.WriteString("cd -- ")
		script.WriteString(shellQuote(request.WorkingDir))
		script.WriteString(" || exit 125\n")
	}
	for _, variable := range request.Env {
		name, value, ok := strings.Cut(variable, "=")
		if !ok || !validEnvName(name) {
			return nil, fail(400, "exec environment variable names must match [A-Za-z_][A-Za-z0-9_]*")
		}
		script.WriteString("export ")
		script.WriteString(name)
		script.WriteString("=")
		script.WriteString(shellQuote(value))
		script.WriteString("\n")
	}
	script.WriteString("exec")
	for _, arg := range request.Command {
		script.WriteString(" ")
		script.WriteString(shellQuote(arg))
	}
	return []string{"/bin/sh", "-c", script.String()}, nil
}

func validEnvName(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || r == '_' || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return true
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}

type KubePortForwarder struct {
	client      kubernetes.Interface
	namespace   string
	restConfig  *restclient.Config
	instanceUID types.UID
	scopeHash   string
}

func NewKubePortForwarder(client kubernetes.Interface, namespace string, restConfig *restclient.Config, instanceUID types.UID, scopeHash string) (*KubePortForwarder, error) {
	if client == nil || restConfig == nil {
		return nil, errors.New("Kubernetes client and REST config are required for port forwarding")
	}
	if instanceUID == "" || scopeHash == "" {
		return nil, errors.New("instance UID and scope hash are required for port forwarding ownership checks")
	}
	return &KubePortForwarder{client: client, namespace: namespace, restConfig: restConfig, instanceUID: instanceUID, scopeHash: scopeHash}, nil
}

type kubePortPublisher struct {
	listener   net.Listener
	hostIP     string
	hostPort   int
	remotePort int

	// stop is closed by Close to request shutdown. ready is closed once the
	// port-forwarder has been assigned and is listening. done is closed once
	// forwarding has fully exited, whether it failed or was shut down.
	stop  chan struct{}
	ready chan struct{}
	done  chan struct{}

	closeOnce sync.Once
	doneOnce  sync.Once

	mu        sync.Mutex
	forwarder *portforward.PortForwarder
}

func (k *KubePortForwarder) Publish(ctx context.Context, pod string, uid types.UID, hostIP string, hostPort, containerPort int) (Publisher, error) {
	if uid == "" {
		return nil, fail(409, "expected pod UID is required for published ports")
	}
	if hostIP == "" {
		hostIP = "0.0.0.0"
	}
	ip := net.ParseIP(hostIP)
	if ip == nil || ip.To4() == nil {
		return nil, fail(400, "published port host IP must be an IPv4 address")
	}
	if hostPort < 0 || hostPort > 65535 || containerPort < 1 || containerPort > 65535 {
		return nil, fail(400, "published ports must be between 0 and 65535 (0 requests an ephemeral host port)")
	}
	// net.Listen binds atomically. A requested host port of zero lets the
	// kernel choose an unused port, and the publisher records that effective
	// allocation separately from the user's request.
	listener, err := net.Listen("tcp4", net.JoinHostPort(hostIP, strconv.Itoa(hostPort)))
	if err != nil {
		return nil, fail(409, "cannot reserve published port %s:%d: %v", hostIP, hostPort, err)
	}
	effectivePort := hostPort
	if address, ok := listener.Addr().(*net.TCPAddr); ok {
		effectivePort = address.Port
	}
	if effectivePort < 1 || effectivePort > 65535 {
		_ = listener.Close()
		return nil, fail(500, "kernel returned an invalid effective published port")
	}
	publisher := &kubePortPublisher{
		listener: listener, hostIP: hostIP, hostPort: effectivePort, remotePort: containerPort,
		stop: make(chan struct{}), ready: make(chan struct{}), done: make(chan struct{}),
	}
	go publisher.forward(ctx, k, pod, uid)
	go publisher.accept(ctx)
	return publisher, nil
}

func (p *kubePortPublisher) forward(ctx context.Context, k *KubePortForwarder, pod string, uid types.UID) {
	if err := waitForPodRunning(ctx, k.client, k.namespace, pod, uid, k.instanceUID, k.scopeHash, p.stop); err != nil {
		p.finish()
		return
	}
	req := k.client.CoreV1().RESTClient().Post().Resource("pods").Namespace(k.namespace).Name(pod).SubResource("portforward")
	transport, upgrader, err := spdy.RoundTripperFor(k.restConfig)
	if err != nil {
		p.finish()
		return
	}
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, req.URL())
	listening := make(chan struct{})
	forwarder, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{fmt.Sprintf("0:%d", p.remotePort)}, p.stop, listening, io.Discard, io.Discard)
	if err != nil {
		p.finish()
		return
	}
	p.mu.Lock()
	p.forwarder = forwarder
	p.mu.Unlock()

	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = forwarder.ForwardPorts()
	}()

	// Publish readiness only after the forwarder is assigned so a proxy that
	// observes p.ready can never race an unassigned forwarder.
	select {
	case <-listening:
		close(p.ready)
	case <-exited:
		p.finish()
		return
	case <-p.stop:
		forwarder.Close()
		<-exited
		p.finish()
		return
	case <-ctx.Done():
		forwarder.Close()
		<-exited
		p.finish()
		return
	}

	// Wait for the actual end of forwarding, not just for setup to complete.
	select {
	case <-exited:
	case <-p.stop:
		forwarder.Close()
		<-exited
	case <-ctx.Done():
		forwarder.Close()
		<-exited
	}
	p.finish()
}

// finish records completion exactly once and wakes every blocked proxy and
// accept loop. There is no consumable error channel: a single close reaches
// all waiters.
func (p *kubePortPublisher) finish() {
	p.doneOnce.Do(func() {
		_ = p.listener.Close()
		close(p.done)
	})
}

func (p *kubePortPublisher) getForwarder() *portforward.PortForwarder {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.forwarder
}

func (p *kubePortPublisher) accept(ctx context.Context) {
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		go p.proxy(ctx, conn)
	}
}

func (p *kubePortPublisher) proxy(ctx context.Context, client net.Conn) {
	defer client.Close()
	select {
	case <-p.ready:
	case <-p.done:
		return
	case <-p.stop:
		return
	case <-ctx.Done():
		return
	}
	forwarder := p.getForwarder()
	if forwarder == nil {
		return
	}
	ports, err := forwarder.GetPorts()
	if err != nil || len(ports) == 0 {
		return
	}
	upstream, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(ports[0].Local))), 5*time.Second)
	if err != nil {
		return
	}
	defer upstream.Close()

	bridgeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-p.stop:
		case <-p.done:
		case <-ctx.Done():
		}
		cancel()
	}()
	bridgeConns(bridgeCtx, client, upstream)
}

func (p *kubePortPublisher) HostPort() int {
	return p.hostPort
}

func (p *kubePortPublisher) Close() error {
	p.closeOnce.Do(func() {
		close(p.stop)
		_ = p.listener.Close()
		if forwarder := p.getForwarder(); forwarder != nil {
			forwarder.Close()
		}
	})
	return nil
}

// bridgeConns copies bytes in both directions and preserves TCP half-close
// semantics: when one side reaches EOF, only the peer's write half is closed so
// the opposite direction can keep streaming a response. Cancellation closes
// both connections to unblock both copy goroutines.
//
// A single goroutine closes the completion channel after both copies finish;
// the copy goroutines never close it themselves, which avoids a double close.
func bridgeConns(ctx context.Context, left, right net.Conn) {
	var copies sync.WaitGroup
	copies.Add(2)
	copyHalf := func(dst, src net.Conn) {
		defer copies.Done()
		_, _ = io.Copy(dst, src)
		if closeWriter, ok := dst.(interface{ CloseWrite() error }); ok {
			_ = closeWriter.CloseWrite()
		} else {
			_ = dst.Close()
		}
	}
	go copyHalf(right, left)
	go copyHalf(left, right)

	exited := make(chan struct{})
	go func() {
		copies.Wait()
		close(exited)
	}()

	select {
	case <-exited:
	case <-ctx.Done():
		_ = left.Close()
		_ = right.Close()
		<-exited
	}
}

func waitForPodRunning(ctx context.Context, client kubernetes.Interface, namespace, name string, uid, instanceUID types.UID, scopeHash string, stop <-chan struct{}) error {
	timeout := time.NewTimer(5 * time.Minute)
	defer timeout.Stop()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		pod, err := client.CoreV1().Pods(namespace).Get(ctx, name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return fail(409, "pod disappeared before published port could be established")
		}
		if err != nil {
			return err
		}
		if uid == "" || pod.UID != uid {
			return fail(409, "pod identity changed before published port could be established")
		}
		if pod.Labels[baseLabel] != "true" || pod.Labels[ownerLabel] != string(instanceUID) || pod.Labels[scopeHashLabel] != scopeHash || pod.Labels[kindLabel] != "pod" {
			return fail(409, "refusing to port-forward to an unowned pod")
		}
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name != "workload" {
				continue
			}
			if status.State.Running != nil {
				return nil
			}
			if status.State.Terminated != nil {
				return fail(409, "container exited before published port could be established")
			}
		}
		if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
			return fail(409, "pod exited before published port could be established")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-stop:
			return context.Canceled
		case <-timeout.C:
			return fail(504, "timed out waiting for pod to run")
		case <-ticker.C:
		}
	}
}
