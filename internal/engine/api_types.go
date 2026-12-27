package engine

import (
	"context"
	"encoding/json"
	"io"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

type ContainerConfig struct {
	Hostname         string            `json:"Hostname,omitempty"`
	Domainname       string            `json:"Domainname,omitempty"`
	User             string            `json:"User,omitempty"`
	AttachStdin      bool              `json:"AttachStdin,omitempty"`
	AttachStdout     bool              `json:"AttachStdout,omitempty"`
	AttachStderr     bool              `json:"AttachStderr,omitempty"`
	ExposedPorts     map[string]object `json:"ExposedPorts,omitempty"`
	Tty              bool              `json:"Tty,omitempty"`
	OpenStdin        bool              `json:"OpenStdin,omitempty"`
	StdinOnce        bool              `json:"StdinOnce,omitempty"`
	Env              []string          `json:"Env,omitempty"`
	Cmd              []string          `json:"Cmd,omitempty"`
	Healthcheck      *HealthConfig     `json:"Healthcheck,omitempty"`
	ArgsEscaped      bool              `json:"ArgsEscaped,omitempty"`
	Image            string            `json:"Image,omitempty"`
	Volumes          map[string]object `json:"Volumes,omitempty"`
	WorkingDir       string            `json:"WorkingDir,omitempty"`
	Entrypoint       []string          `json:"Entrypoint,omitempty"`
	NetworkDisabled  bool              `json:"NetworkDisabled,omitempty"`
	OnBuild          []string          `json:"OnBuild,omitempty"`
	Labels           map[string]string `json:"Labels,omitempty"`
	StopSignal       string            `json:"StopSignal,omitempty"`
	StopTimeout      *int              `json:"StopTimeout,omitempty"`
	Shell            []string          `json:"Shell,omitempty"`
	HostConfig       HostConfig        `json:"HostConfig,omitempty"`
	NetworkingConfig NetworkingConfig  `json:"NetworkingConfig,omitempty"`
}

type HealthConfig struct {
	Test          []string      `json:"Test,omitempty"`
	Interval      time.Duration `json:"Interval,omitempty"`
	Timeout       time.Duration `json:"Timeout,omitempty"`
	StartPeriod   time.Duration `json:"StartPeriod,omitempty"`
	StartInterval time.Duration `json:"StartInterval,omitempty"`
	Retries       int           `json:"Retries,omitempty"`
}

type HostConfig struct {
	Binds                []string                 `json:"Binds,omitempty"`
	ContainerIDFile      string                   `json:"ContainerIDFile,omitempty"`
	LogConfig            json.RawMessage          `json:"LogConfig,omitempty"`
	NetworkMode          string                   `json:"NetworkMode,omitempty"`
	PortBindings         map[string][]PortBinding `json:"PortBindings,omitempty"`
	RestartPolicy        RestartPolicy            `json:"RestartPolicy,omitempty"`
	AutoRemove           bool                     `json:"AutoRemove,omitempty"`
	VolumeDriver         string                   `json:"VolumeDriver,omitempty"`
	VolumesFrom          []string                 `json:"VolumesFrom,omitempty"`
	ConsoleSize          [2]uint                  `json:"ConsoleSize,omitempty"`
	Annotations          map[string]string        `json:"Annotations,omitempty"`
	CapAdd               []string                 `json:"CapAdd,omitempty"`
	CapDrop              []string                 `json:"CapDrop,omitempty"`
	CgroupnsMode         string                   `json:"CgroupnsMode,omitempty"`
	Dns                  []string                 `json:"Dns,omitempty"`
	DnsOptions           []string                 `json:"DnsOptions,omitempty"`
	DnsSearch            []string                 `json:"DnsSearch,omitempty"`
	ExtraHosts           []string                 `json:"ExtraHosts,omitempty"`
	GroupAdd             []string                 `json:"GroupAdd,omitempty"`
	IpcMode              string                   `json:"IpcMode,omitempty"`
	Cgroup               string                   `json:"Cgroup,omitempty"`
	Links                []string                 `json:"Links,omitempty"`
	OomScoreAdj          int                      `json:"OomScoreAdj,omitempty"`
	PidMode              string                   `json:"PidMode,omitempty"`
	Privileged           bool                     `json:"Privileged,omitempty"`
	PublishAllPorts      bool                     `json:"PublishAllPorts,omitempty"`
	ReadonlyRootfs       bool                     `json:"ReadonlyRootfs,omitempty"`
	SecurityOpt          []string                 `json:"SecurityOpt,omitempty"`
	StorageOpt           map[string]string        `json:"StorageOpt,omitempty"`
	Tmpfs                map[string]string        `json:"Tmpfs,omitempty"`
	UTSMode              string                   `json:"UTSMode,omitempty"`
	UsernsMode           string                   `json:"UsernsMode,omitempty"`
	ShmSize              int64                    `json:"ShmSize,omitempty"`
	Sysctls              map[string]string        `json:"Sysctls,omitempty"`
	Runtime              string                   `json:"Runtime,omitempty"`
	Isolation            string                   `json:"Isolation,omitempty"`
	MaskedPaths          []string                 `json:"MaskedPaths,omitempty"`
	ReadonlyPaths        []string                 `json:"ReadonlyPaths,omitempty"`
	Init                 *bool                    `json:"Init,omitempty"`
	Mounts               []Mount                  `json:"Mounts,omitempty"`
	Devices              []DeviceMapping          `json:"Devices,omitempty"`
	Memory               int64                    `json:"Memory,omitempty"`
	MemorySwap           int64                    `json:"MemorySwap,omitempty"`
	MemoryReservation    int64                    `json:"MemoryReservation,omitempty"`
	MemorySwappiness     *int64                   `json:"MemorySwappiness,omitempty"`
	KernelMemory         int64                    `json:"KernelMemory,omitempty"`
	KernelMemoryTCP      int64                    `json:"KernelMemoryTCP,omitempty"`
	NanoCPUs             int64                    `json:"NanoCpus,omitempty"`
	CpuShares            int64                    `json:"CpuShares,omitempty"`
	CpuQuota             int64                    `json:"CpuQuota,omitempty"`
	CpuPeriod            int64                    `json:"CpuPeriod,omitempty"`
	CpuRealtimePeriod    int64                    `json:"CpuRealtimePeriod,omitempty"`
	CpuRealtimeRuntime   int64                    `json:"CpuRealtimeRuntime,omitempty"`
	CpuCount             int64                    `json:"CpuCount,omitempty"`
	CpuPercent           int64                    `json:"CpuPercent,omitempty"`
	CpusetCpus           string                   `json:"CpusetCpus,omitempty"`
	CpusetMems           string                   `json:"CpusetMems,omitempty"`
	CgroupParent         string                   `json:"CgroupParent,omitempty"`
	PidsLimit            *int64                   `json:"PidsLimit,omitempty"`
	Ulimits              []json.RawMessage        `json:"Ulimits,omitempty"`
	OomKillDisable       *bool                    `json:"OomKillDisable,omitempty"`
	BlkioWeight          uint16                   `json:"BlkioWeight,omitempty"`
	BlkioWeightDevice    []json.RawMessage        `json:"BlkioWeightDevice,omitempty"`
	BlkioDeviceReadBps   []json.RawMessage        `json:"BlkioDeviceReadBps,omitempty"`
	BlkioDeviceWriteBps  []json.RawMessage        `json:"BlkioDeviceWriteBps,omitempty"`
	BlkioDeviceReadIOps  []json.RawMessage        `json:"BlkioDeviceReadIOps,omitempty"`
	BlkioDeviceWriteIOps []json.RawMessage        `json:"BlkioDeviceWriteIOps,omitempty"`
	IOMaximumIOps        uint64                   `json:"IOMaximumIOps,omitempty"`
	IOMaximumBandwidth   uint64                   `json:"IOMaximumBandwidth,omitempty"`
	DeviceCgroupRules    []string                 `json:"DeviceCgroupRules,omitempty"`
	DeviceRequests       []json.RawMessage        `json:"DeviceRequests,omitempty"`
}

type PortBinding struct {
	HostIP   string `json:"HostIp,omitempty"`
	HostPort string `json:"HostPort,omitempty"`
}

type RestartPolicy struct {
	Name              string `json:"Name,omitempty"`
	MaximumRetryCount int    `json:"MaximumRetryCount,omitempty"`
}

type Mount struct {
	Target        string         `json:"Target,omitempty"`
	Source        string         `json:"Source,omitempty"`
	Type          string         `json:"Type,omitempty"`
	ReadOnly      bool           `json:"ReadOnly,omitempty"`
	Consistency   string         `json:"Consistency,omitempty"`
	BindOptions   *BindOptions   `json:"BindOptions,omitempty"`
	VolumeOptions *VolumeOptions `json:"VolumeOptions,omitempty"`
	TmpfsOptions  *TmpfsOptions  `json:"TmpfsOptions,omitempty"`
}

type BindOptions struct {
	Propagation            string `json:"Propagation,omitempty"`
	NonRecursive           bool   `json:"NonRecursive,omitempty"`
	CreateMountpoint       bool   `json:"CreateMountpoint,omitempty"`
	ReadOnlyNonRecursive   bool   `json:"ReadOnlyNonRecursive,omitempty"`
	ReadOnlyForceRecursive bool   `json:"ReadOnlyForceRecursive,omitempty"`
}

type VolumeOptions struct {
	NoCopy       bool              `json:"NoCopy,omitempty"`
	Labels       map[string]string `json:"Labels,omitempty"`
	Subpath      string            `json:"Subpath,omitempty"`
	DriverConfig *Driver           `json:"DriverConfig,omitempty"`
}

type Driver struct {
	Name    string            `json:"Name,omitempty"`
	Options map[string]string `json:"Options,omitempty"`
}

type TmpfsOptions struct {
	SizeBytes int64      `json:"SizeBytes,omitempty"`
	Mode      uint32     `json:"Mode,omitempty"`
	Options   [][]string `json:"Options,omitempty"`
}

type DeviceMapping struct {
	PathOnHost        string `json:"PathOnHost,omitempty"`
	PathInContainer   string `json:"PathInContainer,omitempty"`
	CgroupPermissions string `json:"CgroupPermissions,omitempty"`
}

type NetworkingConfig struct {
	EndpointsConfig map[string]*EndpointSettings `json:"EndpointsConfig,omitempty"`
}

type EndpointSettings struct {
	IPAMConfig          *EndpointIPAMConfig `json:"IPAMConfig,omitempty"`
	Links               []string            `json:"Links,omitempty"`
	Aliases             []string            `json:"Aliases,omitempty"`
	MacAddress          string              `json:"MacAddress,omitempty"`
	DriverOpts          map[string]string   `json:"DriverOpts,omitempty"`
	GwPriority          int                 `json:"GwPriority,omitempty"`
	NetworkID           string              `json:"NetworkID,omitempty"`
	EndpointID          string              `json:"EndpointID,omitempty"`
	Gateway             string              `json:"Gateway,omitempty"`
	IPAddress           string              `json:"IPAddress,omitempty"`
	IPPrefixLen         int                 `json:"IPPrefixLen,omitempty"`
	IPv6Gateway         string              `json:"IPv6Gateway,omitempty"`
	GlobalIPv6Address   string              `json:"GlobalIPv6Address,omitempty"`
	GlobalIPv6PrefixLen int                 `json:"GlobalIPv6PrefixLen,omitempty"`
	DNSNames            []string            `json:"DNSNames,omitempty"`
}

type EndpointIPAMConfig struct {
	IPv4Address  string   `json:"IPv4Address,omitempty"`
	IPv6Address  string   `json:"IPv6Address,omitempty"`
	LinkLocalIPs []string `json:"LinkLocalIPs,omitempty"`
}

type networkAttachment struct {
	Name    string   `json:"Name"`
	ID      string   `json:"ID"`
	Aliases []string `json:"Aliases,omitempty"`
}

type ContainerRecord struct {
	ID             string                   `json:"ID"`
	Name           string                   `json:"Name"`
	ImageID        string                   `json:"ImageID"`
	ImageRef       string                   `json:"ImageRef"`
	Created        time.Time                `json:"Created"`
	Config         ContainerConfig          `json:"Config"`
	Command        []string                 `json:"Command"`
	Args           []string                 `json:"Args"`
	Networks       []networkAttachment      `json:"Networks,omitempty"`
	DNSZoneID      string                   `json:"DNSZoneID,omitempty"`
	DNSAddress     string                   `json:"DNSAddress,omitempty"`
	Stopped        *ContainerState          `json:"Stopped,omitempty"`
	LogTail        []byte                   `json:"LogTail,omitempty"`
	LogTruncated   bool                     `json:"LogTruncated,omitempty"`
	LogCaptured    bool                     `json:"LogCaptured,omitempty"`
	AutoRemove     bool                     `json:"AutoRemove,omitempty"`
	PublishedPorts map[string][]PortBinding `json:"PublishedPorts,omitempty"`
	// Paused records that the workload processes were stopped with SIGSTOP.
	// It is cleared on start and stop and only reported while the Pod is
	// actually running.
	Paused bool `json:"Paused,omitempty"`
	// StartGeneration increments on every successful start request. A
	// background auto-remove watcher is scoped to one generation so a stale
	// watcher from a previous Pod cannot remove a record after a restart.
	StartGeneration int64 `json:"StartGeneration,omitempty"`
	// Platform is the normalized os/architecture[/variant] of the selected
	// image. It is used to constrain Pod scheduling so kubelet cannot run a
	// container from the wrong manifest.
	Platform string `json:"Platform,omitempty"`
	// MountSecrets records that container start materializes at least one
	// Pod-scoped Secret for a read-only bind snapshot. Deleting a container
	// with no such snapshots must not require (or attempt) Secret access.
	MountSecrets bool `json:"MountSecrets,omitempty"`

	// PodGroupOwnerID is set on containers created with network_mode
	// container:<id> or service:<name>. All members of a group share the
	// owner's Kubernetes Pod network namespace. Kubernetes container
	// membership is immutable, so members must exist before the owner starts.
	PodGroupOwnerID string `json:"PodGroupOwnerID,omitempty"`
	// MemberContainer is the Kubernetes container name for a group member.
	// Empty means the default single workload container.
	MemberContainer string `json:"MemberContainer,omitempty"`
	// GateStarted records whether a group member's process gate is open.
	GateStarted bool `json:"GateStarted,omitempty"`
}

// kubeContainer returns the Kubernetes container name that backs this Docker
// container. A shared-network owner uses the default workload name; joiners
// use a member-specific name inside the owner Pod.
func (c ContainerRecord) kubeContainer() string {
	if c.MemberContainer != "" {
		return c.MemberContainer
	}
	return workloadContainer
}

// groupOwner returns the container ID whose Pod owns this container's network
// namespace. For an owner it is the container itself.
func (c ContainerRecord) groupOwner() string {
	if c.PodGroupOwnerID != "" {
		return c.PodGroupOwnerID
	}
	return c.ID
}

type ContainerState struct {
	Status     string       `json:"Status"`
	Running    bool         `json:"Running"`
	Paused     bool         `json:"Paused"`
	Restarting bool         `json:"Restarting"`
	OOMKilled  bool         `json:"OOMKilled"`
	Dead       bool         `json:"Dead"`
	Pid        int          `json:"Pid"`
	ExitCode   int32        `json:"ExitCode"`
	Error      string       `json:"Error"`
	StartedAt  string       `json:"StartedAt"`
	FinishedAt string       `json:"FinishedAt"`
	Health     *HealthState `json:"Health,omitempty"`
}

type HealthState struct {
	Status        string      `json:"Status"`
	FailingStreak int         `json:"FailingStreak"`
	Log           []HealthLog `json:"Log"`
}

type HealthLog struct {
	Start    string `json:"Start"`
	End      string `json:"End"`
	ExitCode int    `json:"ExitCode"`
	Output   string `json:"Output"`
}

type ImageRecord struct {
	ID           string            `json:"ID"`
	Ref          string            `json:"Ref"`
	DigestRef    string            `json:"DigestRef"`
	BuilderRef   string            `json:"BuilderRef,omitempty"`
	RepoTags     []string          `json:"RepoTags"`
	RepoDigests  []string          `json:"RepoDigests"`
	Created      time.Time         `json:"Created"`
	Size         int64             `json:"Size"`
	LayerSizes   []int64           `json:"LayerSizes,omitempty"`
	Architecture string            `json:"Architecture"`
	Variant      string            `json:"Variant,omitempty"`
	OS           string            `json:"OS"`
	Config       json.RawMessage   `json:"Config,omitempty"`
	Labels       map[string]string `json:"Labels,omitempty"`
	PullSecret   string            `json:"PullSecret,omitempty"`
}

type VolumeRecord struct {
	Name       string            `json:"Name"`
	CreatedAt  time.Time         `json:"CreatedAt"`
	Driver     string            `json:"Driver"`
	Mountpoint string            `json:"Mountpoint"`
	Labels     map[string]string `json:"Labels,omitempty"`
	Options    map[string]string `json:"Options,omitempty"`
	PVCName    string            `json:"PVCName"`
}

type NetworkRecord struct {
	ID         string            `json:"ID"`
	Name       string            `json:"Name"`
	Created    time.Time         `json:"Created"`
	Driver     string            `json:"Driver"`
	Scope      string            `json:"Scope"`
	Internal   bool              `json:"Internal"`
	Attachable bool              `json:"Attachable"`
	Labels     map[string]string `json:"Labels,omitempty"`
	DNSName    string            `json:"DNSName,omitempty"`
	DNSAddress string            `json:"DNSAddress,omitempty"`
}

type ExecRecord struct {
	ID            string            `json:"ID"`
	ContainerID   string            `json:"ContainerID"`
	ContainerName string            `json:"ContainerName,omitempty"`
	Image         string            `json:"Image,omitempty"`
	Labels        map[string]string `json:"Labels,omitempty"`
	Created       time.Time         `json:"Created"`
	Cmd           []string          `json:"Cmd"`
	Env           []string          `json:"Env,omitempty"`
	WorkingDir    string            `json:"WorkingDir,omitempty"`
	User          string            `json:"User,omitempty"`
	Tty           bool              `json:"Tty"`
	AttachStdin   bool              `json:"AttachStdin"`
	AttachStdout  bool              `json:"AttachStdout"`
	AttachStderr  bool              `json:"AttachStderr"`
	Running       bool              `json:"Running"`
	ExitCode      *int              `json:"ExitCode,omitempty"`
}

type Event struct {
	Type     string     `json:"Type"`
	Action   string     `json:"Action"`
	Actor    EventActor `json:"Actor"`
	Scope    string     `json:"scope"`
	Time     int64      `json:"time"`
	TimeNano int64      `json:"timeNano"`
	Status   string     `json:"status,omitempty"`
	ID       string     `json:"id,omitempty"`
	From     string     `json:"from,omitempty"`
}

type EventActor struct {
	ID         string            `json:"ID"`
	Attributes map[string]string `json:"Attributes"`
}

type LogOptions struct {
	Follow     bool
	Timestamps bool
	Tail       int64
	Since      time.Time
	Until      time.Time
}

type AttachRequest struct {
	Namespace string
	Pod       string
	PodUID    types.UID
	Container string
	Stdin     bool
	Stdout    bool
	Stderr    bool
	Tty       bool
	In        io.Reader
	Out       io.Writer
	Err       io.Writer
	Resize    <-chan TerminalSize
}

type ExecRequest struct {
	Namespace  string
	Pod        string
	PodUID     types.UID
	Container  string
	Command    []string
	Env        []string
	WorkingDir string
	Tty        bool
	Stdin      io.Reader
	Stdout     io.Writer
	Stderr     io.Writer
	Resize     <-chan TerminalSize
}

// TerminalSize is a TTY resize request forwarded to the Kubernetes attach or
// exec stream. It mirrors remotecommand.TerminalSize without leaking the
// client-go type into the engine's request structure.
type TerminalSize struct {
	Width  uint16
	Height uint16
}

type Runtime interface {
	Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error)
	Attach(context.Context, AttachRequest) error
	Exec(context.Context, ExecRequest) (int, error)
}

type Publisher interface {
	Close() error
	// HostPort is the effective host port reserved by the publisher. It is
	// distinct from the user-requested HostConfig.PortBindings entry, which
	// may request an ephemeral allocation with an empty HostPort.
	HostPort() int
}

type PortForwarder interface {
	Publish(context.Context, string, types.UID, string, int, int) (Publisher, error)
}

type RegistryAuth struct {
	Username      string `json:"username,omitempty"`
	Password      string `json:"password,omitempty"`
	Auth          string `json:"auth,omitempty"`
	Email         string `json:"email,omitempty"`
	ServerAddress string `json:"serveraddress,omitempty"`
	IdentityToken string `json:"identitytoken,omitempty"`
	RegistryToken string `json:"registrytoken,omitempty"`
}

type ImageBackend interface {
	// Pull resolves reference for the requested platform. A zero platform
	// means the daemon's runtime platform.
	Pull(context.Context, string, *RegistryAuth, Platform) (ImageRecord, error)
	Load(context.Context, io.Reader) ([]ImageRecord, error)
}

type DNSEntry struct {
	IP    string
	Names []string
}

type DNSZone struct {
	slotName   string
	ID         string
	NetworkIDs []string
}

type NetworkDNS interface {
	Ensure(context.Context, DNSZone) (string, error)
	Sync(context.Context, DNSZone, []DNSEntry) error
	Remove(context.Context, DNSZone) error
}

type PullProgress struct {
	Stream         string `json:"stream,omitempty"`
	Status         string `json:"status,omitempty"`
	Progress       string `json:"progress,omitempty"`
	ProgressDetail object `json:"progressDetail,omitempty"`
	ID             string `json:"id,omitempty"`
	Error          string `json:"error,omitempty"`
}
