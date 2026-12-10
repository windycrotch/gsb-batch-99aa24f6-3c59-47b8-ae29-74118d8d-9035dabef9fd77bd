package ipam

import (
	"context"
	"sync"
)

type namespaceContextKey struct{}

const (
	defaultNamespace = "root"
)

// Ipamer can be used to do IPAM stuff.
type Ipamer interface {
	// NewPrefix creates a new Prefix from a string notation.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	NewPrefix(ctx context.Context, cidr string) (*Prefix, error)
	// DeletePrefix delete a Prefix from a string notation.
	// If the Prefix is not found an NotFoundError is returned.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	DeletePrefix(ctx context.Context, cidr string) (*Prefix, error)
	// AcquireChildPrefix will return a Prefix with a smaller length from the given Prefix.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	AcquireChildPrefix(ctx context.Context, parentCidr string, length uint8) (*Prefix, error)
	// AcquireSpecificChildPrefix will return a Prefix with a smaller length from the given Prefix.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	AcquireSpecificChildPrefix(ctx context.Context, parentCidr, childCidr string) (*Prefix, error)
	// ReleaseChildPrefix will mark this child Prefix as available again.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	ReleaseChildPrefix(ctx context.Context, child *Prefix) error
	// PrefixFrom will return a known Prefix.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	// If the IP is not found an NotFoundError is returned, otherwise the underlying error
	PrefixFrom(ctx context.Context, cidr string) (*Prefix, error)
	// AcquireSpecificIP will acquire given IP and mark this IP as used, if already in use, return nil.
	// If specificIP is empty, the next free IP is returned.
	// If there is no free IP an NoIPAvailableError is returned.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	AcquireSpecificIP(ctx context.Context, prefixCidr, specificIP string) (*IP, error)
	// AcquireIP will return the next unused IP from this Prefix.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	AcquireIP(ctx context.Context, prefixCidr string) (*IP, error)
	// ReleaseIP will release the given IP for later usage and returns the updated Prefix.
	// If the IP is not found an NotFoundError is returned.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	ReleaseIP(ctx context.Context, ip *IP) (*Prefix, error)
	// ListIPs lists all allocated IPs of the given prefix
	ListIPs(ctx context.Context, prefixCidr string) ([]*IP, error)
	// ReleaseIPFromPrefix will release the given IP for later usage.
	// If the Prefix or the IP is not found an NotFoundError is returned.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	ReleaseIPFromPrefix(ctx context.Context, prefixCidr, ip string) error
	// Dump all stored prefixes as json formatted string
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	Dump(ctx context.Context) (string, error)
	// Load a previously created json formatted dump, deletes all prefixes before loading.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	Load(ctx context.Context, dump string) error
	// ReadAllPrefixCidrs retrieves all existing Prefix CIDRs from the underlying storage.
	// This operation is scoped to the root namespace unless a different namespace is provided in the context.
	ReadAllPrefixCidrs(ctx context.Context) ([]string, error)
	// CreateNamespace creates a namespace with the given name.
	// Any namespace provided in the context is ignored for this operation.
	// It is idempotent, so attempts to create a namespace which already exists will not return an error.
	CreateNamespace(ctx context.Context, namespace string) error
	// ListNamespaces returns a list of all namespaces.
	// Any namespace provided in the context is ignored for this operation.
	ListNamespaces(ctx context.Context) ([]string, error)
	// DeleteNamespaces deletes the namespace with the given name.
	// Any namespace provided in the context is ignored for this operation.
	// It not idempotent, so attempts to delete a namespace which does not exist will return an error.
	DeleteNamespace(ctx context.Context, namespace string) error
}

type ipamer struct {
	// gate coordinates namespace lifecycle. Pure reads take the shared
	// guard; state-changing operations take the exclusive guard (which also
	// serializes their read-modify-write sequences); DeleteNamespace takes
	// the same exclusive guard and flips the deleted tombstone on commit.
	// This makes delete and allocation atomic with respect to each other.
	gateOnce sync.Once
	gate     *namespaceGate
	storage  Storage
}

// New returns a Ipamer with in memory storage for networks, prefixes and ips.
func New(ctx context.Context) Ipamer {
	storage := NewMemory(ctx)
	return newIpamer(storage)
}

// NewWithStorage allows you to create a Ipamer instance with your Storage implementation.
// The Storage interface must be implemented.
func NewWithStorage(storage Storage) Ipamer {
	return newIpamer(storage)
}

// newIpamer builds an ipamer with its namespace lifecycle gate. It also keeps
// working for struct literals such as &ipamer{storage: s}: the gate is
// lazily initialized on first use.
func newIpamer(storage Storage) *ipamer {
	return &ipamer{
		gate:    newNamespaceGate(),
		storage: storage,
	}
}

// namespaceGate returns the lifecycle gate, initializing it once for ipamer
// values constructed as plain struct literals.
func (i *ipamer) namespaceGate() *namespaceGate {
	i.gateOnce.Do(func() {
		if i.gate == nil {
			i.gate = newNamespaceGate()
		}
	})
	return i.gate
}

// namespaceReadGuard acquires the shared lifecycle guard for the namespace
// derived from ctx and returns its release function. A deleted namespace is
// rejected with ErrNamespaceDoesNotExist.
func (i *ipamer) namespaceReadGuard(ctx context.Context) (func(), error) {
	namespace := namespaceFromContext(ctx)
	return i.namespaceGate().beginRead(namespace)
}

// namespaceReadGuardFor acquires the shared lifecycle guard for an explicit
// namespace name (pure reads).
func (i *ipamer) namespaceReadGuardFor(namespace string) (func(), error) {
	return i.namespaceGate().beginRead(namespace)
}

// namespaceExclusiveGuardFor acquires the exclusive lifecycle guard for an
// explicit namespace name. State-changing operations use it so their
// read-modify-write sequence is serialized against each other and against
// deletion; a deleted namespace is rejected.
func (i *ipamer) namespaceExclusiveGuardFor(namespace string) (func(), error) {
	return i.namespaceGate().beginExclusive(namespace)
}

// namespaceWriteGuard acquires the exclusive lifecycle guard for lifecycle
// operations that must not be rejected by an existing tombstone: creation
// (which clears the tombstone afterwards) and deletion (which sets it after
// the storage commit).
func (i *ipamer) namespaceWriteGuard(namespace string) (*namespaceGuard, func()) {
	return i.namespaceGate().beginDelete(namespace)
}

func NewContextWithNamespace(ctx context.Context, namespace string) context.Context {
	return context.WithValue(ctx, namespaceContextKey{}, namespace)
}
