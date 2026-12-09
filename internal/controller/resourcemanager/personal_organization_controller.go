// SPDX-License-Identifier: AGPL-3.0-only

package resourcemanager

import (
	"context"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	resourcemanagerv1alpha1 "go.miloapis.com/milo/pkg/apis/resourcemanager/v1alpha1"
)

const (
	personalOrgNamePrefix     = "personal-org-"
	personalProjectNamePrefix = "personal-project-"
	membershipNamePrefix      = "membership-"
	organizationNamespacePfx  = "organization-"

	// labelUserName links every bootstrapped resource back to the User name
	// that requested it. It is used by the best-effort sweep that reclaims
	// resources when a User object has already been hard-deleted.
	labelUserName = "personal-org.datum.net/user-name"

	// notApprovedRequeueAfter is the safety-net polling interval while the
	// user has not been approved yet. Approval transitions also deliver a
	// watch event for the User, so this requeue only covers a missed event.
	notApprovedRequeueAfter = 5 * time.Second

	// ensureMaxAttempts bounds the number of read-mutate-write retries used
	// to resolve an optimistic-concurrency conflict or a create race inside a
	// single reconciliation.
	ensureMaxAttempts = 5

	// userLockShards stripes the per-user reconciliation locks so that
	// reconciles for different users do not contend on a single mutex while
	// reconciles for the same user are fully serialized.
	userLockShards = 32
)

// defaultControllerScheme is used only when a controller is constructed
// without an explicit Scheme (for example in lightweight unit tests). The
// production manager always supplies its scheme.
var defaultControllerScheme = func() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = iamv1alpha1.AddToScheme(s)
	_ = resourcemanagerv1alpha1.AddToScheme(s)
	return s
}()

// PersonalOrganizationControllerConfig configures the personal organization
// provisioning chain.
type PersonalOrganizationControllerConfig struct {
	// The name of the role to use when assigning owner permissions to the user
	// this organization is being created for. This role should be used to grant
	// the default set of permissions that should be granted to the user the
	// personal organization is being created.
	RoleName string `json:"roleName"`

	// The namespace the owner role exists in that will be assigned to the user
	// the organization is being created for.
	RoleNamespace string `json:"roleNamespace"`
}

// PersonalOrganizationController reconciles a User object and converges the
// user's personal organization, owner membership and default project to the
// desired state.
//
// The reconciliation is designed to be repeatedly and concurrently invoked:
// all resource names are deterministic per user, every write is a
// read-converge-write with conflict/AlreadyExists resolution, and a per-user
// lock serializes the chain inside the process.
type PersonalOrganizationController struct {
	Client client.Client

	Config PersonalOrganizationControllerConfig

	// The scheme is used to set controller/owner references on the personal
	// organization, membership and project.
	Scheme *runtime.Scheme

	// RestConfig is used to create an impersonated client for project creation
	// so the project admission webhook observes the registering user's identity
	// and parent context. When nil (or without a host) the controller's own
	// client is used for project creation, which is sufficient for in-memory and
	// fake API tests.
	RestConfig *rest.Config

	// userLocks serializes concurrent reconciliations of the same user. The
	// zero value is ready to use; do not copy the controller after use.
	userLocks stripedKeyLocks
}

// stripedKeyLocks provides a fixed-size set of mutexes striped by key hash.
type stripedKeyLocks struct {
	shards [userLockShards]sync.Mutex
}

// lock acquires the shard lock for key and returns its unlock function.
func (l *stripedKeyLocks) lock(key string) func() {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(key))
	mu := &l.shards[int(hasher.Sum32())%userLockShards]
	mu.Lock()
	return mu.Unlock
}

// +kubebuilder:rbac:groups=iam.miloapis.com,resources=users,verbs=get;list;watch
// +kubebuilder:rbac:groups=resourcemanager.miloapis.com,resources=organizations,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=resourcemanager.miloapis.com,resources=organizationmemberships,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=resourcemanager.miloapis.com,resources=projects,verbs=get;list;watch;create;update;patch;delete

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.4/pkg/reconcile
func (r *PersonalOrganizationController) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)

	// Serialize the full provisioning chain for this user so two concurrent
	// reconciliations can never interleave their read-modify-write cycles.
	unlock := r.userLocks.lock(req.String())
	defer unlock()

	user := &iamv1alpha1.User{}
	if err := r.Client.Get(ctx, req.NamespacedName, user); err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("User not found, sweeping leftover personal organization resources", "user", req.Name)
			r.sweepUserResourcesByLabel(ctx, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to get user %q: %w", req.NamespacedName, err)
	}

	orgName := PersonalOrganizationName(user)
	orgNamespace := PersonalOrganizationNamespace(orgName)
	membershipName := PersonalMembershipName(user.Name)
	projectName := PersonalProjectName(user)

	// Deletion is an explicit lifecycle axis: reclaim the bootstrapped chain.
	// Owner references also make the API server's garbage collector perform
	// the same cascade when this controller has no delete RBAC.
	if !user.DeletionTimestamp.IsZero() {
		logger.Info("User is being deleted, reclaiming personal organization resources",
			"user", user.Name, "organization", orgName)
		if err := r.reclaimResourcesForDeletingUser(ctx, user.Name, orgName, orgNamespace, membershipName, projectName); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to reclaim personal organization resources for user %q: %w", user.Name, err)
		}
		return ctrl.Result{}, nil
	}

	// 1. Personal organization, owned by the User.
	org := &resourcemanagerv1alpha1.Organization{
		ObjectMeta: metav1.ObjectMeta{Name: orgName},
	}
	if err := r.ensureObject(ctx, org, func() error {
		applyOrganizationDesired(user, org)
		if err := controllerutil.SetControllerReference(user, org, r.scheme()); err != nil {
			return fmt.Errorf("set user controller reference on organization: %w", err)
		}
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile personal organization for user %q: %w", user.Name, err)
	}

	// 2. Owner membership in the organization namespace, owned by the User and
	//    carrying exactly the configured role name/namespace.
	membership := &resourcemanagerv1alpha1.OrganizationMembership{
		ObjectMeta: metav1.ObjectMeta{
			Name:      membershipName,
			Namespace: orgNamespace,
		},
	}
	if err := r.ensureObject(ctx, membership, func() error {
		applyMembershipDesired(user, org, membership, r.Config)
		if err := controllerutil.SetControllerReference(user, membership, r.scheme()); err != nil {
			return fmt.Errorf("set user controller reference on membership: %w", err)
		}
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile personal organization membership for user %q: %w", user.Name, err)
	}

	// 3. The default project is only provisioned after the user is approved.
	//    Organization and membership are already ready for pending/rejected
	//    users. The User watch event (plus the short requeue below) makes the
	//    project appear within seconds of approval.
	if user.Status.PlatformAccess != iamv1alpha1.PlatformAccessStateApproved {
		logger.Info("User platform access is not approved, skipping default personal project",
			"user", user.Name, "platformAccess", user.Status.PlatformAccess)
		return ctrl.Result{RequeueAfter: notApprovedRequeueAfter}, nil
	}

	if err := r.ensureDefaultProject(ctx, user, org, projectName); err != nil {
		// Returning the error makes controller-runtime requeue with backoff;
		// the next reconciliation re-checks existence and retries creation,
		// so a conflict or transient failure never leaves the chain stuck.
		return ctrl.Result{}, fmt.Errorf("reconcile default personal project for user %q: %w", user.Name, err)
	}

	logger.Info("Personal organization provisioning reconciled",
		"user", user.Name,
		"organization", orgName,
		"membership", membershipName,
		"project", projectName)

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *PersonalOrganizationController) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&iamv1alpha1.User{}).
		Named("personal-organization").
		Complete(r)
}

// PersonalOrganizationName returns the stable cluster-scoped name of the
// personal organization for a user. The name is derived from the user UID
// (falling back to the user name when no UID is assigned), so it is identical
// across repeated, concurrent and post-restart reconciliations.
func PersonalOrganizationName(user *iamv1alpha1.User) string {
	return personalOrgNamePrefix + hashPersonalOrgName(personalNameKey(user))
}

// PersonalProjectName returns the stable cluster-scoped name of the user's
// default personal project. It uses the same stable key as the organization.
func PersonalProjectName(user *iamv1alpha1.User) string {
	return personalProjectNamePrefix + hashPersonalOrgName(personalNameKey(user))
}

// PersonalOrganizationNamespace returns the namespace that holds
// organization-scoped resources (such as the membership) for the given org.
func PersonalOrganizationNamespace(orgName string) string {
	return organizationNamespacePfx + orgName
}

// PersonalMembershipName returns the stable name of the user's owner
// membership in their personal organization.
func PersonalMembershipName(userName string) string {
	return membershipNamePrefix + userName
}

func personalNameKey(user *iamv1alpha1.User) string {
	if user == nil {
		return ""
	}
	if user.UID != "" {
		return string(user.UID)
	}
	return user.Name
}

func (r *PersonalOrganizationController) scheme() *runtime.Scheme {
	if r.Scheme != nil {
		return r.Scheme
	}
	return defaultControllerScheme
}

// ensureObject converges obj to the state produced by mutate. It creates the
// object when absent and updates it when the persisted state differs from the
// desired state. Optimistic-concurrency conflicts and create-race
// AlreadyExists responses are resolved by re-reading the object and applying
// the desired mutation again. When the persisted object already equals the
// desired state no write is issued, which keeps repeated reconciliations
// idempotent and cheap.
func (r *PersonalOrganizationController) ensureObject(ctx context.Context, obj client.Object, mutate func() error) error {
	key := client.ObjectKeyFromObject(obj)
	var lastErr error

	for attempt := 0; attempt < ensureMaxAttempts; attempt++ {
		err := r.Client.Get(ctx, key, obj)
		if err == nil {
			existing := obj.DeepCopyObject()
			if err := mutate(); err != nil {
				return err
			}
			if equality.Semantic.DeepEqual(existing, obj) {
				return nil
			}

			if updateErr := r.Client.Update(ctx, obj); updateErr == nil {
				return nil
			} else {
				lastErr = updateErr
				if apierrors.IsConflict(updateErr) {
					// Someone else updated the object first; reload and retry.
					continue
				}
				return fmt.Errorf("update %s %s: %w", objectTypeName(obj), key, updateErr)
			}
		}

		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s %s: %w", objectTypeName(obj), key, err)
		}

		if err := mutate(); err != nil {
			return err
		}

		if createErr := r.Client.Create(ctx, obj); createErr == nil {
			return nil
		} else {
			lastErr = createErr
			if apierrors.IsAlreadyExists(createErr) {
				// A concurrent reconciler (or a previous run) persisted the
				// object first; reload it and converge to the desired state.
				continue
			}
			return fmt.Errorf("create %s %s: %w", objectTypeName(obj), key, createErr)
		}
	}

	return fmt.Errorf("ensure %s %s did not converge after %d attempts: %w",
		objectTypeName(obj), key, ensureMaxAttempts, lastErr)
}

// ensureDefaultProject creates the stable default project only when it does
// not already exist. Existence is checked with the controller's cluster-scoped
// client because the impersonated user only has organization-scoped rights.
// Creation uses the impersonated user client (when a REST config is available)
// so the project admission webhook sees the registering identity and parent
// context.
func (r *PersonalOrganizationController) ensureDefaultProject(
	ctx context.Context,
	user *iamv1alpha1.User,
	org *resourcemanagerv1alpha1.Organization,
	projectName string,
) error {
	logger := logf.FromContext(ctx)

	existingProject := &resourcemanagerv1alpha1.Project{}
	if err := r.Client.Get(ctx, client.ObjectKey{Name: projectName}, existingProject); err == nil {
		// The project already exists (previous run, restart or concurrent
		// creator); never create it again.
		return nil
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("check for existing personal project %q: %w", projectName, err)
	}

	project := &resourcemanagerv1alpha1.Project{
		ObjectMeta: metav1.ObjectMeta{
			Name: projectName,
			Labels: map[string]string{
				labelUserName: user.Name,
				resourcemanagerv1alpha1.OrganizationNameLabel: org.Name,
			},
		},
		Spec: resourcemanagerv1alpha1.ProjectSpec{
			// Required by the project validation webhook; the webhook derives
			// the same value from the impersonated parent context.
			OwnerRef: resourcemanagerv1alpha1.OwnerReference{
				Kind: "Organization",
				Name: org.Name,
			},
		},
	}
	metav1.SetMetaDataAnnotation(&project.ObjectMeta, "kubernetes.io/display-name", "Personal Project")
	metav1.SetMetaDataAnnotation(&project.ObjectMeta, "kubernetes.io/description",
		fmt.Sprintf("%s %s's Personal Project", user.Spec.GivenName, user.Spec.FamilyName))

	// Mirror the owner reference the project admission webhook persists so
	// garbage collection can reclaim the project with its organization.
	if err := controllerutil.SetOwnerReference(org, project, r.scheme()); err != nil {
		return fmt.Errorf("set organization owner reference on project: %w", err)
	}

	projectClient, err := r.projectCreationClient(user, org)
	if err != nil {
		return err
	}

	logger.Info("Creating personal project", "organization", org.Name, "project", projectName)
	if err := projectClient.Create(ctx, project); err != nil {
		if apierrors.IsAlreadyExists(err) {
			// A concurrent creator won the race. Confirm visibility through
			// the cluster client; if the project is not readable yet (cache
			// lag or a conflict injected without persisting), return the error
			// so the next reconciliation completes the convergence.
			if r.projectIsVisible(ctx, projectName) {
				logger.Info("Personal project already exists (concurrent creation), skipping", "project", projectName)
				return nil
			}
			return fmt.Errorf("create personal project %q: AlreadyExists but project is not readable: %w", projectName, err)
		}
		logger.Error(err, "Failed to create personal project; reconciliation will retry", "project", projectName)
		return fmt.Errorf("create personal project %q: %w", projectName, err)
	}

	logger.Info("Created personal project", "organization", org.Name, "project", projectName)
	return nil
}

// projectIsVisible performs a few short reads to bridge cache/propagation lag
// after an AlreadyExists create response.
func (r *PersonalOrganizationController) projectIsVisible(ctx context.Context, projectName string) bool {
	for attempt := 0; attempt < 3; attempt++ {
		project := &resourcemanagerv1alpha1.Project{}
		err := r.Client.Get(ctx, client.ObjectKey{Name: projectName}, project)
		if err == nil {
			return true
		}
		if !apierrors.IsNotFound(err) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(20 * time.Millisecond):
		}
	}
	return false
}

// projectCreationClient returns the client used to create the project. In the
// real deployment it is an impersonated client carrying the registering user's
// identity and the organization parent context required by the project
// webhook. When no REST config is configured (in-memory/fake-client tests)
// the controller's own client is used.
func (r *PersonalOrganizationController) projectCreationClient(
	user *iamv1alpha1.User,
	org *resourcemanagerv1alpha1.Organization,
) (client.Client, error) {
	if r.RestConfig == nil || r.RestConfig.Host == "" {
		return r.Client, nil
	}

	impersonatedConfig := rest.CopyConfig(r.RestConfig)
	impersonatedConfig.Impersonate = rest.ImpersonationConfig{
		UserName: user.Spec.Email,
		UID:      user.Name,
		Groups:   []string{"system:authenticated"},
		Extra: map[string][]string{
			iamv1alpha1.ParentNameExtraKey:     {org.Name},
			iamv1alpha1.ParentKindExtraKey:     {"Organization"},
			iamv1alpha1.ParentAPIGroupExtraKey: {resourcemanagerv1alpha1.GroupVersion.Group},
		},
	}

	impersonatedClient, err := client.New(impersonatedConfig, client.Options{Scheme: r.scheme()})
	if err != nil {
		return nil, fmt.Errorf("failed to create impersonated client: %w", err)
	}
	return impersonatedClient, nil
}

// reclaimResourcesForDeletingUser explicitly removes the membership, project
// and organization belonging to a user whose deletion has started. NotFound is
// treated as success and authorization failures are logged: the owner
// references installed at creation let the Kubernetes garbage collector
// perform the same reclamation using its own privileges.
func (r *PersonalOrganizationController) reclaimResourcesForDeletingUser(
	ctx context.Context,
	userName, orgName, orgNamespace, membershipName, projectName string,
) error {
	logger := logf.FromContext(ctx)

	targets := []client.Object{
		&resourcemanagerv1alpha1.OrganizationMembership{
			ObjectMeta: metav1.ObjectMeta{Name: membershipName, Namespace: orgNamespace},
		},
		&resourcemanagerv1alpha1.Project{
			ObjectMeta: metav1.ObjectMeta{Name: projectName},
		},
		&resourcemanagerv1alpha1.Organization{
			ObjectMeta: metav1.ObjectMeta{Name: orgName},
		},
	}

	for _, target := range targets {
		if err := r.deleteIfExists(ctx, target); err != nil {
			return err
		}
	}

	logger.Info("Reclaimed personal organization resources for deleted user",
		"user", userName, "organization", orgName, "membership", membershipName, "project", projectName)
	return nil
}

// sweepUserResourcesByLabel best-effort removes bootstrapped resources still
// carrying the user-name label after the User object itself is gone. It is
// the recovery path for stores that do not implement owner-reference garbage
// collection; all errors are logged and never fail the reconciliation.
func (r *PersonalOrganizationController) sweepUserResourcesByLabel(ctx context.Context, userName string) {
	logger := logf.FromContext(ctx)
	selector := client.MatchingLabels{labelUserName: userName}

	orgList := &resourcemanagerv1alpha1.OrganizationList{}
	if err := r.Client.List(ctx, orgList, selector); err != nil {
		logger.Error(err, "Label sweep: failed to list personal organizations")
	} else {
		for i := range orgList.Items {
			org := orgList.Items[i]
			if err := r.deleteIfExists(ctx, &org); err != nil {
				logger.Error(err, "Label sweep: failed to delete organization", "organization", org.Name)
			}
		}
	}

	membershipList := &resourcemanagerv1alpha1.OrganizationMembershipList{}
	if err := r.Client.List(ctx, membershipList, selector); err != nil {
		logger.Error(err, "Label sweep: failed to list organization memberships")
	} else {
		for i := range membershipList.Items {
			membership := membershipList.Items[i]
			if err := r.deleteIfExists(ctx, &membership); err != nil {
				logger.Error(err, "Label sweep: failed to delete membership",
					"membership", membership.Name, "namespace", membership.Namespace)
			}
		}
	}

	projectList := &resourcemanagerv1alpha1.ProjectList{}
	if err := r.Client.List(ctx, projectList, selector); err != nil {
		logger.Error(err, "Label sweep: failed to list personal projects")
	} else {
		for i := range projectList.Items {
			project := projectList.Items[i]
			if err := r.deleteIfExists(ctx, &project); err != nil {
				logger.Error(err, "Label sweep: failed to delete project", "project", project.Name)
			}
		}
	}
}

// deleteIfExists deletes obj, treating a missing object as already reclaimed
// and authorization errors as non-fatal (owner-reference GC is the fallback).
func (r *PersonalOrganizationController) deleteIfExists(ctx context.Context, obj client.Object) error {
	logger := logf.FromContext(ctx)
	err := r.Client.Delete(ctx, obj)
	switch {
	case err == nil || apierrors.IsNotFound(err):
		return nil
	case apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err):
		logger.Error(err, "Delete not permitted; relying on owner-reference garbage collection",
			"resource", objectTypeName(obj), "name", client.ObjectKeyFromObject(obj))
		return nil
	default:
		return fmt.Errorf("delete %s %s: %w", objectTypeName(obj), client.ObjectKeyFromObject(obj), err)
	}
}

func applyOrganizationDesired(user *iamv1alpha1.User, org *resourcemanagerv1alpha1.Organization) {
	displayName := personalDisplayName(user)
	metav1.SetMetaDataAnnotation(&org.ObjectMeta, "kubernetes.io/display-name", displayName)
	metav1.SetMetaDataAnnotation(&org.ObjectMeta, "kubernetes.io/description", displayName)
	if org.Labels == nil {
		org.Labels = map[string]string{}
	}
	org.Labels[labelUserName] = user.Name
	org.Spec.Type = string(resourcemanagerv1alpha1.OrganizationTypePersonal) //nolint:staticcheck // legacy type field is required in this mode
}

func applyMembershipDesired(
	user *iamv1alpha1.User,
	org *resourcemanagerv1alpha1.Organization,
	membership *resourcemanagerv1alpha1.OrganizationMembership,
	config PersonalOrganizationControllerConfig,
) {
	if membership.Labels == nil {
		membership.Labels = map[string]string{}
	}
	membership.Labels[labelUserName] = user.Name
	// Always write the complete desired spec, including exactly the
	// configured role name and namespace. This is the guarantee that a
	// concurrent or restarted reconciliation can never persist an empty
	// role list.
	membership.Spec = resourcemanagerv1alpha1.OrganizationMembershipSpec{
		OrganizationRef: resourcemanagerv1alpha1.OrganizationReference{
			Name: org.Name,
		},
		UserRef: resourcemanagerv1alpha1.MemberReference{
			Name: user.Name,
		},
		Roles: []resourcemanagerv1alpha1.RoleReference{
			{
				Name:      config.RoleName,
				Namespace: config.RoleNamespace,
			},
		},
	}
}

func personalDisplayName(user *iamv1alpha1.User) string {
	return fmt.Sprintf("%s %s's Personal Org", user.Spec.GivenName, user.Spec.FamilyName)
}

func objectTypeName(obj client.Object) string {
	if gvk := obj.GetObjectKind().GroupVersionKind(); gvk.Kind != "" {
		return gvk.Kind
	}
	return fmt.Sprintf("%T", obj)
}

// hashPersonalOrgName returns a stable 8-character hex identifier for a user
// key. The FNV-1a 32-bit hash is deterministic and collision-resistant enough
// for the personal-resource name namespace; the name is never used as a
// security boundary.
func hashPersonalOrgName(name string) string {
	hasher := fnv.New32a()
	//revive:disable-next-line:unhandled-error a
	_, _ = hasher.Write([]byte(name))

	return hex.EncodeToString(hasher.Sum(nil))
}
