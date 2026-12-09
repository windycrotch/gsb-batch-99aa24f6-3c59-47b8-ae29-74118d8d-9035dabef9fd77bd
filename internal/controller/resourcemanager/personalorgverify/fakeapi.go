// SPDX-License-Identifier: AGPL-3.0-only

// Package personalorgverify provides a local, dependency-free fake Kubernetes
// API service plus acceptance and stress tests for the personal organization
// provisioning controller.
//
// The fake speaks the small slice of the Kubernetes REST API used by the
// PersonalOrganizationController (users, organizations,
// organizationmemberships and projects), including discovery endpoints so a
// real sigs.k8s.io/controller-runtime client can talk to it over HTTP. It
// keeps an in-memory store with resource versions, UIDs, label selectors,
// scripted failure injection, request counters and optional owner-reference
// cascade deletion (a lightweight garbage collector).
package personalorgverify

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Resource describes one API resource the fake serves.
type Resource struct {
	Group      string
	Version    string
	Plural     string
	Kind       string
	ListKind   string
	Namespaced bool
}

// Resources is the set of CRDs exercised by the personal organization chain.
var Resources = []Resource{
	{Group: "iam.miloapis.com", Version: "v1alpha1", Plural: "users", Kind: "User", ListKind: "UserList"},
	{Group: "resourcemanager.miloapis.com", Version: "v1alpha1", Plural: "organizations", Kind: "Organization", ListKind: "OrganizationList"},
	{Group: "resourcemanager.miloapis.com", Version: "v1alpha1", Plural: "organizationmemberships", Kind: "OrganizationMembership", ListKind: "OrganizationMembershipList", Namespaced: true},
	{Group: "resourcemanager.miloapis.com", Version: "v1alpha1", Plural: "projects", Kind: "Project", ListKind: "ProjectList"},
}

func resourceByPlural(plural string) (Resource, bool) {
	for _, r := range Resources {
		if r.Plural == plural {
			return r, true
		}
	}
	return Resource{}, false
}

// FailRule instructs the fake to fail the next Remaining mutating requests of
// a resource with the given Kubernetes status.
type FailRule struct {
	Remaining  int
	StatusCode int
	Reason     metav1.StatusReason
	Message    string
}

// RequestCounters counts observed requests per resource.
type RequestCounters struct {
	Creates int64
	Updates int64
	Gets    int64
	Deletes int64
	Lists   int64
}

type storedObject map[string]any

type resourceStore struct {
	mu    sync.RWMutex
	items map[string]storedObject // key: namespace + "/" + name ("" namespace -> "/name")
}

func newResourceStore() *resourceStore {
	return &resourceStore{items: map[string]storedObject{}}
}

func itemKey(namespace, name string) string {
	return namespace + "/" + name
}

// FakeAPI is the fake Kubernetes API service.
type FakeAPI struct {
	t      *testing.T
	server *httptest.Server
	URL    string

	stores map[string]*resourceStore // plural -> store

	rvCounter  atomic.Int64
	uidCounter atomic.Int64

	countersMu sync.Mutex
	counters   map[string]*RequestCounters

	failMu     sync.Mutex
	failCreate map[string][]*FailRule

	// cascadeDeletion emulates Kubernetes garbage collection: deleting an
	// object also removes every stored object whose ownerReferences point at
	// it (transitively).
	cascadeDeletion atomic.Bool

	// LastImpersonation captures impersonation headers seen on project
	// creation requests.
	impMu             sync.Mutex
	LastImpersonation ImpersonationHeaders
}

// ImpersonationHeaders records the impersonation identity of a request.
type ImpersonationHeaders struct {
	User  string
	UID   string
	Group []string
	Extra map[string][]string
}

// NewFakeAPI starts the fake API server. The server is stopped automatically
// when the test completes.
func NewFakeAPI(t *testing.T) *FakeAPI {
	t.Helper()
	a := &FakeAPI{
		t:          t,
		stores:     map[string]*resourceStore{},
		counters:   map[string]*RequestCounters{},
		failCreate: map[string][]*FailRule{},
	}
	for _, r := range Resources {
		a.stores[r.Plural] = newResourceStore()
		a.counters[r.Plural] = &RequestCounters{}
	}
	a.cascadeDeletion.Store(true)

	a.server = httptest.NewServer(http.HandlerFunc(a.handle))
	a.URL = a.server.URL
	t.Cleanup(a.server.Close)
	return a
}

// SetCascadeDeletion toggles owner-reference cascade deletion.
func (a *FakeAPI) SetCascadeDeletion(on bool) {
	a.cascadeDeletion.Store(on)
}

// InjectCreateFailure queues failure responses for the next times create
// requests for plural are received.
func (a *FakeAPI) InjectCreateFailure(plural string, times, statusCode int, reason metav1.StatusReason, message string) {
	a.failMu.Lock()
	defer a.failMu.Unlock()
	a.failCreate[plural] = append(a.failCreate[plural], &FailRule{
		Remaining:  times,
		StatusCode: statusCode,
		Reason:     reason,
		Message:    message,
	})
}

// Counters returns a snapshot of request counters for plural.
func (a *FakeAPI) Counters(plural string) RequestCounters {
	a.countersMu.Lock()
	defer a.countersMu.Unlock()
	c := a.counters[plural]
	if c == nil {
		return RequestCounters{}
	}
	return RequestCounters{
		Creates: atomic.LoadInt64(&c.Creates),
		Updates: atomic.LoadInt64(&c.Updates),
		Gets:    atomic.LoadInt64(&c.Gets),
		Deletes: atomic.LoadInt64(&c.Deletes),
		Lists:   atomic.LoadInt64(&c.Lists),
	}
}

// ResetCounters zeroes all request counters.
func (a *FakeAPI) ResetCounters() {
	a.countersMu.Lock()
	defer a.countersMu.Unlock()
	for _, c := range a.counters {
		atomic.StoreInt64(&c.Creates, 0)
		atomic.StoreInt64(&c.Updates, 0)
		atomic.StoreInt64(&c.Gets, 0)
		atomic.StoreInt64(&c.Deletes, 0)
		atomic.StoreInt64(&c.Lists, 0)
	}
}

func (a *FakeAPI) count(plural, field string) {
	a.countersMu.Lock()
	c := a.counters[plural]
	a.countersMu.Unlock()
	if c == nil {
		return
	}
	switch field {
	case "create":
		atomic.AddInt64(&c.Creates, 1)
	case "update":
		atomic.AddInt64(&c.Updates, 1)
	case "get":
		atomic.AddInt64(&c.Gets, 1)
	case "delete":
		atomic.AddInt64(&c.Deletes, 1)
	case "list":
		atomic.AddInt64(&c.Lists, 1)
	}
}

// Count returns the number of stored objects for plural (across namespaces).
func (a *FakeAPI) Count(plural string) int {
	st := a.stores[plural]
	if st == nil {
		return 0
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	return len(st.items)
}

// CountInNamespace returns the number of stored objects for plural in ns.
func (a *FakeAPI) CountInNamespace(plural, ns string) int {
	st := a.stores[plural]
	if st == nil {
		return 0
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	n := 0
	for key := range st.items {
		if strings.HasPrefix(key, ns+"/") {
			n++
		}
	}
	return n
}

// GetRecord returns a copy of the stored raw object.
func (a *FakeAPI) GetRecord(plural, namespace, name string) (storedObject, bool) {
	st := a.stores[plural]
	if st == nil {
		return nil, false
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	obj, ok := st.items[itemKey(namespace, name)]
	if !ok {
		return nil, false
	}
	return cloneObject(obj), true
}

// ListRecords returns copies of all stored objects for plural.
func (a *FakeAPI) ListRecords(plural string) []storedObject {
	st := a.stores[plural]
	if st == nil {
		return nil
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	out := make([]storedObject, 0, len(st.items))
	for _, obj := range st.items {
		out = append(out, cloneObject(obj))
	}
	return out
}

// DeleteRecordOnly removes a single record without cascade (test setup).
func (a *FakeAPI) DeleteRecordOnly(plural, namespace, name string) {
	st := a.stores[plural]
	if st == nil {
		return
	}
	st.mu.Lock()
	delete(st.items, itemKey(namespace, name))
	st.mu.Unlock()
}

// SeedObject inserts a typed object into the store, assigning UID/RV when the
// object does not provide them.
func (a *FakeAPI) SeedObject(obj any, gvk metav1.TypeMeta) {
	// Callers usually set TypeMeta via the scheme; marshal and let the
	// store fill defaults.
	raw, err := json.Marshal(obj)
	if err != nil {
		a.t.Fatalf("seed marshal: %v", err)
	}
	var m storedObject
	if err := json.Unmarshal(raw, &m); err != nil {
		a.t.Fatalf("seed unmarshal: %v", err)
	}
	if gvk.Kind != "" {
		m["apiVersion"] = gvk.APIVersion
		m["kind"] = gvk.Kind
	}
	meta := metadataMap(m)
	name, _ := meta["name"].(string)
	ns, _ := meta["namespace"].(string)
	a.storeInsert(gvkKindToPlural(gvk.Kind), ns, name, m, true)
}

func gvkKindToPlural(kind string) string {
	for _, r := range Resources {
		if r.Kind == kind {
			return r.Plural
		}
	}
	return strings.ToLower(kind) + "s"
}

func (a *FakeAPI) storeInsert(plural, ns, name string, obj storedObject, assignDefaults bool) {
	st := a.stores[plural]
	if st == nil {
		a.t.Fatalf("unknown resource %q", plural)
	}
	meta := ensureMetadata(obj)
	if assignDefaults {
		if _, ok := meta["uid"]; !ok || meta["uid"] == "" {
			meta["uid"] = fmt.Sprintf("fake-uid-%d", a.uidCounter.Add(1))
		}
		if _, ok := meta["resourceVersion"]; !ok || meta["resourceVersion"] == "" {
			meta["resourceVersion"] = strconv.FormatInt(a.rvCounter.Add(1), 10)
		}
		if _, ok := meta["creationTimestamp"]; !ok || meta["creationTimestamp"] == nil {
			meta["creationTimestamp"] = time.Now().UTC().Format(time.RFC3339)
		}
	}
	st.mu.Lock()
	st.items[itemKey(ns, name)] = obj
	st.mu.Unlock()
}

func metadataMap(obj storedObject) map[string]any {
	m, _ := obj["metadata"].(map[string]any)
	return m
}

func ensureMetadata(obj storedObject) map[string]any {
	meta, ok := obj["metadata"].(map[string]any)
	if !ok || meta == nil {
		meta = map[string]any{}
		obj["metadata"] = meta
	}
	return meta
}

func cloneObject(in storedObject) storedObject {
	raw, _ := json.Marshal(in)
	var out storedObject
	_ = json.Unmarshal(raw, &out)
	return out
}

// ---------------------------------------------------------------------------
// HTTP handling
// ---------------------------------------------------------------------------

func (a *FakeAPI) handle(w http.ResponseWriter, req *http.Request) {
	path := strings.TrimPrefix(req.URL.Path, "/")
	seg := strings.Split(path, "/")
	// seg[0] is "api" or "apis".
	switch seg[0] {
	case "api":
		a.handleCoreDiscovery(w, req, seg)
		return
	case "apis":
		a.handleAPIs(w, req, seg)
		return
	default:
		a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound, "unknown path "+req.URL.Path)
	}
}

func (a *FakeAPI) handleCoreDiscovery(w http.ResponseWriter, req *http.Request, seg []string) {
	if req.Method != http.MethodGet {
		a.writeError(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "method not allowed")
		return
	}
	if len(seg) == 1 { // /api
		a.writeJSON(w, http.StatusOK, map[string]any{
			"kind": "APIVersions", "apiVersion": "v1",
			"versions":                   []string{"v1"},
			"serverAddressByClientCIDRs": []map[string]any{{"clientCIDR": "0.0.0.0/0", "serverAddress": "127.0.0.1:443"}},
		})
		return
	}
	if len(seg) == 2 && seg[1] == "v1" { // /api/v1
		a.writeJSON(w, http.StatusOK, metav1.APIResourceList{
			TypeMeta:     metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"},
			GroupVersion: "v1",
			APIResources: []metav1.APIResource{
				{Name: "namespaces", SingularName: "namespace", Namespaced: false, Kind: "Namespace", Verbs: []string{"get", "list", "create", "update", "delete"}},
				{Name: "pods", SingularName: "pod", Namespaced: true, Kind: "Pod", Verbs: []string{"get", "list"}},
			},
		})
		return
	}
	a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound, "not found")
}

func (a *FakeAPI) handleAPIs(w http.ResponseWriter, req *http.Request, seg []string) {
	// /apis
	if len(seg) == 1 {
		if req.Method != http.MethodGet {
			a.writeError(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "method not allowed")
			return
		}
		groups := map[string]metav1.APIGroup{}
		for _, r := range Resources {
			g := groups[r.Group]
			g.Name = r.Group
			g.Versions = append(g.Versions, metav1.GroupVersionForDiscovery{
				GroupVersion: r.Group + "/" + r.Version, Version: r.Version,
			})
			g.PreferredVersion = metav1.GroupVersionForDiscovery{
				GroupVersion: r.Group + "/" + r.Version, Version: r.Version,
			}
			groups[r.Group] = g
		}
		list := metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}}
		for _, g := range groups {
			list.Groups = append(list.Groups, g)
		}
		sort.Slice(list.Groups, func(i, j int) bool { return list.Groups[i].Name < list.Groups[j].Name })
		a.writeJSON(w, http.StatusOK, list)
		return
	}

	if len(seg) < 3 {
		a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound, "not found")
		return
	}
	group, version := seg[1], seg[2]

	// /apis/{group}/{version} -> APIResourceList
	if len(seg) == 3 {
		if req.Method != http.MethodGet {
			a.writeError(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "method not allowed")
			return
		}
		resources := []metav1.APIResource{}
		for _, r := range Resources {
			if r.Group != group || r.Version != version {
				continue
			}
			resources = append(resources, metav1.APIResource{
				Name: r.Plural, SingularName: strings.TrimSuffix(r.Plural, "s"),
				Namespaced: r.Namespaced, Kind: r.Kind,
				Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete"},
			})
		}
		a.writeJSON(w, http.StatusOK, metav1.APIResourceList{
			TypeMeta:     metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"},
			GroupVersion: group + "/" + version,
			APIResources: resources,
		})
		return
	}

	// Remainder after group/version.
	rest := seg[3:]
	if rest[0] == "namespaces" {
		if len(rest) < 3 {
			a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound, "bad namespace path")
			return
		}
		namespace := rest[1]
		plural := rest[2]
		r, ok := resourceByPlural(plural)
		if !ok {
			a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound, "unknown resource "+plural)
			return
		}
		if len(rest) == 3 {
			a.handleCollection(w, req, r, namespace)
			return
		}
		if len(rest) == 4 {
			a.handleItem(w, req, r, namespace, rest[3])
			return
		}
	} else {
		plural := rest[0]
		r, ok := resourceByPlural(plural)
		if !ok {
			a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound, "unknown resource "+plural)
			return
		}
		if len(rest) == 1 {
			a.handleCollection(w, req, r, "")
			return
		}
		if len(rest) == 2 {
			a.handleItem(w, req, r, "", rest[1])
			return
		}
	}

	a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound, "unhandled path "+req.URL.Path)
}

func (a *FakeAPI) handleCollection(w http.ResponseWriter, req *http.Request, r Resource, namespace string) {
	switch req.Method {
	case http.MethodGet:
		a.count(r.Plural, "list")
		a.serveList(w, r, namespace, req.URL.Query().Get("labelSelector"))
	case http.MethodPost:
		a.count(r.Plural, "create")
		if rule := a.consumeFailRule(r.Plural); rule != nil {
			a.writeError(w, rule.StatusCode, rule.Reason, rule.Message)
			return
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			a.writeError(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
			return
		}
		var obj storedObject
		if err := json.Unmarshal(body, &obj); err != nil {
			a.writeError(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, "invalid JSON: "+err.Error())
			return
		}
		meta := ensureMetadata(obj)
		name, _ := meta["name"].(string)
		if namespace != "" {
			meta["namespace"] = namespace
		}
		if name == "" {
			a.writeError(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, "metadata.name is required")
			return
		}
		if _, exists := a.GetRecord(r.Plural, namespace, name); exists {
			a.writeError(w, http.StatusConflict, metav1.StatusReasonAlreadyExists,
				fmt.Sprintf("%s %q already exists", strings.ToLower(r.Kind), name))
			return
		}
		if r.Plural == "projects" {
			a.captureImpersonation(req)
		}
		a.storeInsert(r.Plural, namespace, name, obj, true)
		stored, _ := a.GetRecord(r.Plural, namespace, name)
		a.writeJSON(w, http.StatusCreated, a.withTypeMeta(r, stored))
	default:
		a.writeError(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "method not allowed")
	}
}

func (a *FakeAPI) handleItem(w http.ResponseWriter, req *http.Request, r Resource, namespace, name string) {
	switch req.Method {
	case http.MethodGet:
		a.count(r.Plural, "get")
		obj, ok := a.GetRecord(r.Plural, namespace, name)
		if !ok {
			a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound,
				fmt.Sprintf("%s %q not found", strings.ToLower(r.Kind), name))
			return
		}
		a.writeJSON(w, http.StatusOK, a.withTypeMeta(r, obj))
	case http.MethodPut:
		a.count(r.Plural, "update")
		body, err := io.ReadAll(req.Body)
		if err != nil {
			a.writeError(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
			return
		}
		var incoming storedObject
		if err := json.Unmarshal(body, &incoming); err != nil {
			a.writeError(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, "invalid JSON: "+err.Error())
			return
		}
		st := a.stores[r.Plural]
		st.mu.Lock()
		current, ok := st.items[itemKey(namespace, name)]
		if !ok {
			st.mu.Unlock()
			a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound,
				fmt.Sprintf("%s %q not found", strings.ToLower(r.Kind), name))
			return
		}
		inMeta := ensureMetadata(incoming)
		curMeta := ensureMetadata(current)
		inRV, _ := inMeta["resourceVersion"].(string)
		curRV, _ := curMeta["resourceVersion"].(string)
		if inRV != "" && curRV != "" && inRV != curRV {
			st.mu.Unlock()
			a.writeError(w, http.StatusConflict, metav1.StatusReasonConflict,
				fmt.Sprintf("Operation cannot be fulfilled on %s %q: the object has been modified; please apply your changes to the latest version",
					strings.ToLower(r.Kind), name))
			return
		}
		// Preserve server-assigned identity fields.
		if uid, ok := curMeta["uid"]; ok {
			inMeta["uid"] = uid
		}
		if ts, ok := curMeta["creationTimestamp"]; ok {
			inMeta["creationTimestamp"] = ts
		}
		inMeta["resourceVersion"] = strconv.FormatInt(a.rvCounter.Add(1), 10)
		inMeta["name"] = name
		if namespace != "" {
			inMeta["namespace"] = namespace
		}
		st.items[itemKey(namespace, name)] = incoming
		updated := cloneObject(incoming)
		st.mu.Unlock()
		a.writeJSON(w, http.StatusOK, a.withTypeMeta(r, updated))
	case http.MethodDelete:
		a.count(r.Plural, "delete")
		st := a.stores[r.Plural]
		st.mu.Lock()
		current, ok := st.items[itemKey(namespace, name)]
		if !ok {
			st.mu.Unlock()
			a.writeError(w, http.StatusNotFound, metav1.StatusReasonNotFound,
				fmt.Sprintf("%s %q not found", strings.ToLower(r.Kind), name))
			return
		}
		curMeta := ensureMetadata(current)
		uid, _ := curMeta["uid"].(string)
		delete(st.items, itemKey(namespace, name))
		st.mu.Unlock()

		if a.cascadeDeletion.Load() {
			a.cascadeDelete(uid, r.Kind, name)
		}
		a.writeJSON(w, http.StatusOK, metav1.Status{
			TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
			Status:   metav1.StatusSuccess,
			Code:     http.StatusOK,
		})
	default:
		a.writeError(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "method not allowed")
	}
}

// cascadeDelete removes all objects (transitively) owning the deleted object
// with the given UID (falling back to kind/name when UID is absent).
func (a *FakeAPI) cascadeDelete(uid, kind, name string) {
	deletedUIDs := map[string]bool{uid: uid != ""}
	deletedRefs := map[string]bool{kind + "/" + name: true}
	for {
		removedAny := false
		for _, st := range a.stores {
			st.mu.Lock()
			for key, obj := range st.items {
				if a.isOwnedByDeleted(obj, deletedUIDs, deletedRefs) {
					meta := ensureMetadata(obj)
					if childUID, _ := meta["uid"].(string); childUID != "" {
						deletedUIDs[childUID] = true
					}
					if k, ok := obj["kind"].(string); ok {
						if n, _ := meta["name"].(string); n != "" {
							deletedRefs[k+"/"+n] = true
						}
					}
					delete(st.items, key)
					removedAny = true
				}
			}
			st.mu.Unlock()
		}
		if !removedAny {
			return
		}
	}
}

func (a *FakeAPI) isOwnedByDeleted(obj storedObject, uids map[string]bool, refs map[string]bool) bool {
	meta := ensureMetadata(obj)
	refsRaw, ok := meta["ownerReferences"].([]any)
	if !ok {
		return false
	}
	for _, raw := range refsRaw {
		ref, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		refUID, _ := ref["uid"].(string)
		if refUID != "" && uids[refUID] {
			return true
		}
		refKind, _ := ref["kind"].(string)
		refName, _ := ref["name"].(string)
		if refKind != "" && refName != "" && refs[refKind+"/"+refName] {
			return true
		}
	}
	return false
}

func (a *FakeAPI) serveList(w http.ResponseWriter, r Resource, namespace, labelSelector string) {
	st := a.stores[r.Plural]
	st.mu.RLock()
	items := make([]storedObject, 0, len(st.items))
	for key, obj := range st.items {
		if namespace != "" && !strings.HasPrefix(key, namespace+"/") {
			continue
		}
		if !matchesLabelSelector(obj, labelSelector) {
			continue
		}
		items = append(items, cloneObject(obj))
	}
	st.mu.RUnlock()

	sort.Slice(items, func(i, j int) bool {
		mi := ensureMetadata(items[i])
		mj := ensureMetadata(items[j])
		return fmt.Sprintf("%v", mi["name"]) < fmt.Sprintf("%v", mj["name"])
	})

	list := map[string]any{
		"apiVersion": r.Group + "/" + r.Version,
		"kind":       r.ListKind,
		"metadata":   map[string]any{"resourceVersion": strconv.FormatInt(a.rvCounter.Load(), 10)},
		"items":      items,
	}
	a.writeJSON(w, http.StatusOK, list)
}

func matchesLabelSelector(obj storedObject, selector string) bool {
	selector = strings.TrimSpace(selector)
	if selector == "" {
		return true
	}
	meta := ensureMetadata(obj)
	labels, _ := meta["labels"].(map[string]any)
	for _, term := range strings.Split(selector, ",") {
		term = strings.TrimSpace(term)
		if term == "" {
			continue
		}
		if strings.Contains(term, "==") {
			kv := strings.SplitN(term, "==", 2)
			if fmt.Sprintf("%v", labels[kv[0]]) != kv[1] {
				return false
			}
			continue
		}
		if strings.Contains(term, "=") {
			kv := strings.SplitN(term, "=", 2)
			if fmt.Sprintf("%v", labels[kv[0]]) != kv[1] {
				return false
			}
			continue
		}
		if _, ok := labels[term]; !ok {
			return false
		}
	}
	return true
}

func (a *FakeAPI) consumeFailRule(plural string) *FailRule {
	a.failMu.Lock()
	defer a.failMu.Unlock()
	rules := a.failCreate[plural]
	for _, rule := range rules {
		if rule.Remaining > 0 {
			rule.Remaining--
			return rule
		}
	}
	return nil
}

func (a *FakeAPI) captureImpersonation(req *http.Request) {
	extra := map[string][]string{}
	const prefix = "Impersonate-Extra-"
	for key, values := range req.Header {
		// http.Header keys are canonicalized; match the prefix case-insensitively.
		if len(key) >= len(prefix) && strings.EqualFold(key[:len(prefix)], prefix) {
			// client-go percent-escapes separator bytes (e.g. "/" -> "%2F") in
			// extra header keys; undo that for inspection.
			rawSuffix := key[len(prefix):]
			if unescaped, err := url.PathUnescape(rawSuffix); err == nil {
				rawSuffix = unescaped
			}
			extra[strings.ToLower(rawSuffix)] = append([]string(nil), values...)
		}
	}
	a.impMu.Lock()
	a.LastImpersonation = ImpersonationHeaders{
		User:  req.Header.Get("Impersonate-User"),
		UID:   req.Header.Get("Impersonate-Uid"),
		Group: req.Header.Values("Impersonate-Group"),
		Extra: extra,
	}
	a.impMu.Unlock()
}

// LastImpersonationSnapshot returns the captured impersonation headers.
func (a *FakeAPI) LastImpersonationSnapshot() ImpersonationHeaders {
	a.impMu.Lock()
	defer a.impMu.Unlock()
	groups := append([]string(nil), a.LastImpersonation.Group...)
	extra := map[string][]string{}
	for k, v := range a.LastImpersonation.Extra {
		extra[k] = append([]string(nil), v...)
	}
	return ImpersonationHeaders{User: a.LastImpersonation.User, UID: a.LastImpersonation.UID, Group: groups, Extra: extra}
}

func (a *FakeAPI) withTypeMeta(r Resource, obj storedObject) storedObject {
	out := cloneObject(obj)
	out["apiVersion"] = r.Group + "/" + r.Version
	out["kind"] = r.Kind
	return out
}

func (a *FakeAPI) writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func (a *FakeAPI) writeError(w http.ResponseWriter, code int, reason metav1.StatusReason, message string) {
	a.writeJSON(w, code, metav1.Status{
		TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
		Status:   metav1.StatusFailure,
		Code:     int32(code),
		Reason:   reason,
		Message:  message,
	})
}
