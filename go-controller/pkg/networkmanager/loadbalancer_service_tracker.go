// SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
// SPDX-License-Identifier: Apache-2.0

package networkmanager

import (
	"context"
	"fmt"
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	v1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/controller"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/types"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/util"
)

// skipDynamicAllocationNodes selects the nodes that keep networks with a
// LoadBalancer Service active.
var skipDynamicAllocationNodes = labels.SelectorFromSet(labels.Set{types.SkipUDNDynamicAllocationNodeLabel: "true"})

// LoadBalancerServiceTrackerController tracks which NADs must be present on
// nodes labelled with types.SkipUDNDynamicAllocationNodeLabel: the primary NAD
// of every namespace that has a Service of type LoadBalancer. Such nodes, for
// example load balancer speakers, carry Service traffic for networks that have
// no pod on them.
type LoadBalancerServiceTrackerController struct {
	cacheMutex sync.Mutex // guards cache
	name       string
	// node -> NAD that has a LoadBalancer Service
	cache map[string]map[string]struct{}

	onNetworkRefChange     func(node, nad string, active bool)
	primaryNADForNamespace func(namespace string) (string, error)

	serviceLister     v1.ServiceLister
	nodeLister        v1.NodeLister
	serviceController controller.Controller
	nodeController    controller.Controller
	// nsReconciler serializes the reconciliation of each namespace
	nsReconciler  controller.Reconciler
	nadReconciler controller.Reconciler
}

func NewLoadBalancerServiceTrackerController(
	name string, wf watchFactory,
	onNetworkRefChange func(node, nad string, active bool),
	primaryNADForNamespace func(namespace string) (string, error),
) *LoadBalancerServiceTrackerController {
	t := &LoadBalancerServiceTrackerController{
		name:                   name,
		cache:                  make(map[string]map[string]struct{}),
		onNetworkRefChange:     onNetworkRefChange,
		primaryNADForNamespace: primaryNADForNamespace,
		serviceLister:          wf.ServiceCoreInformer().Lister(),
		nodeLister:             wf.NodeCoreInformer().Lister(),
	}

	t.serviceController = controller.NewController[corev1.Service](
		fmt.Sprintf("%s-services", name),
		&controller.ControllerConfig[corev1.Service]{
			RateLimiter:    workqueue.DefaultTypedControllerRateLimiter[string](),
			Reconcile:      t.reconcileNamespaceOf,
			ObjNeedsUpdate: t.serviceNeedsUpdate,
			MaxAttempts:    controller.InfiniteAttempts,
			Threadiness:    1,
			Informer:       wf.ServiceCoreInformer().Informer(),
			Lister:         wf.ServiceCoreInformer().Lister().List,
		},
	)
	t.nodeController = controller.NewController[corev1.Node](
		fmt.Sprintf("%s-nodes", name),
		&controller.ControllerConfig[corev1.Node]{
			RateLimiter:    workqueue.DefaultTypedControllerRateLimiter[string](),
			Reconcile:      t.reconcileNode,
			ObjNeedsUpdate: t.nodeNeedsUpdate,
			MaxAttempts:    controller.InfiniteAttempts,
			Threadiness:    1,
			Informer:       wf.NodeCoreInformer().Informer(),
			Lister:         wf.NodeCoreInformer().Lister().List,
		},
	)
	t.nsReconciler = controller.NewReconciler(
		fmt.Sprintf("%s-namespaces", name),
		&controller.ReconcilerConfig{
			RateLimiter: workqueue.DefaultTypedControllerRateLimiter[string](),
			Reconcile:   t.reconcileNamespace,
			Threadiness: 1,
			MaxAttempts: controller.InfiniteAttempts,
		},
	)
	t.nadReconciler = controller.NewReconciler(
		fmt.Sprintf("%s-nad-reconciler", name),
		&controller.ReconcilerConfig{
			RateLimiter: workqueue.DefaultTypedControllerRateLimiter[string](),
			Reconcile:   t.reconcileNamespaceOf,
			Threadiness: 1,
			MaxAttempts: controller.InfiniteAttempts,
		},
	)
	return t
}

func (t *LoadBalancerServiceTrackerController) Start() error {
	klog.Infof("Starting %s controller", t.name)
	return controller.StartWithInitialSync(t.syncAll, t.serviceController, t.nodeController, t.nsReconciler, t.nadReconciler)
}

func (t *LoadBalancerServiceTrackerController) Stop() {
	klog.Infof("Stopping %s controller", t.name)
	controller.Stop(t.serviceController, t.nodeController, t.nsReconciler, t.nadReconciler)
}

func (t *LoadBalancerServiceTrackerController) NodeHasNAD(node, nad string) bool {
	t.cacheMutex.Lock()
	defer t.cacheMutex.Unlock()
	_, ok := t.cache[node][nad]
	return ok
}

// NADReconciler returns the reconciler that should be registered with the NAD controller.
func (t *LoadBalancerServiceTrackerController) NADReconciler() controller.Reconciler {
	return t.nadReconciler
}

func (t *LoadBalancerServiceTrackerController) serviceNeedsUpdate(oldObj, newObj *corev1.Service) bool {
	if newObj == nil {
		return false
	}
	if oldObj == nil {
		return util.ServiceTypeHasLoadBalancer(newObj)
	}
	return util.ServiceTypeHasLoadBalancer(oldObj) != util.ServiceTypeHasLoadBalancer(newObj)
}

func (t *LoadBalancerServiceTrackerController) nodeNeedsUpdate(oldObj, newObj *corev1.Node) bool {
	if newObj == nil {
		return false
	}
	if oldObj == nil {
		return skipsDynamicAllocation(newObj)
	}
	return skipsDynamicAllocation(oldObj) != skipsDynamicAllocation(newObj)
}

func skipsDynamicAllocation(node *corev1.Node) bool {
	return skipDynamicAllocationNodes.Matches(labels.Set(node.Labels))
}

// reconcileNamespaceOf queues the namespace of a Service or NAD key.
func (t *LoadBalancerServiceTrackerController) reconcileNamespaceOf(_ context.Context, key string) error {
	namespace, _, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return fmt.Errorf("%s: invalid key %q: %w", t.name, key, err)
	}
	t.nsReconciler.Reconcile(namespace)
	return nil
}

// reconcileNode queues the namespaces whose networks may change on the node:
// those active there and those with a LoadBalancer Service. The latter are
// queued even when the node is no longer labelled or no longer exists,
// because a namespace reconcile in progress may hold a list of labelled nodes
// taken before the change, and only a requeue makes it read the current state.
func (t *LoadBalancerServiceTrackerController) reconcileNode(_ context.Context, nodeName string) error {
	namespaces, err := t.loadBalancerNamespaces()
	if err != nil {
		return err
	}
	t.cacheMutex.Lock()
	for nad := range t.cache[nodeName] {
		namespace, _, _ := cache.SplitMetaNamespaceKey(nad)
		namespaces.Insert(namespace)
	}
	t.cacheMutex.Unlock()

	for namespace := range namespaces {
		t.nsReconciler.Reconcile(namespace)
	}
	return nil
}

// reconcileNamespace makes the namespace's primary NAD active on every
// labelled node while the namespace has a LoadBalancer Service, and inactive
// on all nodes otherwise.
func (t *LoadBalancerServiceTrackerController) reconcileNamespace(_ context.Context, namespace string) error {
	nad, err := t.loadBalancerNAD(namespace)
	if err != nil {
		return err
	}
	nodes := sets.New[string]()
	if nad != "" {
		labelled, err := t.nodeLister.List(skipDynamicAllocationNodes)
		if err != nil {
			return fmt.Errorf("%s: failed to list nodes: %w", t.name, err)
		}
		for _, node := range labelled {
			nodes.Insert(node.Name)
		}
	}

	var refChanges []refChange
	t.cacheMutex.Lock()
	for node, nads := range t.cache {
		for cached := range nads {
			cachedNamespace, _, _ := cache.SplitMetaNamespaceKey(cached)
			if cachedNamespace == namespace && (cached != nad || !nodes.Has(node)) {
				delete(nads, cached)
				refChanges = append(refChanges, refChange{node, cached, false})
			}
		}
		if len(nads) == 0 {
			delete(t.cache, node)
		}
	}
	for node := range nodes {
		if _, ok := t.cache[node]; !ok {
			t.cache[node] = map[string]struct{}{}
		}
		if _, ok := t.cache[node][nad]; !ok {
			t.cache[node][nad] = struct{}{}
			refChanges = append(refChanges, refChange{node, nad, true})
		}
	}
	t.cacheMutex.Unlock()

	if t.onNetworkRefChange != nil {
		for _, change := range refChanges {
			t.onNetworkRefChange(change.node, change.nad, change.active)
		}
	}
	return nil
}

// loadBalancerNAD returns the primary NAD of the namespace if the namespace has
// a LoadBalancer Service and a primary UDN, or "" otherwise.
func (t *LoadBalancerServiceTrackerController) loadBalancerNAD(namespace string) (string, error) {
	services, err := t.serviceLister.Services(namespace).List(labels.Everything())
	if err != nil {
		return "", fmt.Errorf("%s: failed to list services in namespace %q: %w", t.name, namespace, err)
	}
	if !slices.ContainsFunc(services, util.ServiceTypeHasLoadBalancer) {
		return "", nil
	}
	nad, err := t.primaryNADForNamespace(namespace)
	if err != nil {
		// The NAD controller requeues the namespace once its primary NAD exists.
		if util.IsInvalidPrimaryNetworkError(err) || apierrors.IsNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("%s: failed to get primary NAD for namespace %q: %w", t.name, namespace, err)
	}
	if nad == types.DefaultNetworkName {
		return "", nil
	}
	return nad, nil
}

func (t *LoadBalancerServiceTrackerController) loadBalancerNamespaces() (sets.Set[string], error) {
	services, err := t.serviceLister.List(labels.Everything())
	if err != nil {
		return nil, fmt.Errorf("%s: failed to list services: %w", t.name, err)
	}
	namespaces := sets.New[string]()
	for _, service := range services {
		if util.ServiceTypeHasLoadBalancer(service) {
			namespaces.Insert(service.Namespace)
		}
	}
	return namespaces, nil
}

// syncAll builds the cache on initial controller start, before the network
// controllers query it.
func (t *LoadBalancerServiceTrackerController) syncAll() error {
	ctx := context.Background()
	namespaces, err := t.loadBalancerNamespaces()
	if err != nil {
		return err
	}
	for namespace := range namespaces {
		if err := t.reconcileNamespace(ctx, namespace); err != nil {
			klog.Errorf("%s: failed to sync namespace %q, will retry: %v", t.name, namespace, err)
			t.nsReconciler.Reconcile(namespace)
		}
	}
	return nil
}
