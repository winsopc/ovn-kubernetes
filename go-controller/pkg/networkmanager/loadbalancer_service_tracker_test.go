// SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
// SPDX-License-Identifier: Apache-2.0

package networkmanager

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cnitypes "github.com/containernetworking/cni/pkg/types"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	corelisters "k8s.io/client-go/listers/core/v1"

	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/allocator/id"
	ovncnitypes "github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/cni/types"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/config"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/controller"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/factory"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/types"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/util"
)

// testPrimaryNADs resolves the primary NAD of a namespace. A namespace mapped
// to "" requires a primary UDN that has no NAD yet; an unmapped namespace uses
// the default network.
type testPrimaryNADs struct {
	sync.Mutex
	nads map[string]string
}

func (p *testPrimaryNADs) set(namespace, nad string) {
	p.Lock()
	defer p.Unlock()
	p.nads[namespace] = nad
}

func (p *testPrimaryNADs) get(namespace string) (string, error) {
	p.Lock()
	defer p.Unlock()
	nad, ok := p.nads[namespace]
	switch {
	case !ok:
		return types.DefaultNetworkName, nil
	case nad == "":
		return "", util.NewInvalidPrimaryNetworkError(namespace)
	}
	return nad, nil
}

type refChangeRecorder struct {
	sync.Mutex
	changes []refChange
}

func (r *refChangeRecorder) record(node, nad string, active bool) {
	r.Lock()
	defer r.Unlock()
	r.changes = append(r.changes, refChange{node, nad, active})
}

func (r *refChangeRecorder) get() []refChange {
	r.Lock()
	defer r.Unlock()
	return append([]refChange{}, r.changes...)
}

func setTestNodeLabels(g *gomega.WithT, client *util.OVNKubeControllerClientset, name string, labels map[string]string) {
	node, err := client.KubeClient.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
	g.Expect(err).ToNot(gomega.HaveOccurred())
	node.Labels = labels
	_, err = client.KubeClient.CoreV1().Nodes().Update(context.Background(), node, metav1.UpdateOptions{})
	g.Expect(err).ToNot(gomega.HaveOccurred())
}

func TestLoadBalancerServiceTrackerController(t *testing.T) {
	const (
		namespace = "ns1"
		nad       = "ns1/primary"
		node      = "node1"
		otherNode = "node2"
	)
	labelled := map[string]string{types.SkipUDNDynamicAllocationNodeLabel: "true"}
	service := func(name string, serviceType corev1.ServiceType) *corev1.Service {
		return &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec:       corev1.ServiceSpec{Type: serviceType},
		}
	}
	setServiceType := func(g *gomega.WithT, client *util.OVNKubeControllerClientset, name string, serviceType corev1.ServiceType) {
		svc, err := client.KubeClient.CoreV1().Services(namespace).Get(context.Background(), name, metav1.GetOptions{})
		g.Expect(err).ToNot(gomega.HaveOccurred())
		svc.Spec.Type = serviceType
		_, err = client.KubeClient.CoreV1().Services(namespace).Update(context.Background(), svc, metav1.UpdateOptions{})
		g.Expect(err).ToNot(gomega.HaveOccurred())
	}
	deleteService := func(g *gomega.WithT, client *util.OVNKubeControllerClientset, name string) {
		err := client.KubeClient.CoreV1().Services(namespace).Delete(context.Background(), name, metav1.DeleteOptions{})
		g.Expect(err).ToNot(gomega.HaveOccurred())
	}

	tests := []struct {
		name       string
		nodeLabels map[string]string
		services   []*corev1.Service
		// primaryNAD is the namespace's primary NAD; "" means the default network
		primaryNAD string
		// nadPending means the namespace requires a primary UDN that has no NAD yet
		nadPending   bool
		expectStart  []refChange
		update       func(*gomega.WithT, *util.OVNKubeControllerClientset, *testPrimaryNADs, *LoadBalancerServiceTrackerController)
		expectUpdate []refChange
		expectActive bool
	}{
		{
			name:         "a LoadBalancer Service activates its primary NAD on a labelled node",
			nodeLabels:   labelled,
			services:     []*corev1.Service{service("lb", corev1.ServiceTypeLoadBalancer)},
			primaryNAD:   nad,
			expectStart:  []refChange{{node, nad, true}},
			expectActive: true,
		},
		{
			name:       "an unlabelled node is not activated",
			services:   []*corev1.Service{service("lb", corev1.ServiceTypeLoadBalancer)},
			primaryNAD: nad,
		},
		{
			name:       "a label value other than true is ignored",
			nodeLabels: map[string]string{types.SkipUDNDynamicAllocationNodeLabel: "false"},
			services:   []*corev1.Service{service("lb", corev1.ServiceTypeLoadBalancer)},
			primaryNAD: nad,
		},
		{
			name:       "a ClusterIP Service does not activate",
			nodeLabels: labelled,
			services:   []*corev1.Service{service("svc", corev1.ServiceTypeClusterIP)},
			primaryNAD: nad,
		},
		{
			name:       "a namespace on the default network is ignored",
			nodeLabels: labelled,
			services:   []*corev1.Service{service("lb", corev1.ServiceTypeLoadBalancer)},
		},
		{
			name:       "adding the label activates",
			services:   []*corev1.Service{service("lb", corev1.ServiceTypeLoadBalancer)},
			primaryNAD: nad,
			update: func(g *gomega.WithT, client *util.OVNKubeControllerClientset, _ *testPrimaryNADs, _ *LoadBalancerServiceTrackerController) {
				setTestNodeLabels(g, client, node, labelled)
			},
			expectUpdate: []refChange{{node, nad, true}},
			expectActive: true,
		},
		{
			name:        "removing the label deactivates",
			nodeLabels:  labelled,
			services:    []*corev1.Service{service("lb", corev1.ServiceTypeLoadBalancer)},
			primaryNAD:  nad,
			expectStart: []refChange{{node, nad, true}},
			update: func(g *gomega.WithT, client *util.OVNKubeControllerClientset, _ *testPrimaryNADs, _ *LoadBalancerServiceTrackerController) {
				setTestNodeLabels(g, client, node, nil)
			},
			expectUpdate: []refChange{{node, nad, false}},
		},
		{
			name:        "deleting the node deactivates",
			nodeLabels:  labelled,
			services:    []*corev1.Service{service("lb", corev1.ServiceTypeLoadBalancer)},
			primaryNAD:  nad,
			expectStart: []refChange{{node, nad, true}},
			update: func(g *gomega.WithT, client *util.OVNKubeControllerClientset, _ *testPrimaryNADs, _ *LoadBalancerServiceTrackerController) {
				err := client.KubeClient.CoreV1().Nodes().Delete(context.Background(), node, metav1.DeleteOptions{})
				g.Expect(err).ToNot(gomega.HaveOccurred())
			},
			expectUpdate: []refChange{{node, nad, false}},
		},
		{
			name:        "changing the Service type to ClusterIP deactivates",
			nodeLabels:  labelled,
			services:    []*corev1.Service{service("lb", corev1.ServiceTypeLoadBalancer)},
			primaryNAD:  nad,
			expectStart: []refChange{{node, nad, true}},
			update: func(g *gomega.WithT, client *util.OVNKubeControllerClientset, _ *testPrimaryNADs, _ *LoadBalancerServiceTrackerController) {
				setServiceType(g, client, "lb", corev1.ServiceTypeClusterIP)
			},
			expectUpdate: []refChange{{node, nad, false}},
		},
		{
			name:       "changing the Service type to LoadBalancer activates",
			nodeLabels: labelled,
			services:   []*corev1.Service{service("svc", corev1.ServiceTypeClusterIP)},
			primaryNAD: nad,
			update: func(g *gomega.WithT, client *util.OVNKubeControllerClientset, _ *testPrimaryNADs, _ *LoadBalancerServiceTrackerController) {
				setServiceType(g, client, "svc", corev1.ServiceTypeLoadBalancer)
			},
			expectUpdate: []refChange{{node, nad, true}},
			expectActive: true,
		},
		{
			name:       "the NAD stays active until the last LoadBalancer Service is deleted",
			nodeLabels: labelled,
			services: []*corev1.Service{
				service("lb1", corev1.ServiceTypeLoadBalancer),
				service("lb2", corev1.ServiceTypeLoadBalancer),
			},
			primaryNAD:  nad,
			expectStart: []refChange{{node, nad, true}},
			update: func(g *gomega.WithT, client *util.OVNKubeControllerClientset, _ *testPrimaryNADs, tracker *LoadBalancerServiceTrackerController) {
				deleteService(g, client, "lb1")
				g.Consistently(func() bool { return tracker.NodeHasNAD(node, nad) }, 500*time.Millisecond, 100*time.Millisecond).
					Should(gomega.BeTrue())
				deleteService(g, client, "lb2")
			},
			expectUpdate: []refChange{{node, nad, false}},
		},
		{
			name:       "a primary NAD created later activates",
			nodeLabels: labelled,
			services:   []*corev1.Service{service("lb", corev1.ServiceTypeLoadBalancer)},
			nadPending: true,
			update: func(_ *gomega.WithT, _ *util.OVNKubeControllerClientset, primaryNADs *testPrimaryNADs, tracker *LoadBalancerServiceTrackerController) {
				// Mirror the NAD controller, which notifies its reconcilers after
				// it records the primary NAD.
				primaryNADs.set(namespace, nad)
				tracker.NADReconciler().Reconcile(nad)
			},
			expectUpdate: []refChange{{node, nad, true}},
			expectActive: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			g.Expect(config.PrepareTestConfig()).To(gomega.Succeed())

			objects := []runtime.Object{
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node, Labels: tt.nodeLabels}},
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: otherNode}},
			}
			for _, svc := range tt.services {
				objects = append(objects, svc)
			}
			client := util.GetOVNClientset(objects...).GetOVNKubeControllerClientset()
			wf, err := factory.NewOVNKubeControllerWatchFactory(client, node)
			g.Expect(err).ToNot(gomega.HaveOccurred())

			primaryNADs := &testPrimaryNADs{nads: map[string]string{}}
			if tt.primaryNAD != "" || tt.nadPending {
				primaryNADs.set(namespace, tt.primaryNAD)
			}
			recorder := &refChangeRecorder{}
			tracker := NewLoadBalancerServiceTrackerController("test", wf, recorder.record, primaryNADs.get)
			g.Expect(wf.Start()).To(gomega.Succeed())
			defer wf.Shutdown()
			g.Expect(tracker.Start()).To(gomega.Succeed())
			defer tracker.Stop()

			// The initial sync fills the cache before Start returns.
			g.Expect(recorder.get()).To(gomega.ConsistOf(tt.expectStart))

			if tt.update != nil {
				tt.update(g, client, primaryNADs, tracker)
			}
			expected := append(append([]refChange{}, tt.expectStart...), tt.expectUpdate...)
			g.Eventually(recorder.get, 3*time.Second, 100*time.Millisecond).Should(gomega.ConsistOf(expected))
			g.Consistently(recorder.get, 500*time.Millisecond, 100*time.Millisecond).Should(gomega.ConsistOf(expected))
			g.Expect(tracker.NodeHasNAD(node, nad)).To(gomega.Equal(tt.expectActive))
			g.Expect(tracker.NodeHasNAD(otherNode, nad)).To(gomega.BeFalse())
		})
	}
}

// blockingNodeLister holds the first List call, after it has read the nodes,
// until release is closed.
type blockingNodeLister struct {
	corelisters.NodeLister
	once    sync.Once
	listed  chan struct{}
	release chan struct{}
}

func (l *blockingNodeLister) List(selector labels.Selector) ([]*corev1.Node, error) {
	nodes, err := l.NodeLister.List(selector)
	l.once.Do(func() {
		close(l.listed)
		<-l.release
	})
	return nodes, err
}

// TestLoadBalancerServiceTrackerNodeChangeDuringNamespaceReconcile checks that
// a label removal or a node deletion still deactivates the node when it
// arrives while a namespace reconcile holds an older list of labelled nodes.
// Only the tracker can requeue the namespace: the network controllers of
// cluster manager and of remote zones act on its callback without
// reconciling the NAD again.
func TestLoadBalancerServiceTrackerNodeChangeDuringNamespaceReconcile(t *testing.T) {
	const (
		namespace = "ns1"
		nad       = "ns1/primary"
		node      = "node1"
	)
	tests := []struct {
		name   string
		change func(*gomega.WithT, *util.OVNKubeControllerClientset)
	}{
		{
			name: "the label is removed",
			change: func(g *gomega.WithT, client *util.OVNKubeControllerClientset) {
				setTestNodeLabels(g, client, node, nil)
			},
		},
		{
			name: "the node is deleted",
			change: func(g *gomega.WithT, client *util.OVNKubeControllerClientset) {
				err := client.KubeClient.CoreV1().Nodes().Delete(context.Background(), node, metav1.DeleteOptions{})
				g.Expect(err).ToNot(gomega.HaveOccurred())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			g.Expect(config.PrepareTestConfig()).To(gomega.Succeed())

			client := util.GetOVNClientset(
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{
					Name:   node,
					Labels: map[string]string{types.SkipUDNDynamicAllocationNodeLabel: "true"},
				}},
				&corev1.Service{
					ObjectMeta: metav1.ObjectMeta{Name: "lb", Namespace: namespace},
					Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
				},
			).GetOVNKubeControllerClientset()
			wf, err := factory.NewOVNKubeControllerWatchFactory(client, node)
			g.Expect(err).ToNot(gomega.HaveOccurred())
			recorder := &refChangeRecorder{}
			tracker := NewLoadBalancerServiceTrackerController("test", wf, recorder.record,
				func(string) (string, error) { return nad, nil })
			lister := &blockingNodeLister{
				NodeLister: tracker.nodeLister,
				listed:     make(chan struct{}),
				release:    make(chan struct{}),
			}
			tracker.nodeLister = lister
			g.Expect(wf.Start()).To(gomega.Succeed())
			defer wf.Shutdown()
			// Only the namespace reconciler runs. The test delivers the node
			// event itself, so that it lands while the reconcile is held.
			g.Expect(controller.Start(tracker.nsReconciler)).To(gomega.Succeed())
			defer controller.Stop(tracker.nsReconciler)
			release := sync.OnceFunc(func() { close(lister.release) })
			defer release()

			// A new LoadBalancer Service queues its namespace. The reconcile
			// lists the labelled nodes and is held there.
			tracker.nsReconciler.Reconcile(namespace)
			g.Eventually(lister.listed, 3*time.Second).Should(gomega.BeClosed())

			tt.change(g, client)
			g.Eventually(func() bool {
				n, err := lister.NodeLister.Get(node)
				return apierrors.IsNotFound(err) || err == nil && !skipsDynamicAllocation(n)
			}, 3*time.Second, 100*time.Millisecond).Should(gomega.BeTrue())
			g.Expect(tracker.reconcileNode(context.Background(), node)).To(gomega.Succeed())
			release()

			// The held reconcile activates the node from its old list, and
			// the requeued one deactivates it.
			expected := []refChange{{node, nad, true}, {node, nad, false}}
			g.Eventually(recorder.get, 3*time.Second, 100*time.Millisecond).Should(gomega.Equal(expected))
			g.Consistently(recorder.get, 500*time.Millisecond, 100*time.Millisecond).Should(gomega.Equal(expected))
			g.Expect(tracker.NodeHasNAD(node, nad)).To(gomega.BeFalse())
		})
	}
}

// faultyLookups returns an error from the primary NAD resolver or from the
// node lister while the matching flag is set, and counts the failed calls.
type faultyLookups struct {
	corelisters.NodeLister
	failResolver atomic.Bool
	failLister   atomic.Bool
	failed       atomic.Int32
}

func (f *faultyLookups) primaryNAD(nad string) func(string) (string, error) {
	return func(string) (string, error) {
		if f.failResolver.Load() {
			f.failed.Add(1)
			return "", fmt.Errorf("injected primary NAD error")
		}
		return nad, nil
	}
}

func (f *faultyLookups) List(selector labels.Selector) ([]*corev1.Node, error) {
	if f.failLister.Load() {
		f.failed.Add(1)
		return nil, fmt.Errorf("injected node list error")
	}
	return f.NodeLister.List(selector)
}

// TestLoadBalancerServiceTrackerRecoverableErrors checks that a namespace
// reconcile that fails on a lookup keeps the active references, and that the
// retry applies the change once the lookup works again.
func TestLoadBalancerServiceTrackerRecoverableErrors(t *testing.T) {
	const (
		namespace = "ns1"
		nad       = "ns1/primary"
		node      = "node1"
	)
	tests := []struct {
		name   string
		inject func(f *faultyLookups, fail bool)
	}{
		{
			name:   "the primary NAD resolver fails",
			inject: func(f *faultyLookups, fail bool) { f.failResolver.Store(fail) },
		},
		{
			name:   "the node lister fails",
			inject: func(f *faultyLookups, fail bool) { f.failLister.Store(fail) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			g.Expect(config.PrepareTestConfig()).To(gomega.Succeed())

			client := util.GetOVNClientset(
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{
					Name:   node,
					Labels: map[string]string{types.SkipUDNDynamicAllocationNodeLabel: "true"},
				}},
				&corev1.Service{
					ObjectMeta: metav1.ObjectMeta{Name: "lb", Namespace: namespace},
					Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
				},
			).GetOVNKubeControllerClientset()
			wf, err := factory.NewOVNKubeControllerWatchFactory(client, node)
			g.Expect(err).ToNot(gomega.HaveOccurred())
			recorder := &refChangeRecorder{}
			faults := &faultyLookups{}
			tracker := NewLoadBalancerServiceTrackerController("test", wf, recorder.record, faults.primaryNAD(nad))
			faults.NodeLister = tracker.nodeLister
			tracker.nodeLister = faults
			g.Expect(wf.Start()).To(gomega.Succeed())
			defer wf.Shutdown()
			g.Expect(tracker.Start()).To(gomega.Succeed())
			defer tracker.Stop()
			active := []refChange{{node, nad, true}}
			g.Expect(recorder.get()).To(gomega.Equal(active))

			// While the lookup fails, removing the label must not deactivate the node.
			tt.inject(faults, true)
			setTestNodeLabels(g, client, node, nil)
			g.Eventually(faults.failed.Load, 3*time.Second, 50*time.Millisecond).Should(gomega.BeNumerically(">", 0))
			g.Consistently(recorder.get, 300*time.Millisecond, 50*time.Millisecond).Should(gomega.Equal(active))
			g.Expect(tracker.NodeHasNAD(node, nad)).To(gomega.BeTrue())

			// Once the lookup works again, the retry deactivates the node.
			tt.inject(faults, false)
			expected := []refChange{{node, nad, true}, {node, nad, false}}
			g.Eventually(recorder.get, 5*time.Second, 100*time.Millisecond).Should(gomega.Equal(expected))
			g.Expect(tracker.NodeHasNAD(node, nad)).To(gomega.BeFalse())
		})
	}
}

func TestNodeHasNetworkWithLoadBalancerServiceTracker(t *testing.T) {
	g := gomega.NewWithT(t)
	g.Expect(config.PrepareTestConfig()).To(gomega.Succeed())
	config.OVNKubernetesFeature.EnableDynamicUDNAllocation = true

	nc := &nadController{
		nadsByNetwork: map[string]sets.Set[string]{
			"net-a": sets.New("ns1/nad-a"),
			"net-b": sets.New("ns2/nad-b"),
		},
		dynamicFilterNADs: map[string]bool{
			"ns1/nad-a": true,
			"ns2/nad-b": true,
		},
		podTracker: &PodTrackerController{
			nodeNADToPodCache: map[string]map[string]map[string]struct{}{
				"node3": {"ns2/nad-b": {"ns2/pod": {}}},
			},
		},
		// node1 is labelled and ns1 has a LoadBalancer Service
		loadBalancerServiceTracker: &LoadBalancerServiceTrackerController{
			cache: map[string]map[string]struct{}{
				"node1": {"ns1/nad-a": {}},
			},
		},
	}

	g.Expect(nc.NodeHasNetwork("node1", "net-a")).To(gomega.BeTrue())
	g.Expect(nc.NodeHasNetwork("node2", "net-a")).To(gomega.BeFalse())
	g.Expect(nc.NodeHasNetwork("node1", "net-b")).To(gomega.BeFalse())
	// pod-driven activation is unchanged
	g.Expect(nc.NodeHasNetwork("node3", "net-b")).To(gomega.BeTrue())
	g.Expect(nc.NodeHasNetwork("node3", "net-a")).To(gomega.BeFalse())
}

func TestLoadBalancerServiceTrackerRequiresDynamicUDN(t *testing.T) {
	for _, dynamicUDN := range []bool{false, true} {
		t.Run(fmt.Sprintf("dynamic UDN allocation %t", dynamicUDN), func(t *testing.T) {
			g := gomega.NewWithT(t)
			g.Expect(config.PrepareTestConfig()).To(gomega.Succeed())
			config.OVNKubernetesFeature.EnableMultiNetwork = true
			config.OVNKubernetesFeature.EnableNetworkSegmentation = true
			config.OVNKubernetesFeature.EnableDynamicUDNAllocation = dynamicUDN

			client := util.GetOVNClientset().GetClusterManagerClientset()
			wf, err := factory.NewClusterManagerWatchFactory(client)
			g.Expect(err).ToNot(gomega.HaveOccurred())
			tcm := &testControllerManager{controllers: map[string]NetworkController{}}
			manager, err := NewForCluster(tcm, wf, client, nil, id.NewTunnelKeyAllocator("TunnelKeys"))
			g.Expect(err).ToNot(gomega.HaveOccurred())
			defer manager.Stop()

			nc := manager.(*nadController)
			g.Expect(nc.loadBalancerServiceTracker != nil).To(gomega.Equal(dynamicUDN))
		})
	}
}

// TestLoadBalancerServiceTrackerNotifiesNetworkController checks that labelling
// a node reaches the network controller of a remote node's network the same way
// a pod does, which is what allocates the node's subnet in cluster manager.
func TestLoadBalancerServiceTrackerNotifiesNetworkController(t *testing.T) {
	g := gomega.NewWithT(t)
	g.Expect(config.PrepareTestConfig()).To(gomega.Succeed())
	config.OVNKubernetesFeature.EnableNetworkSegmentation = true
	config.OVNKubernetesFeature.EnableMultiNetwork = true
	config.OVNKubernetesFeature.EnableDynamicUDNAllocation = true

	const (
		networkName = "udn-net"
		nadKey      = "ns1/primary"
		node        = "node1"
	)
	netConf := &ovncnitypes.NetConf{
		NetConf:  cnitypes.NetConf{Name: networkName, Type: "ovn-k8s-cni-overlay"},
		Topology: types.Layer3Topology,
		Role:     types.NetworkRolePrimary,
		NADName:  nadKey,
	}
	nad, err := buildNAD("primary", "ns1", netConf)
	g.Expect(err).ToNot(gomega.HaveOccurred())
	netInfo, err := util.ParseNADInfo(nad)
	g.Expect(err).ToNot(gomega.HaveOccurred())

	tcm := &testControllerManager{
		controllers: map[string]NetworkController{},
		defaultNetwork: &testNetworkController{
			ReconcilableNetInfo: &util.DefaultNetInfo{},
		},
	}
	nc := &nadController{
		nads:               map[string]string{nadKey: networkName},
		nadsByNetwork:      map[string]sets.Set[string]{networkName: sets.New(nadKey)},
		dynamicFilterNADs:  map[string]bool{nadKey: true},
		primaryNADs:        map[string]string{},
		networkController:  newNetworkController("", "", tcm, nil, false),
		networkIDAllocator: id.NewIDAllocator("NetworkIDs", MaxNetworks),
	}
	g.Expect(nc.networkIDAllocator.ReserveID(types.DefaultNetworkName, types.DefaultNetworkID)).To(gomega.Succeed())
	nc.networkController.nodeHasNetwork = nc.NodeHasNetwork
	network := util.NewMutableNetInfo(netInfo)
	network.SetNADs(nadKey)
	nc.networkController.setNetwork(networkName, network)
	handled := make(chan refChange, 10)
	nc.networkController.networkControllers[networkName] = &networkControllerState{
		controller: &testNetworkController{
			ReconcilableNetInfo: util.NewReconcilableNetInfo(netInfo),
			tcm:                 tcm,
			handleRefChange: func(node string, active bool) {
				handled <- refChange{node, nadKey, active}
			},
		},
	}

	client := util.GetOVNClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "lb", Namespace: "ns1"},
			Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
		},
	).GetOVNKubeControllerClientset()
	wf, err := factory.NewOVNKubeControllerWatchFactory(client, node)
	g.Expect(err).ToNot(gomega.HaveOccurred())
	nc.loadBalancerServiceTracker = NewLoadBalancerServiceTrackerController("test", wf, nc.OnNetworkRefChange,
		func(string) (string, error) { return nadKey, nil })
	g.Expect(wf.Start()).To(gomega.Succeed())
	defer wf.Shutdown()
	g.Expect(nc.loadBalancerServiceTracker.Start()).To(gomega.Succeed())
	defer nc.loadBalancerServiceTracker.Stop()
	g.Expect(nc.NodeHasNetwork(node, networkName)).To(gomega.BeFalse())

	expectHandled := func(active bool) {
		g.Eventually(func(g gomega.Gomega) {
			g.Expect(nc.networkController.syncNetwork(context.Background(), networkName)).To(gomega.Succeed())
			g.Expect(handled).To(gomega.Receive(gomega.Equal(refChange{node, nadKey, active})))
		}, 3*time.Second, 100*time.Millisecond).Should(gomega.Succeed())
		g.Expect(nc.NodeHasNetwork(node, networkName)).To(gomega.Equal(active))
	}

	setTestNodeLabels(g, client, node, map[string]string{types.SkipUDNDynamicAllocationNodeLabel: "true"})
	expectHandled(true)

	setTestNodeLabels(g, client, node, nil)
	expectHandled(false)
}
