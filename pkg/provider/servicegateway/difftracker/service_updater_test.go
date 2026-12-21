/*
Copyright 2024 The Kubernetes Authors.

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

package difftracker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v12"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	servicehelper "k8s.io/cloud-provider/service/helpers"
	"k8s.io/component-base/metrics/testutil"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/loadbalancerclient/mock_loadbalancerclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/mock_azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/natgatewayclient/mock_natgatewayclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/publicipaddressclient/mock_publicipaddressclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/servicegatewayclient/mock_servicegatewayclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
	utilsets "sigs.k8s.io/cloud-provider-azure/pkg/util/sets"
)

// newTestServiceUpdater builds a ServiceUpdater wired to dt for unit tests that exercise
// dispatcher logic without Azure clients (no goroutines are spawned for the cases tested).
func newTestServiceUpdater(dt *DiffTracker) *ServiceUpdater {
	return &ServiceUpdater{
		diffTracker: dt,
		onComplete:  func(string, bool, error) {},
		trigger:     dt.serviceUpdaterTrigger,
		ctx:         context.Background(),
		semaphore:   make(chan struct{}, 10),
		activeOps:   make(map[string]bool),
	}
}

// TestGuardServiceUpdater_BackoffAndTerminalCeiling verifies that a transient (non-terminal) create
// failure must schedule a backoff (NextRetryAt in the future, advancing per attempt); the dispatcher
// must skip the op while it is in backoff (no immediate re-dispatch hot-loop); and after
// maxServiceRetries the op is parked (RetriesExhausted) and no longer dispatched.
func TestGuardServiceUpdater_BackoffAndTerminalCeiling(t *testing.T) {
	dt := newTestDiffTracker()
	serviceName := inboundServiceName("svc-backoff")
	transientErr := errors.New("transient ARM 429")

	dt.pendingServiceOps[serviceName] = &ServiceOperationState{
		ServiceName: serviceName,
		Config:      NewInboundServiceConfig(serviceName, makeInboundConfig(80)),
		State:       StateCreationInProgress,
	}

	// failOnce puts the op back in-flight (as the dispatcher would) and signals a transient
	// failure, returning the scheduled backoff delay.
	failOnce := func() time.Duration {
		op := dt.pendingServiceOps[serviceName]
		op.State = StateCreationInProgress
		snap := op.Config
		op.InFlightConfig = &snap
		before := time.Now()
		dt.OnServiceCreationComplete(serviceName, false, transientErr)
		return dt.pendingServiceOps[serviceName].NextRetryAt.Sub(before)
	}

	// First transient failure: RetryCount advances, NextRetryAt is set in the future.
	d1 := failOnce()
	assert.Equal(t, 1, dt.pendingServiceOps[serviceName].RetryCount)
	assert.Greater(t, d1, time.Duration(0), "a transient failure must schedule a future retry")
	assert.Equal(t, StateNotStarted, dt.pendingServiceOps[serviceName].State)

	// The dispatcher must SKIP the op while it is in backoff (now < NextRetryAt): not dispatched
	// and activeOps released - i.e. no immediate re-dispatch hot-loop.
	su := newTestServiceUpdater(dt)
	su.processBatch()
	assert.Equal(t, StateNotStarted, dt.pendingServiceOps[serviceName].State, "op in backoff must not be dispatched")
	su.mu.Lock()
	_, active := su.activeOps[serviceName]
	su.mu.Unlock()
	assert.False(t, active, "activeOps must be released for a backoff-skipped op")

	// Second failure: the backoff grows per attempt.
	d2 := failOnce()
	assert.Equal(t, 2, dt.pendingServiceOps[serviceName].RetryCount)
	assert.Greater(t, d2, d1, "backoff must grow per attempt")

	// Terminal ceiling: at maxServiceRetries the op is parked and no longer dispatched.
	op := dt.pendingServiceOps[serviceName]
	op.RetryCount = maxServiceRetries
	op.NextRetryAt = time.Time{} // exercise the ceiling, not the backoff window
	su.processBatch()
	assert.True(t, dt.pendingServiceOps[serviceName].RetriesExhausted, "op must park after exhausting the retry budget")
	assert.Equal(t, StateNotStarted, dt.pendingServiceOps[serviceName].State, "parked op must not be dispatched")
}

// TestCreateInboundService_TransientServiceLookupErrorDoesNotCreatePIP verifies that a transient
// (non-NotFound) error when looking up the Service in Step 0 aborts the create and reports a
// retryable failure, rather than proceeding to create the PIP/LB/SGW with no K8s cleanup-finalizer
// anchor. A genuine NotFound is handled separately (the service is gone).
func TestCreateInboundService_TransientServiceLookupErrorDoesNotCreatePIP(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// The Service List fails transiently, so getServiceBySGWName returns a generic wrapped error
	// (not a typed NotFound).
	kube := fake.NewSimpleClientset()
	kube.PrependReactor("list", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("transient apiserver error")
	})

	// The PIP must never be created on this path; Times(0) fails the test if it is.
	pip := mock_publicipaddressclient.NewMockInterface(ctrl)
	pip.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	factory := mock_azclient.NewMockClientFactory(ctrl)
	factory.EXPECT().GetPublicIPAddressClient().Return(pip).AnyTimes()

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.kubeClient = kube
	dt.networkClientFactory = factory

	var gotSuccess *bool
	var gotErr error
	su := newTestServiceUpdater(dt)
	su.onComplete = func(_ string, ok bool, err error) {
		v := ok
		gotSuccess = &v
		gotErr = err
	}

	su.createInboundService(inboundServiceName("uid-x"), makeInboundConfig(80), "corr-x")

	if assert.NotNil(t, gotSuccess, "onComplete must be called") {
		assert.False(t, *gotSuccess, "a transient service-lookup error must fail the op for retry")
	}
	assert.Error(t, gotErr, "the transient error must be propagated")
}

// TestCreateInboundService_ServiceGoneNotFoundAbortsWithoutCreatingResources verifies that when the
// K8s Service is gone (getServiceBySGWName returns a typed NotFound), createInboundService must abort -
// it must NOT fall through to create the PIP/LB/SGW (which would be orphaned with no Service object
// to ever clean them up). It drops tracking and does NOT call onComplete (which would loop on
// NotFound or falsely report Created); a still-live Service is re-added on the next resync.
func TestCreateInboundService_ServiceGoneNotFoundAbortsWithoutCreatingResources(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Empty kube (no Services): the List succeeds but no UID matches, so getServiceBySGWName returns a
	// typed NotFound.
	kube := fake.NewSimpleClientset()

	// The PIP must never be created on the abort path.
	pip := mock_publicipaddressclient.NewMockInterface(ctrl)
	pip.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	factory := mock_azclient.NewMockClientFactory(ctrl)
	factory.EXPECT().GetPublicIPAddressClient().Return(pip).AnyTimes()

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.kubeClient = kube
	dt.networkClientFactory = factory
	serviceName := inboundServiceName("uid-gone")
	dt.pendingServiceOps[serviceName] = &ServiceOperationState{
		ServiceName: serviceName,
		Config:      NewInboundServiceConfig(serviceName, makeInboundConfig(80)),
		State:       StateCreationInProgress,
	}

	completeCalled := false
	su := newTestServiceUpdater(dt)
	su.onComplete = func(string, bool, error) { completeCalled = true }

	su.createInboundService(serviceName, makeInboundConfig(80), "corr-gone")

	dt.mu.Lock()
	_, tracked := dt.pendingServiceOps[serviceName]
	dt.mu.Unlock()
	assert.False(t, tracked, "a NotFound (service gone) create must drop tracking, not orphan resources")
	assert.False(t, completeCalled, "the abort path must not call onComplete")
}

// TestServiceUpdaterWorker_RecoversFromPanic verifies that a panic inside a worker operation is
// recovered (so the CCM process survives) and reported as a failed op via onComplete, rather than
// crashing the whole process.
func TestServiceUpdaterWorker_RecoversFromPanic(t *testing.T) {
	// A panicking fake client: the Service List panics, so createInboundService Step 0 panics.
	kube := fake.NewSimpleClientset()
	kube.PrependReactor("list", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
		panic("simulated apiserver client panic")
	})

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.kubeClient = kube

	var gotSuccess *bool
	var gotErr error
	su := newTestServiceUpdater(dt)
	su.onComplete = func(_ string, ok bool, err error) {
		v := ok
		gotSuccess = &v
		gotErr = err
	}

	su.wg.Add(1)
	assert.NotPanics(t, func() {
		su.runWorker(inboundServiceName("uid-panic"), func() {
			su.createInboundService(inboundServiceName("uid-panic"), makeInboundConfig(80), "corr-panic")
		})
	}, "a panic in a worker operation must be recovered, not propagated")
	su.wg.Wait()

	if assert.NotNil(t, gotSuccess, "onComplete must be called after a recovered panic") {
		assert.False(t, *gotSuccess, "a panicking op must be reported as a failed operation")
	}
	if assert.Error(t, gotErr) {
		assert.Contains(t, gotErr.Error(), "panic", "the failure must carry the panic info")
	}
}

// TestServiceUpdaterProcessBatchFlow asserts how processBatch categorises each pending operation:
// which states it promotes and dispatches, and which it leaves untouched.
//
// The state transitions asserted below are made synchronously by processBatch while it holds the
// lock, before any worker goroutine is spawned, and the completion callback used here records
// results without mutating engine state. The Azure clients are permissive because the workers'
// outcome is not what is under test.
func TestServiceUpdaterProcessBatchFlow(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	m := newOutboundMocks(ctrl)
	mockLB := mock_loadbalancerclient.NewMockInterface(ctrl)
	m.factory.EXPECT().GetLoadBalancerClient().Return(mockLB).AnyTimes()
	m.expectNoDisassociation()
	m.pip.EXPECT().Get(gomock.Any(), "rg", gomock.Any(), nil).Return(nil, notFoundError()).AnyTimes()
	m.pip.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&armnetwork.PublicIPAddress{Name: ptr.To("pip")}, nil).AnyTimes()
	m.pip.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockLB.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	mockLB.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	m.sgw.EXPECT().UpdateServices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	m.nat.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	// The Services must exist: a dispatched operation looks its Service up by UID, and an operation
	// whose Service is gone is dropped from tracking rather than dispatched.
	serviceUIDs := []string{"not-started", "creation-in-progress", "created", "deletion-pending", "deletion-in-progress", "parked"}
	objects := make([]runtime.Object, 0, len(serviceUIDs))
	for _, uid := range serviceUIDs {
		objects = append(objects, &v1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: uid, Namespace: "default", UID: types.UID(uid),
				Finalizers: []string{ServiceGatewayServiceCleanupFinalizer},
			},
			Spec: v1.ServiceSpec{Type: v1.ServiceTypeLoadBalancer},
		})
	}

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.networkClientFactory = m.factory
	dt.kubeClient = fake.NewSimpleClientset(objects...)

	newOp := func(serviceName string, state ResourceState) *ServiceOperationState {
		return &ServiceOperationState{ServiceName: serviceName, Config: NewInboundServiceConfig(serviceName, nil), State: state}
	}
	dt.pendingServiceOps = map[string]*ServiceOperationState{
		"not-started-lb":          newOp("not-started-lb", StateNotStarted),
		"creation-in-progress-lb": newOp("creation-in-progress-lb", StateCreationInProgress),
		"created-lb":              newOp("created-lb", StateCreated),
		"deletion-pending-lb":     newOp("deletion-pending-lb", StateDeletionPending),
		"deletion-in-progress-lb": newOp("deletion-in-progress-lb", StateDeletionInProgress),
		"parked-lb":               newOp("parked-lb", StateNotStarted),
	}
	dt.pendingServiceOps["parked-lb"].CreationFailedTerminal = true

	updater := outboundUpdater(dt, &outboundCompletion{})
	updater.processBatch()
	updater.wg.Wait()

	dt.mu.Lock()
	defer dt.mu.Unlock()

	// Promoted and dispatched.
	assert.Equal(t, StateCreationInProgress, dt.pendingServiceOps["not-started-lb"].State,
		"an unstarted operation must be promoted to CreationInProgress and dispatched")
	assert.NotNil(t, dt.pendingServiceOps["not-started-lb"].InFlightConfig,
		"the dispatched config must be snapshotted as in-flight")

	// Left untouched.
	assert.Equal(t, StateCreationInProgress, dt.pendingServiceOps["creation-in-progress-lb"].State,
		"a creation already in flight must not be dispatched again")
	assert.Nil(t, dt.pendingServiceOps["creation-in-progress-lb"].InFlightConfig,
		"a skipped operation must not have a config snapshotted for it")
	assert.Equal(t, StateCreated, dt.pendingServiceOps["created-lb"].State,
		"a completed service must not be re-dispatched")
	assert.Equal(t, StateDeletionPending, dt.pendingServiceOps["deletion-pending-lb"].State,
		"a deletion still waiting for its locations to drain must not be dispatched")
	assert.Equal(t, StateNotStarted, dt.pendingServiceOps["parked-lb"].State,
		"an operation parked after a terminal failure must not be re-dispatched")
	assert.Nil(t, dt.pendingServiceOps["parked-lb"].InFlightConfig,
		"a parked operation must not have a config snapshotted for it")
}

// TestServiceUpdaterRequeueKeepsInitTriggerCounterBalanced verifies that the follow-up
// trigger emitted by requeueIfMoreWork is accounted for in the initialization in-flight
// counter. During initialization, every processBatch decrements pendingUpdaterTriggers,
// so a requeue that did not increment it would drive the counter negative and prevent
// WaitForInitialSync from ever completing.
func TestServiceUpdaterRequeueKeepsInitTriggerCounterBalanced(t *testing.T) {
	dt := newTestDiffTracker()
	atomic.StoreInt32(&dt.isInitializing, 1)
	dt.initCompletionChecker = make(chan struct{}) // production sets this in startInitialization
	su := newTestServiceUpdater(dt)

	atomic.StoreInt32(&dt.pendingUpdaterTriggers, 0)
	su.requeueIfMoreWork("svc-lb")
	assert.Equal(t, int32(1), atomic.LoadInt32(&dt.pendingUpdaterTriggers),
		"requeue during initialization should increment the in-flight trigger counter")

	<-dt.serviceUpdaterTrigger // worker consumes the follow-up trigger
	su.processBatch()
	assert.Equal(t, int32(0), atomic.LoadInt32(&dt.pendingUpdaterTriggers),
		"requeue + processBatch should net zero (no counter poisoning)")
}

// TestServiceUpdaterProcessBatchSkipsParkedService verifies that a service parked after a
// non-retryable creation error (CreationFailedTerminal) is not re-dispatched, preventing
// an infinite retry loop on deterministic (invalid-spec) failures.
func TestServiceUpdaterProcessBatchSkipsParkedService(t *testing.T) {
	dt := newTestDiffTracker()
	dt.pendingServiceOps["svc-lb"] = &ServiceOperationState{
		ServiceName:            "svc-lb",
		Config:                 NewInboundServiceConfig("svc-lb", nil),
		State:                  StateNotStarted,
		CreationFailedTerminal: true,
	}
	su := newTestServiceUpdater(dt)

	su.processBatch()

	assert.Equal(t, StateNotStarted, dt.pendingServiceOps["svc-lb"].State,
		"parked service must not be transitioned/dispatched")
	assert.Len(t, dt.serviceUpdaterTrigger, 0, "parked service must not enqueue further work")
}

// TestCreateInboundService_StatusUpdateFailureRetriesInsteadOfFalseSuccess drives createInboundService
// with all Azure steps succeeding but the Service-status patch (Step 5) returning a transient non-409
// error. Because the load balancer would otherwise appear permanently pending, the op must report
// failure so the existing retry path re-runs (the Azure resources are idempotent), rather than
// reporting success and moving to StateCreated with an empty Ingress.
func TestCreateInboundService_StatusUpdateFailureRetriesInsteadOfFalseSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Pre-load the K8s Service WITH the SGW + LB finalizers so addServiceGatewayFinalizer
	// short-circuits on the Get (no Patch needed) — this isolates the Patch reactor below to
	// the Step 5 status patch only.
	svc := &v1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc-status", Namespace: "default", UID: "uid-status",
			Finalizers: []string{ServiceGatewayServiceCleanupFinalizer, servicehelper.LoadBalancerCleanupFinalizer},
		},
		Spec: v1.ServiceSpec{Type: v1.ServiceTypeLoadBalancer},
	}
	kube := fake.NewSimpleClientset(svc)
	// Force every Service patch to fail with a generic (non-409, non-NotFound) transient error.
	// retry.RetryOnConflict only retries on Conflict, so this propagates as a hard error.
	kube.PrependReactor("patch", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("transient apiserver patch error")
	})

	f := mock_azclient.NewMockClientFactory(ctrl)
	mockPIP := mock_publicipaddressclient.NewMockInterface(ctrl)
	mockLB := mock_loadbalancerclient.NewMockInterface(ctrl)
	mockSGW := mock_servicegatewayclient.NewMockInterface(ctrl)
	f.EXPECT().GetPublicIPAddressClient().Return(mockPIP).AnyTimes()
	f.EXPECT().GetLoadBalancerClient().Return(mockLB).AnyTimes()
	f.EXPECT().GetServiceGatewayClient().Return(mockSGW).AnyTimes()

	mockPIP.EXPECT().Get(gomock.Any(), "rg", "uid-status-lb-pip", nil).Return(nil, notFoundError()).Times(1)
	// PIP returns a populated response so pipIPAddress is non-empty and Step 5 actually runs.
	mockPIP.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "uid-status-lb-pip", gomock.Any()).Return(
		&armnetwork.PublicIPAddress{
			Name: ptr.To("uid-status-lb-pip"),
			Properties: &armnetwork.PublicIPAddressPropertiesFormat{
				IPAddress: ptr.To("10.1.2.3"),
			},
		}, nil)
	mockLB.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "uid-status-lb", gomock.Any()).Return(nil, nil)
	mockSGW.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil)

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.kubeClient = kube
	dt.networkClientFactory = f
	serviceName := inboundServiceName("uid-status")
	dt.pendingServiceOps[serviceName] = &ServiceOperationState{
		ServiceName: serviceName,
		Config:      NewInboundServiceConfig(serviceName, makeInboundConfig(80)),
		State:       StateCreationInProgress,
		InFlightConfig: func() *ServiceConfig {
			c := NewInboundServiceConfig(serviceName, makeInboundConfig(80))
			return &c
		}(),
	}

	var gotSuccess *bool
	var gotErr error
	su := newTestServiceUpdater(dt)
	su.onComplete = func(serviceName string, ok bool, err error) {
		b := ok
		gotSuccess = &b
		gotErr = err
		// Route through the engine completion to drive the StateCreated transition.
		dt.OnServiceCreationComplete(serviceName, ok, err)
	}

	su.createInboundService(serviceName, makeInboundConfig(80), "corr-status")

	if assert.NotNil(t, gotSuccess, "onComplete must be called") {
		assert.False(t, *gotSuccess, "a status-patch failure must fail the op, not report success")
	}
	if assert.Error(t, gotErr, "the status-patch failure must be propagated") {
		assert.Contains(t, gotErr.Error(), "failed to update service status with external IP")
	}

	op := dt.pendingServiceOps[serviceName]
	if assert.NotNil(t, op, "op must remain tracked") {
		assert.Equal(t, StateNotStarted, op.State, "a status-patch failure must reset the op for retry, not promote it to StateCreated")
		assert.Equal(t, 1, op.RetryCount, "a status-patch failure must schedule a retry")
	}

	// The status patch failed, so Ingress stays empty for this attempt; the scheduled retry repopulates it.
	got, err := kube.CoreV1().Services("default").Get(context.Background(), "svc-status", metav1.GetOptions{})
	assert.NoError(t, err)
	assert.Empty(t, got.Status.LoadBalancer.Ingress)
}

// TestCreateInboundService_PopulatesIngressOnSuccess confirms the success path writes the allocated
// public IP into Service.Status.LoadBalancer.Ingress and promotes the op to StateCreated, so a later
// retry caused by a transient status failure eventually surfaces the external IP.
func TestCreateInboundService_PopulatesIngressOnSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	svc := &v1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc-status-ok", Namespace: "default", UID: "uid-status-ok",
			Finalizers: []string{ServiceGatewayServiceCleanupFinalizer, servicehelper.LoadBalancerCleanupFinalizer},
		},
		Spec: v1.ServiceSpec{Type: v1.ServiceTypeLoadBalancer},
	}
	kube := fake.NewSimpleClientset(svc)

	f := mock_azclient.NewMockClientFactory(ctrl)
	mockPIP := mock_publicipaddressclient.NewMockInterface(ctrl)
	mockLB := mock_loadbalancerclient.NewMockInterface(ctrl)
	mockSGW := mock_servicegatewayclient.NewMockInterface(ctrl)
	f.EXPECT().GetPublicIPAddressClient().Return(mockPIP).AnyTimes()
	f.EXPECT().GetLoadBalancerClient().Return(mockLB).AnyTimes()
	f.EXPECT().GetServiceGatewayClient().Return(mockSGW).AnyTimes()

	mockPIP.EXPECT().Get(gomock.Any(), "rg", "uid-status-ok-lb-pip", nil).Return(nil, notFoundError()).Times(1)
	mockPIP.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "uid-status-ok-lb-pip", gomock.Any()).Return(
		&armnetwork.PublicIPAddress{
			Name:       ptr.To("uid-status-ok-lb-pip"),
			Properties: &armnetwork.PublicIPAddressPropertiesFormat{IPAddress: ptr.To("10.1.2.3")},
		}, nil)
	mockLB.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "uid-status-ok-lb", gomock.Any()).Return(nil, nil)
	mockSGW.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil)

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.kubeClient = kube
	dt.networkClientFactory = f
	serviceName := inboundServiceName("uid-status-ok")
	dt.pendingServiceOps[serviceName] = &ServiceOperationState{
		ServiceName: serviceName,
		Config:      NewInboundServiceConfig(serviceName, makeInboundConfig(80)),
		State:       StateCreationInProgress,
		InFlightConfig: func() *ServiceConfig {
			c := NewInboundServiceConfig(serviceName, makeInboundConfig(80))
			return &c
		}(),
	}

	var gotSuccess *bool
	su := newTestServiceUpdater(dt)
	su.onComplete = func(serviceName string, ok bool, err error) {
		b := ok
		gotSuccess = &b
		dt.OnServiceCreationComplete(serviceName, ok, err)
	}

	su.createInboundService(serviceName, makeInboundConfig(80), "corr-status-ok")

	if assert.NotNil(t, gotSuccess, "onComplete must be called") {
		assert.True(t, *gotSuccess, "a create with a successful status patch must report success")
	}
	op := dt.pendingServiceOps[serviceName]
	if assert.NotNil(t, op, "op must remain tracked") {
		assert.Equal(t, StateCreated, op.State, "a successful create must promote the op to StateCreated")
	}

	got, err := kube.CoreV1().Services("default").Get(context.Background(), "svc-status-ok", metav1.GetOptions{})
	assert.NoError(t, err)
	if assert.Len(t, got.Status.LoadBalancer.Ingress, 1, "the allocated IP must be written to the Service status") {
		assert.Equal(t, "10.1.2.3", got.Status.LoadBalancer.Ingress[0].IP)
	}
}

func TestCreateInboundService_UnownedPublicIPRetriesAfterRemoval(t *testing.T) {
	ctrl := gomock.NewController(t)
	svc := &v1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "pip-ownership", Namespace: "default", UID: "uid-pip-ownership"},
		Spec:       v1.ServiceSpec{Type: v1.ServiceTypeLoadBalancer},
	}
	kube := fake.NewSimpleClientset(svc)
	serviceName := inboundServiceName(string(svc.UID))
	pipName := PublicIPName(serviceName)
	factory := mock_azclient.NewMockClientFactory(ctrl)
	pipClient := mock_publicipaddressclient.NewMockInterface(ctrl)
	factory.EXPECT().GetPublicIPAddressClient().Return(pipClient).AnyTimes()
	existing := &armnetwork.PublicIPAddress{
		Name: ptr.To(pipName), Etag: ptr.To(`W/"external"`),
		Tags: map[string]*string{"team": ptr.To("customer")},
	}
	pipClient.EXPECT().Get(gomock.Any(), "rg", pipName, nil).Return(existing, nil).Times(1)

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.kubeClient = kube
	dt.networkClientFactory = factory
	config := makeInboundConfig(80)
	serviceConfig := NewInboundServiceConfig(serviceName, config)
	dt.pendingServiceOps[serviceName] = &ServiceOperationState{
		ServiceName: serviceName, Config: serviceConfig, State: StateCreationInProgress, InFlightConfig: &serviceConfig,
	}
	updater := newTestServiceUpdater(dt)
	completions := 0
	var succeeded bool
	var completionErr error
	updater.onComplete = func(id string, success bool, err error) {
		completions++
		succeeded, completionErr = success, err
		dt.OnServiceCreationComplete(id, success, err)
	}

	updater.createInboundService(serviceName, config, "corr")

	assert.Equal(t, 1, completions)
	assert.False(t, succeeded)
	assert.ErrorContains(t, completionErr, "not marked as CCM-managed")
	assert.False(t, isEgressRejected(completionErr))
	assert.False(t, isTerminalError(completionErr))
	assert.False(t, ownsPublicIP(existing))
	assert.False(t, dt.NRPResources.LoadBalancers.Has(serviceName))
	op := dt.pendingServiceOps[serviceName]
	assert.Equal(t, StateNotStarted, op.State)
	assert.Equal(t, 1, op.RetryCount)
	assert.False(t, op.CreationRejected)
	assert.False(t, op.NextRetryAt.IsZero())
	current, err := kube.CoreV1().Services(svc.Namespace).Get(context.Background(), svc.Name, metav1.GetOptions{})
	if !assert.NoError(t, err) {
		return
	}
	assert.Empty(t, current.Status.LoadBalancer.Ingress)
	assert.Contains(t, current.Finalizers, ServiceGatewayServiceCleanupFinalizer)

	pipClient.EXPECT().Get(gomock.Any(), "rg", pipName, nil).Return(nil, notFoundError()).Times(1)
	pipClient.EXPECT().CreateOrUpdate(gomock.Any(), "rg", pipName, gomock.Any()).
		DoAndReturn(func(_ context.Context, _, _ string, pip armnetwork.PublicIPAddress) (*armnetwork.PublicIPAddress, error) {
			assert.True(t, ownsPublicIP(&pip))
			pip.Properties.IPAddress = ptr.To("192.0.2.10")
			return &pip, nil
		}).Times(1)
	lbClient := mock_loadbalancerclient.NewMockInterface(ctrl)
	sgwClient := mock_servicegatewayclient.NewMockInterface(ctrl)
	factory.EXPECT().GetLoadBalancerClient().Return(lbClient).AnyTimes()
	factory.EXPECT().GetServiceGatewayClient().Return(sgwClient).AnyTimes()
	lbClient.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).Return(nil, nil).Times(1)
	sgwClient.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)
	op.State = StateCreationInProgress
	op.InFlightConfig = &serviceConfig
	op.NextRetryAt = time.Time{}

	updater.createInboundService(serviceName, config, "corr")

	assert.Equal(t, 2, completions)
	assert.True(t, succeeded)
	assert.NoError(t, completionErr)
	assert.Equal(t, StateCreated, op.State)
	assert.Equal(t, 0, op.RetryCount)
	current, err = kube.CoreV1().Services(svc.Namespace).Get(context.Background(), svc.Name, metav1.GetOptions{})
	if assert.NoError(t, err) && assert.Len(t, current.Status.LoadBalancer.Ingress, 1) {
		assert.Equal(t, "192.0.2.10", current.Status.LoadBalancer.Ingress[0].IP)
	}
}

// TestCreateInboundServiceClearsBuffersWhenServiceGone verifies that aborting createInboundService
// because the Service no longer exists also drops the endpoints and pods buffered for its in-flight
// creation, so they do not leak until the next restart.
func TestCreateInboundServiceClearsBuffersWhenServiceGone(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	serviceName := inboundServiceName("11111111-1111-1111-1111-111111111111")
	dt := newTestDiffTracker()
	dt.kubeClient = fake.NewSimpleClientset() // empty: getServiceBySGWName returns a typed NotFound
	dt.networkClientFactory = mock_azclient.NewMockClientFactory(ctrl)

	dt.pendingServiceOps[serviceName] = &ServiceOperationState{ServiceName: serviceName, State: StateCreationInProgress}
	dt.pendingEndpoints[serviceName] = []PendingEndpointUpdate{{PodIPToNodeIP: map[string]string{"10.244.0.1": "10.0.0.1"}}}
	dt.pendingPods[serviceName] = []PendingPodUpdate{{PodKey: "ns/p", Location: "10.0.0.1", Address: "10.244.0.1"}}

	su := NewServiceUpdater(context.Background(), dt, func(string, bool, error) {}, dt.GetServiceUpdaterTrigger())
	su.createInboundService(serviceName, &InboundConfig{}, "corr")

	dt.mu.Lock()
	defer dt.mu.Unlock()
	if _, ok := dt.pendingServiceOps[serviceName]; ok {
		t.Fatalf("aborted create must drop the service operation")
	}
	if _, ok := dt.pendingEndpoints[serviceName]; ok {
		t.Fatalf("aborted create must drop buffered endpoints")
	}
	if _, ok := dt.pendingPods[serviceName]; ok {
		t.Fatalf("aborted create must drop buffered pods")
	}
}

// ---------------------------------------------------------------------------------------------
// Outbound (egress) lifecycle.
//
// deleteOutboundService is the most destructive operation in the feature: it disassociates the NAT
// Gateway from the ServiceGateway, unregisters it from NRP, deletes the NAT Gateway and its Public
// IP, and only then releases the last-pod finalizers holding egress pods - and therefore node
// drains and namespace deletions - open. Every failing step must report failure and retain NRP
// state so the operation is retried instead of leaking the Azure resource.
// ---------------------------------------------------------------------------------------------

// outboundMocks bundles the clients deleteOutboundService/createOutboundService drive.
type outboundMocks struct {
	factory *mock_azclient.MockClientFactory
	sgw     *mock_servicegatewayclient.MockInterface
	nat     *mock_natgatewayclient.MockInterface
	pip     *mock_publicipaddressclient.MockInterface
}

func newOutboundMocks(ctrl *gomock.Controller) *outboundMocks {
	m := &outboundMocks{
		factory: mock_azclient.NewMockClientFactory(ctrl),
		sgw:     mock_servicegatewayclient.NewMockInterface(ctrl),
		nat:     mock_natgatewayclient.NewMockInterface(ctrl),
		pip:     mock_publicipaddressclient.NewMockInterface(ctrl),
	}
	m.factory.EXPECT().GetServiceGatewayClient().Return(m.sgw).AnyTimes()
	m.factory.EXPECT().GetNatGatewayClient().Return(m.nat).AnyTimes()
	m.factory.EXPECT().GetPublicIPAddressClient().Return(m.pip).AnyTimes()
	return m
}

func (m *outboundMocks) expectOwnedPublicIPs(identity string, calls int) {
	ips, _, _ := buildOutboundServiceResources(identity, baseEgressConfig(true), testConfig())
	for _, ip := range ips {
		ip.Etag = ptr.To(`W/"pip-version"`)
		ip.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
		m.pip.EXPECT().Get(gomock.Any(), "rg", *ip.Name, nil).Return(&ip, nil).Times(calls)
	}
}

func expectAttachedPublicIPs(client *mock_publicipaddressclient.MockInterface, ips []armnetwork.PublicIPAddress, natID *string) {
	for i := range ips {
		ip := &ips[i]
		ip.Properties.NatGateway = &armnetwork.NatGateway{ID: natID}
		ip.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
		client.EXPECT().Get(gomock.Any(), "rg", *ip.Name, nil).Return(ip, nil)
	}
}

func (m *outboundMocks) expectNoManagedOutboundResources(identity string, calls int) {
	m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(nil, notFoundError()).Times(calls)
	for _, name := range OutboundPublicIPNames(identity) {
		m.pip.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(nil, notFoundError()).Times(calls)
	}
}

// expectNoDisassociation makes Step 1 of deleteOutboundService a clean no-op: the ServiceGateway
// reports no matching service and the NAT Gateway is already gone.
func (m *outboundMocks) expectNoDisassociation() {
	m.sgw.EXPECT().GetServices(gomock.Any(), gomock.Any(), gomock.Any()).
		Return([]*armnetwork.ServiceGatewayService{}, nil).AnyTimes()
	m.nat.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, notFoundError()).AnyTimes()
}

func newOutboundDiffTracker(serviceName string, m *outboundMocks, kube *fake.Clientset) *DiffTracker {
	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.networkClientFactory = m.factory
	if kube != nil {
		dt.kubeClient = kube
	}
	dt.NRPResources.NATGateways = utilsets.NewString(serviceName)
	dt.pendingServiceOps[serviceName] = &ServiceOperationState{
		ServiceName: serviceName, Config: NewOutboundServiceConfig(serviceName, nil), State: StateDeletionInProgress,
	}
	return dt
}

// outboundCompletion records the completion callback. It is mutex-guarded because processBatch can
// dispatch several operations concurrently, so more than one worker may report into it.
type outboundCompletion struct {
	mu      sync.Mutex
	called  bool
	success bool
	err     error
}

func (c *outboundCompletion) record(success bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.called, c.success, c.err = true, success, err
}

func (c *outboundCompletion) result() (called, success bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.called, c.success, c.err
}

func outboundUpdater(dt *DiffTracker, got *outboundCompletion) *ServiceUpdater {
	return &ServiceUpdater{
		diffTracker: dt,
		onComplete: func(_ string, success bool, err error) {
			got.record(success, err)
		},
		trigger:   dt.serviceUpdaterTrigger,
		ctx:       context.Background(),
		semaphore: make(chan struct{}, 10),
		activeOps: make(map[string]bool),
	}
}

func assertOutboundRegistrationOrder(t *testing.T, dt *DiffTracker, identity string) {
	t.Helper()
	assert.False(t, dt.NRPResources.NATGateways.Has(identity), "registration must precede publication")
	unlocked := dt.mu.TryLock()
	assert.True(t, unlocked, "registration must not hold the state lock")
	if unlocked {
		dt.mu.Unlock()
	}
}

func assertOutboundCreationOrder(t *testing.T, updater *ServiceUpdater, identity string, operationCtx *context.Context, rec *record.FakeRecorder, wantBinding bool) func() {
	t.Helper()
	callbacks := 0
	onComplete := updater.onComplete
	updater.onComplete = func(serviceName string, success bool, err error) {
		callbacks++
		assert.Equal(t, identity, serviceName)
		assert.Equal(t, success, err == nil)
		assert.Equal(t, success, updater.diffTracker.NRPResources.NATGateways.Has(identity))
		assert.Equal(t, wantBinding, updater.diffTracker.byoNATGatewayID(identity) != "", "binding disposition follows the callback")
		if assert.NotNil(t, *operationCtx) {
			assert.NoError(t, (*operationCtx).Err(), "context cancellation follows completion")
		}
		assert.Len(t, rec.Events, wantedCalls(wantBinding && success), "events must precede completion")
		onComplete(serviceName, success, err)
	}
	return func() {
		t.Helper()
		assert.Equal(t, 1, callbacks)
		if assert.NotNil(t, *operationCtx) {
			assert.ErrorIs(t, (*operationCtx).Err(), context.Canceled)
		}
		if !wantBinding {
			assert.Empty(t, updater.diffTracker.byoNATGatewayID(identity))
			assert.Empty(t, rec.Events)
		}
	}
}

// TestServiceUpdaterDeleteOutboundService_HappyPath asserts the exact Azure teardown sequence and
// that NRP state is only cleared once every step succeeded.
// TestGuardDeleteOutboundService_RemovesLastPodFinalizerOnlyAfterNATGatewayDeletion pins the
// ordering that the whole egress teardown design rests on: the last pod's cleanup finalizer must
// not be released until the NAT Gateway is actually gone from Azure.
//
// Releasing it first hands the pod (and its IP) back to Kubernetes while NRP still routes that IP
// through a live NAT Gateway, which is exactly the stranding the finalizer exists to prevent.
//
// Every other last-pod test hand-calls RemoveLastPodFinalizers, so none of them observes the
// ordering; this drives the real deleteOutboundService and asserts, from inside the NAT delete
// call itself, that the finalizer is still attached at that moment.
func TestGuardDeleteOutboundService_RemovesLastPodFinalizerOnlyAfterNATGatewayDeletion(t *testing.T) {
	const (
		serviceName = "egress-ordering-natgw"
		podNS       = "default"
		podName     = "egress-last-pod"
		podUID      = "pod-uid-1"
		podKey      = podNS + "/" + podName
	)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:       podName,
			Namespace:  podNS,
			UID:        types.UID(podUID),
			Finalizers: []string{ServiceGatewayPodCleanupFinalizer},
		},
	}
	kube := fake.NewSimpleClientset(pod)

	m := newOutboundMocks(ctrl)
	m.expectNoDisassociation()
	m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)

	// Captured at the instant the NAT Gateway delete runs.
	var finalizerHeldDuringNATDelete bool
	m.nat.EXPECT().Delete(gomock.Any(), "rg", serviceName).DoAndReturn(func(ctx context.Context, _, _ string) error {
		live, err := kube.CoreV1().Pods(podNS).Get(ctx, podName, metav1.GetOptions{})
		if err == nil {
			finalizerHeldDuringNATDelete = hasPodFinalizer(live)
		}
		return nil
	}).Times(1)

	m.expectOwnedPublicIPs(serviceName, 1)
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPName(serviceName)).Return(nil).Times(1)
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPNameV6(serviceName)).Return(nil).Times(1)

	dt := newOutboundDiffTracker(serviceName, m, kube)
	dt.pendingPodDeletions[podKey] = &PendingPodDeletion{
		Namespace:   podNS,
		Name:        podName,
		UID:         podUID,
		ServiceName: serviceName,
		Addresses:   []string{"10.244.0.5"},
		IsLastPod:   true,
	}

	got := &outboundCompletion{}
	outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")

	called, success, completionErr := got.result()
	assert.True(t, called)
	assert.True(t, success, "a fully successful teardown must report success: %v", completionErr)

	assert.True(t, finalizerHeldDuringNATDelete,
		"the last pod must still carry its cleanup finalizer while the NAT Gateway is being deleted")

	live, err := kube.CoreV1().Pods(podNS).Get(context.Background(), podName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.False(t, hasPodFinalizer(live),
		"the last pod's finalizer must be released once the NAT Gateway is gone")
}

// TestGuardDeleteOutboundService_FinalizerRemovalFailureReportsFailure pins the other half of the
// contract: if the finalizer sweep cannot complete, the delete must be reported as failed so it is
// retried (the NAT/PIP deletes are idempotent on 404). Reporting success would drop the operation
// while the pod stays stuck Terminating forever.
func TestGuardDeleteOutboundService_FinalizerRemovalFailureReportsFailure(t *testing.T) {
	const (
		serviceName = "egress-ordering-fail-natgw"
		podNS       = "default"
		podName     = "egress-last-pod"
		podUID      = "pod-uid-2"
	)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	kube := fake.NewSimpleClientset(&v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:       podName,
			Namespace:  podNS,
			UID:        types.UID(podUID),
			Finalizers: []string{ServiceGatewayPodCleanupFinalizer},
		},
	})
	// Every attempt to strip the finalizer fails, exhausting the retry budget.
	kube.PrependReactor("update", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver down")
	})

	m := newOutboundMocks(ctrl)
	m.expectNoDisassociation()
	m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)
	m.nat.EXPECT().Delete(gomock.Any(), "rg", serviceName).Return(nil).Times(1)
	m.expectOwnedPublicIPs(serviceName, 1)
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPName(serviceName)).Return(nil).Times(1)
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPNameV6(serviceName)).Return(nil).Times(1)

	dt := newOutboundDiffTracker(serviceName, m, kube)
	dt.pendingPodDeletions[podNS+"/"+podName] = &PendingPodDeletion{
		Namespace:   podNS,
		Name:        podName,
		UID:         podUID,
		ServiceName: serviceName,
		Addresses:   []string{"10.244.0.5"},
		IsLastPod:   true,
	}

	got := &outboundCompletion{}
	outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")

	called, success, completionErr := got.result()
	assert.True(t, called)
	assert.False(t, success,
		"a delete whose last-pod finalizer sweep failed must be reported as failed so it retries")
	assert.Error(t, completionErr)
}

func TestServiceUpdaterDeleteOutboundService_HappyPath(t *testing.T) {
	const serviceName = "egress-a-natgw"
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	m := newOutboundMocks(ctrl)
	m.expectNoDisassociation()
	m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)
	m.nat.EXPECT().Delete(gomock.Any(), "rg", serviceName).Return(nil).Times(1)
	m.expectOwnedPublicIPs(serviceName, 1)
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPName(serviceName)).Return(nil).Times(1)
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPNameV6(serviceName)).Return(nil).Times(1)

	dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
	got := &outboundCompletion{}
	outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")

	called, success, completionErr := got.result()
	assert.True(t, called)
	assert.True(t, success, "a fully successful teardown must report success: %v", completionErr)
	assert.False(t, dt.NRPResources.NATGateways.Has(serviceName),
		"NRP NAT Gateway state must be cleared after a successful delete")
}

// TestServiceUpdaterDeleteOutboundService_StepFailuresRetain covers every failing Azure step. Each
// must report failure so the operation is retried, and must NOT clear the NRP entry - clearing it
// would make the retried delete a no-op and leak the Azure resource while the pod finalizer stays.
func TestServiceUpdaterDeleteOutboundService_StepFailuresRetain(t *testing.T) {
	const serviceName = "egress-b-natgw"
	boom := errors.New("ARM failure")

	for _, tc := range []struct {
		name                       string
		unregister, natDel, pipDel error
	}{
		{name: "ServiceGateway unregister fails", unregister: boom},
		{name: "NAT Gateway delete fails", natDel: boom},
		{name: "Public IP delete fails", pipDel: boom},
		{name: "every step fails", unregister: boom, natDel: boom, pipDel: boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			m := newOutboundMocks(ctrl)
			m.expectNoDisassociation()
			m.sgw.EXPECT().UpdateServices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(tc.unregister).AnyTimes()
			m.nat.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Return(tc.natDel).AnyTimes()
			m.expectOwnedPublicIPs(serviceName, 1)
			m.pip.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Return(tc.pipDel).AnyTimes()

			dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
			got := &outboundCompletion{}
			outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")

			called, success, completionErr := got.result()
			assert.True(t, called)
			assert.False(t, success, "a failed teardown step must report failure so it is retried")
			assert.Error(t, completionErr)
			assert.True(t, dt.NRPResources.NATGateways.Has(serviceName),
				"NRP state must be retained on failure, otherwise the retry is a no-op and Azure leaks")
		})
	}
}

// TestServiceUpdaterDeleteOutboundService_ToleratesAlreadyDeleted asserts crash-after-delete
// convergence: an already-absent NAT Gateway and Public IP are a successful teardown, not a
// permanent failure that would strand the egress pod finalizer.
func TestServiceUpdaterDeleteOutboundService_ToleratesAlreadyDeleted(t *testing.T) {
	const serviceName = "egress-c-natgw"
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	m := newOutboundMocks(ctrl)
	m.expectNoDisassociation()
	m.sgw.EXPECT().UpdateServices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&azcore.ResponseError{StatusCode: http.StatusNotFound}).AnyTimes()
	m.nat.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Return(notFoundError()).AnyTimes()
	for _, name := range OutboundPublicIPNames(serviceName) {
		m.pip.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(nil, notFoundError()).Times(1)
	}
	m.pip.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

	dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
	got := &outboundCompletion{}
	outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")

	called, success, completionErr := got.result()
	assert.True(t, called)
	assert.True(t, success, "404 on every resource means the teardown is already complete: %v", completionErr)
	assert.False(t, dt.NRPResources.NATGateways.Has(serviceName))
}

func TestServiceUpdaterDeleteOutboundService_RejectedBYOKeepsUnownedPublicIPs(t *testing.T) {
	const egressIdentity = "payments"
	serviceName := outboundServiceName(egressIdentity)
	for _, tc := range []struct {
		name    string
		linkErr error
		tags    map[string]*string
	}{
		{name: "missing gateway and untagged Public IPs"},
		{name: "missing gateway and obsolete inbound marker on Public IPs",
			tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("inbound")}},
		{name: "refused link and old-tagged Public IPs",
			linkErr: &azcore.ResponseError{StatusCode: http.StatusForbidden},
			tags:    map[string]*string{"k8s-azure-egress-identity": ptr.To(egressIdentity)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)
			if tc.linkErr == nil {
				m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).Return(nil, notFoundError()).Times(1)
			} else {
				m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).Return(byoNATGateway(egressIdentity), nil).Times(1)
				m.nat.EXPECT().CreateOrUpdate(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).Return(nil, initialNATPutError(tc.linkErr)).Times(1)
			}
			m.expectNoDisassociation()
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)
			m.nat.EXPECT().Delete(gomock.Any(), "rg", serviceName).Return(notFoundError()).Times(1)
			for _, name := range OutboundPublicIPNames(serviceName) {
				m.pip.EXPECT().Get(gomock.Any(), "rg", name, gomock.Any()).
					Return(&armnetwork.PublicIPAddress{Name: ptr.To(name), ID: ptr.To(testConfig().managedPublicIPID(name)), Tags: tc.tags,
						Properties: &armnetwork.PublicIPAddressPropertiesFormat{ProvisioningState: ptr.To(armnetwork.ProvisioningStateSucceeded)}}, nil).Times(1 + wantedCalls(tc.linkErr != nil))
			}
			m.pip.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

			dt := newTestDiffTracker()
			dt.config = testConfig()
			dt.networkClientFactory = m.factory
			dt.kubeClient = fake.NewSimpleClientset(byoPod(egressIdentity, byoNATGatewayRG))
			created := &outboundCompletion{}
			outboundUpdater(dt, created).createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")
			called, success, err := created.result()
			assert.True(t, called)
			assert.False(t, success)
			assert.True(t, isEgressRejected(err), "%v", err)
			assert.Empty(t, dt.byoNATGatewayID(serviceName))

			deleted := &outboundCompletion{}
			outboundUpdater(dt, deleted).deleteOutboundService(serviceName, "corr")
			called, success, err = deleted.result()
			assert.True(t, called)
			assert.True(t, success, "%v", err)
		})
	}
}

func startBaseEgressCreate(dt *DiffTracker, name string) {
	dt.isInitializing = 1
	dt.pendingServiceOps[name] = &ServiceOperationState{
		ServiceName: name, State: StateCreationInProgress, Config: NewOutboundServiceConfig(name, &OutboundConfig{}),
	}
}

func createdEgressIP(_ context.Context, _, _ string, ip armnetwork.PublicIPAddress) (*armnetwork.PublicIPAddress, error) {
	ip.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
	ip.Etag = ptr.To(`W/"ip-created"`)
	return &ip, nil
}

func createdEgressNAT(_ context.Context, _, _ string, nat armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
	nat.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
	nat.Etag = ptr.To(`W/"nat-created"`)
	return &nat, nil
}

func TestManagedEgressCreationWaitsForCurrentSelector(t *testing.T) {
	const name = "payments-natgw"
	for _, tc := range []string{"selector removed", "families pending", "replacement UID", "changed before completion", "no callback", "provider failure"} {
		t.Run(tc, func(t *testing.T) {
			pod := egressIdleTestPod("member", "payments", "12")
			cached := pod.DeepCopy()
			switch tc {
			case "replacement UID":
				cached.UID = "previous"
			case "provider failure":
			default:
				cached.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup] = "user-rg"
			}
			m := newOutboundMocks(gomock.NewController(t))
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			dt.kubeClient = fake.NewSimpleClientset(pod)
			dt.egressPodInformer = newEgressIdleTestInformer(t, cached)
			dt.AddPodWithUID(name, "test/member", string(pod.UID), pod.Status.HostIP, pod.Status.PodIP)
			op := dt.pendingServiceOps[name]
			op.egressFamiliesPending = tc == "families pending"
			dt.observeEgressConfigPod(cached, false)
			dt.finishEgressVoteSyncLocked()
			refresh := func() {
				assert.NoError(t, dt.egressPodInformer.GetStore().Update(pod))
				dt.observeEgressConfigPod(pod, true)
			}
			calls := 0
			u := NewServiceUpdater(t.Context(), dt, func(key string, ok bool, err error) {
				calls++
				if calls == 1 && tc == "changed before completion" {
					refresh()
				}
				dt.OnServiceCreationComplete(key, ok, err)
			}, dt.serviceUpdaterTrigger)
			defer u.Stop()
			run := func() { u.processBatch(); u.wg.Wait() }
			if tc == "provider failure" {
				m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(nil, errors.New("unavailable"))
			}
			run()
			assert.Equal(t, StateNotStarted, op.State)
			assert.False(t, dt.NRPResources.NATGateways.Has(name))
			assert.False(t, op.waitForEgressVotes)
			assert.Equal(t, wantedCalls(tc == "provider failure"), op.RetryCount)
			if tc != "changed before completion" {
				assert.True(t, op.NextRetryAt.After(time.Now()))
				run()
				assert.Equal(t, 1, calls)
				if tc == "provider failure" {
					deadline := op.NextRetryAt
					refresh()
					assert.Equal(t, deadline, op.NextRetryAt)
					return
				}
				if tc == "no callback" {
					assert.NoError(t, dt.egressPodInformer.GetStore().Update(pod))
					op.NextRetryAt = time.Now().Add(-time.Second)
				} else {
					refresh()
				}
			}

			_, nat, _ := buildOutboundServiceResources(name, egressConfig{IdleTimeoutMinutes: 12, IPv4Count: 1}, dt.config)
			live, err := createdEgressNAT(t.Context(), "rg", name, nat)
			assert.NoError(t, err)
			reads := 1 + wantedCalls(tc == "families pending")
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(live, nil).Times(reads)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
				Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *live.ID)}, nil).Times(reads)
			run()
			assert.Equal(t, 2, calls)
			assert.True(t, dt.NRPResources.NATGateways.Has(name))
			assert.True(t, dt.outboundPodExistsLocked(name, pod.Status.HostIP, pod.Status.PodIP))
		})
	}
}

func TestManagedEgressCreationWaitsForCurrentVote(t *testing.T) {
	const name = "payments-natgw"
	for _, tc := range []struct {
		name, key, value string
	}{
		{"invalid count", consts.PodAnnotationServiceEgressGatewayPublicIPCount, "17"},
		{"changed count", consts.PodAnnotationServiceEgressGatewayPublicIPCount, "2"},
		{"changed IPv6 count", consts.PodAnnotationServiceEgressGatewayPublicIPCountIPv6, "2"},
		{"changed timeout", consts.PodAnnotationServiceEgressGatewayIdleTimeout, "20"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cached := egressIdleTestPod("member", "payments", "12")
			member := cached.DeepCopy()
			member.Annotations[tc.key] = tc.value
			m := newOutboundMocks(gomock.NewController(t))
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			dt.clusterHasIPv6.Store(true)
			dt.kubeClient = fake.NewSimpleClientset(member)
			dt.egressPodInformer = newEgressIdleTestInformer(t, cached)
			seedEgressIdleTestVotes(t, dt)
			dt.AddPodWithUID(name, "test/member", string(member.UID), member.Status.HostIP, member.Status.PodIP)
			op := dt.pendingServiceOps[name]
			u := NewServiceUpdater(t.Context(), dt, dt.OnServiceCreationComplete, dt.serviceUpdaterTrigger)
			defer u.Stop()
			run := func() { u.processBatch(); u.wg.Wait() }

			run()
			assert.True(t, op.NextRetryAt.After(time.Now()))
			assert.Zero(t, op.RetryCount)
			assert.False(t, dt.NRPResources.NATGateways.Has(name))
			assert.Len(t, dt.pendingPods[name], 1)
			vote, err := dt.egressVotes.agreed(name)
			assert.NoError(t, err)
			assert.Equal(t, egressConfig{IdleTimeoutMinutes: 12, IPv4Count: 1, IPv6Count: 1}, vote)

			member.Annotations[tc.key] = " 01 "
			if tc.key == consts.PodAnnotationServiceEgressGatewayIdleTimeout {
				member.Annotations[tc.key] = "012"
			}
			_, err = dt.kubeClient.CoreV1().Pods(member.Namespace).Update(t.Context(), member, metav1.UpdateOptions{})
			assert.NoError(t, err)
			_, nat, _ := buildOutboundServiceResources(name, vote, dt.config)
			live, err := createdEgressNAT(t.Context(), "rg", name, nat)
			assert.NoError(t, err)
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(live, nil)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
				Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *live.ID)}, nil)
			op.NextRetryAt = time.Time{}
			run()
			assert.True(t, dt.NRPResources.NATGateways.Has(name))
			assert.True(t, dt.outboundPodExistsLocked(name, member.Status.HostIP, member.Status.PodIP))
		})
	}
}

func TestManagedEgressCreationUsesCurrentVotes(t *testing.T) {
	const name = "payments-natgw"
	for _, tc := range []struct {
		title          string
		firstCount     string
		recover        bool
		unlinked       bool
		replaceTrigger bool
	}{
		{title: "conflict", firstCount: "2"},
		{title: "invalid", firstCount: "17"},
		{title: "trigger replaced by a pending pod without addresses", firstCount: "2", replaceTrigger: true},
		{title: "interrupted first registration", firstCount: "2", recover: true},
		{title: "first link of tagged NAT", firstCount: "2", unlinked: true},
	} {
		t.Run(tc.title, func(t *testing.T) {
			a, b := egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "PAYMENTS", "12")
			b.Namespace, b.Status.PodIP = "other", "10.0.0.3"
			b.Status.PodIPs = []v1.PodIP{{IP: b.Status.PodIP}}
			key := consts.PodAnnotationServiceEgressGatewayPublicIPCount
			a.Annotations[key], b.Annotations[key] = "3", "3"
			if tc.replaceTrigger {
				a.Annotations[key] = tc.firstCount
			} else {
				b.Annotations[key] = tc.firstCount
			}
			for _, pod := range []*v1.Pod{a, b} {
				pod.Annotations[consts.PodAnnotationServiceEgressGatewayPublicIPCountIPv6] = "2"
			}
			m := newOutboundMocks(gomock.NewController(t))
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			dt.kubeClient = fake.NewSimpleClientset(a, b)
			dt.clusterHasIPv6.Store(true)
			dt.egressPodInformer = newEgressIdleTestInformer(t, a, b)
			dt.AddPodWithUID(name, "test/a", string(a.UID), a.Status.HostIP, a.Status.PodIP)
			dt.AddPodWithUID(name, "other/b", string(b.UID), b.Status.HostIP, b.Status.PodIP)
			op := dt.pendingServiceOps[name]
			u := newTestServiceUpdater(dt)
			completions := 0
			u.onComplete = func(name string, success bool, err error) {
				completions++
				dt.OnServiceCreationComplete(name, success, err)
			}
			run := func() { u.processBatch(); u.wg.Wait() }
			rec := record.NewFakeRecorder(32)
			dt.SetEventRecorder(rec)
			dt.observeEgressConfigPod(a, false)
			run()
			assert.Zero(t, completions, "no dispatch before handler sync")
			assert.True(t, op.waitForEgressVotes)
			dt.observeEgressConfigPod(b, false)
			dt.finishEgressVoteSyncLocked()
			run()
			run()
			assert.Equal(t, 1, completions, "a blocked create must not run again on unrelated triggers")
			assert.True(t, op.waitForEgressVotes)
			assert.Equal(t, StateNotStarted, op.State)
			assert.Zero(t, op.RetryCount)
			assert.Len(t, dt.pendingPods[name], 2)
			reason := consts.ServiceEgressGatewayReasonConfigConflict
			if tc.firstCount == "17" {
				reason = consts.ServiceEgressGatewayReasonInvalidConfig
			}
			assert.Contains(t, strings.Join(drainEvents(rec), " "), reason)
			assert.False(t, dt.NRPResources.NATGateways.Has(name))

			var live *armnetwork.NatGateway
			if tc.recover || tc.unlinked {
				ips, nat, _ := buildOutboundServiceResources(name, baseEgressConfig(tc.recover), dt.config)
				if tc.unlinked {
					nat.Properties.ServiceGateway = nil
				}
				live, _ = createdEgressNAT(t.Context(), "rg", name, nat)
				for _, ip := range ips {
					ip.Properties.NatGateway = &armnetwork.NatGateway{ID: live.ID}
					ip.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
					m.pip.EXPECT().Get(gomock.Any(), "rg", *ip.Name, nil).Return(&ip, nil)
				}
				m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(live, nil).Times(2)
			} else {
				m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(nil, notFoundError()).Times(2)
			}
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(3)
			for _, suffix := range []string{"-pip", "-pip-2", "-pip-3", "-pip-v6", "-pip-v6-2"} {
				if (tc.recover && (suffix == "-pip" || suffix == "-pip-v6")) || (tc.unlinked && suffix == "-pip") {
					continue
				}
				m.pip.EXPECT().Get(gomock.Any(), "rg", name+suffix, nil).Return(nil, notFoundError()).Times(2)
				m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name+suffix, gomock.Any()).DoAndReturn(createdEgressIP)
			}
			put := m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).DoAndReturn(
				func(ctx context.Context, rg, id string, nat armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					assert.Equal(t, int32(12), *nat.Properties.IdleTimeoutInMinutes)
					assert.Len(t, nat.Properties.PublicIPAddresses, 3)
					assert.Len(t, nat.Properties.PublicIPAddressesV6, 2)
					assert.Equal(t, dt.config.ServiceGatewayResourceID(), natGatewayServiceGatewayID(&nat))
					if live != nil {
						assert.Equal(t, *live.Etag, *nat.Etag)
						assert.Equal(t, *live.Properties.PublicIPAddresses[0].ID, *nat.Properties.PublicIPAddresses[0].ID)
					}
					assert.False(t, dt.NRPResources.NATGateways.Has(name))
					return createdEgressNAT(ctx, rg, id, nat)
				}).Times(1)
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).After(put).Return(nil)
			if tc.replaceTrigger {
				next := a.DeepCopy()
				next.UID = "replacement"
				next.Status = v1.PodStatus{Phase: v1.PodPending}
				pods := dt.kubeClient.CoreV1().Pods(a.Namespace)
				assert.NoError(t, pods.Delete(t.Context(), a.Name, metav1.DeleteOptions{}))
				_, err := pods.Create(t.Context(), next, metav1.CreateOptions{})
				assert.NoError(t, err)
				assert.NoError(t, dt.egressPodInformer.GetStore().Update(next))
				dt.observeEgressConfigPod(next, false)
				dt.reconcileEgressPodUpdate(a, next)
			} else {
				current := b.DeepCopy()
				current.Annotations[key] = "03"
				assert.NoError(t, dt.egressPodInformer.GetStore().Update(current))
				dt.observeEgressConfigPod(current, false)
			}
			assert.False(t, op.waitForEgressVotes)
			run()
			assert.Equal(t, 2, completions, "agreement wakes exactly one create")
			assert.True(t, dt.NRPResources.NATGateways.Has(name))
			assert.Empty(t, dt.pendingPods[name])
			assert.Equal(t, StateUpdateInProgress, op.State)
			assert.Equal(t, egressIPSlots{7, 3}, op.egressIPs)
		})
	}
}

func TestManagedEgressRetainsPartialProgress(t *testing.T) {
	const name = "payments-natgw"
	key := consts.PodAnnotationServiceEgressGatewayPublicIPCount
	for _, target := range []string{"1", "2", "3"} {
		t.Run("resume-"+target, func(t *testing.T) {
			a, b := egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "payments", "12")
			a.Annotations[key], b.Annotations[key] = "3", "3"
			m := newOutboundMocks(gomock.NewController(t))
			dt := newOutboundDiffTracker(name, m, nil)
			op := dt.pendingServiceOps[name]
			op.State = StateCreated
			dt.egressPodInformer = newEgressIdleTestInformer(t, a, b)
			seedEgressIdleTestVotes(t, dt)
			rec := record.NewFakeRecorder(32)
			dt.SetEventRecorder(rec)
			u := newTestServiceUpdater(dt)
			u.onComplete = dt.OnServiceCreationComplete
			run := func() {
				op.NextRetryAt = time.Time{}
				u.processBatch()
				u.wg.Wait()
			}
			ips, live, _ := buildOutboundServiceResources(name, egressConfig{IdleTimeoutMinutes: 12, IPv4Count: 1}, dt.config)
			live.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			live.Etag = ptr.To("original")
			ips[0].Properties.NatGateway = &armnetwork.NatGateway{ID: live.ID}
			ips[0].Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			reads := 3 + wantedCalls(target != "3")
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&live, nil).Times(reads)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *live.ID)}, nil).Times(reads)
			m.pip.EXPECT().Get(gomock.Any(), "rg", name+"-pip", nil).Return(&ips[0], nil).Times(1 + wantedCalls(target != "1"))
			m.pip.EXPECT().Get(gomock.Any(), "rg", name+"-pip-2", nil).Return(nil, notFoundError()).Times(2)
			var second *armnetwork.PublicIPAddress
			m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name+"-pip-2", gomock.Any()).DoAndReturn(
				func(ctx context.Context, rg, id string, ip armnetwork.PublicIPAddress) (*armnetwork.PublicIPAddress, error) {
					second, _ = createdEgressIP(ctx, rg, id, ip)
					return second, nil
				})
			m.pip.EXPECT().Get(gomock.Any(), "rg", name+"-pip-3", nil).Return(nil, notFoundError()).Times(2)
			m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name+"-pip-3", gomock.Any()).Return(nil, errors.New("quota"))
			dt.queueEgressConfig(name)
			run()
			assert.NotNil(t, second)
			assert.Equal(t, 1, op.RetryCount)
			assert.Len(t, live.Properties.PublicIPAddresses, 1)
			assert.Contains(t, strings.Join(drainEvents(rec), " "), "quota")
			change := func(pod *v1.Pod, value string) {
				current := pod.DeepCopy()
				current.Annotations[key] = value
				assert.NoError(t, dt.egressPodInformer.GetStore().Update(current))
				dt.observeEgressConfigPod(current, false)
			}
			change(b, "1")
			run()
			assert.Equal(t, StateCreated, op.State)
			assert.Contains(t, strings.Join(drainEvents(rec), " "), consts.ServiceEgressGatewayReasonConfigConflict)
			assert.Equal(t, egressIPSlots{7, 0}, op.egressIPs)

			m.pip.EXPECT().Get(gomock.Any(), "rg", name+"-pip-2", nil).Return(second, nil)
			if target == "3" {
				m.pip.EXPECT().Get(gomock.Any(), "rg", name+"-pip-3", nil).Return(nil, notFoundError()).Times(2)
				m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name+"-pip-3", gomock.Any()).DoAndReturn(createdEgressIP)
			} else {
				m.pip.EXPECT().Get(gomock.Any(), "rg", name+"-pip-3", nil).Return(nil, notFoundError())
			}
			if target == "1" {
				m.pip.EXPECT().Delete(gomock.Any(), "rg", name+"-pip-2").Return(nil)
			} else {
				m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).DoAndReturn(
					func(_ context.Context, _, _ string, nat armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
						assert.Equal(t, target, fmt.Sprint(len(nat.Properties.PublicIPAddresses)))
						live = nat
						live.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
						return &live, nil
					})
			}
			change(a, target)
			change(b, target)
			run()
			assert.Equal(t, StateCreated, op.State)
			assert.Contains(t, strings.Join(drainEvents(rec), " "), consts.ServiceEgressGatewayReasonConfigApplied)
		})
	}
}

// TestServiceUpdaterCreateOutboundService_HappyPath asserts the provisioning order (PIP, then NAT
// Gateway, then ServiceGateway registration) and that NRP state is recorded only on success.
func TestServiceUpdaterCreateOutboundService_HappyPath(t *testing.T) {
	const serviceName = "egress-d-natgw"
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	m := newOutboundMocks(ctrl)
	var operationCtx context.Context
	m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).
		DoAndReturn(func(ctx context.Context, _, _ string, _ *string) (*armnetwork.NatGateway, error) {
			operationCtx = ctx
			return nil, notFoundError()
		}).Times(2)
	m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(3)
	m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).Return(nil, notFoundError()).Times(2)
	pipCall := m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", PublicIPName(serviceName), gomock.Any()).
		DoAndReturn(createdEgressIP).Times(1)
	natCall := m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).
		DoAndReturn(createdEgressNAT).Times(1).After(pipCall)
	registrationCall := m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).
		Return(nil).Times(1).After(natCall)

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.networkClientFactory = m.factory
	dt.kubeClient = fake.NewSimpleClientset(byoPod("egress-d", ""))
	startBaseEgressCreate(dt, serviceName)
	rec := record.NewFakeRecorder(10)
	dt.eventRecorder = rec
	registrationCall.Do(func(context.Context, string, string, armnetwork.ServiceGatewayUpdateServicesRequest) {
		assertOutboundRegistrationOrder(t, dt, serviceName)
	})
	got := &outboundCompletion{}
	updater := outboundUpdater(dt, got)
	defer assertOutboundCreationOrder(t, updater, serviceName, &operationCtx, rec, false)()
	updater.createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")

	called, success, completionErr := got.result()
	assert.True(t, called)
	assert.True(t, success, "a fully successful create must report success: %v", completionErr)
	assert.True(t, dt.NRPResources.NATGateways.Has(serviceName),
		"NRP NAT Gateway state must be recorded after a successful create")
}

// TestServiceUpdaterCreateOutboundService_StepFailuresDoNotRecordNRPState covers each failing
// provisioning step. Recording NRP state after a partial create would make the tracker believe NRP
// holds a service it does not, and the diff would never re-create it.
func TestServiceUpdaterCreateOutboundService_StepFailuresDoNotRecordNRPState(t *testing.T) {
	const serviceName = "egress-e-natgw"
	boom := errors.New("ARM failure")

	for _, tc := range []struct {
		name                   string
		pipErr, natErr, sgwErr error
	}{
		{name: "Public IP create fails", pipErr: boom},
		{name: "NAT Gateway create fails", natErr: boom},
		{name: "ServiceGateway registration fails", sgwErr: boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			m := newOutboundMocks(ctrl)
			var operationCtx context.Context
			m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).
				DoAndReturn(func(ctx context.Context, _, _ string, _ *string) (*armnetwork.NatGateway, error) {
					operationCtx = ctx
					return nil, notFoundError()
				}).Times(1 + wantedCalls(tc.pipErr == nil))
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(1 + wantedCalls(tc.pipErr == nil) + wantedCalls(tc.sgwErr != nil))
			m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).Return(nil, notFoundError()).Times(2)
			m.pip.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(ctx context.Context, rg, name string, value armnetwork.PublicIPAddress) (*armnetwork.PublicIPAddress, error) {
					ip, _ := createdEgressIP(ctx, rg, name, value)
					return ip, tc.pipErr
				}).Times(1)
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(ctx context.Context, rg, name string, value armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					nat, _ := createdEgressNAT(ctx, rg, name, value)
					return nat, tc.natErr
				}).Times(wantedCalls(tc.pipErr == nil))
			registrationCall := m.sgw.EXPECT().UpdateServices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(tc.sgwErr).Times(wantedCalls(tc.sgwErr != nil))

			dt := newTestDiffTracker()
			dt.config = testConfig()
			dt.networkClientFactory = m.factory
			dt.kubeClient = fake.NewSimpleClientset(byoPod("egress-e", ""))
			startBaseEgressCreate(dt, serviceName)
			rec := record.NewFakeRecorder(10)
			dt.eventRecorder = rec
			registrationCall.Do(func(context.Context, string, string, armnetwork.ServiceGatewayUpdateServicesRequest) {
				assertOutboundRegistrationOrder(t, dt, serviceName)
			})
			got := &outboundCompletion{}
			updater := outboundUpdater(dt, got)
			defer assertOutboundCreationOrder(t, updater, serviceName, &operationCtx, rec, false)()
			updater.createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")

			called, success, completionErr := got.result()
			assert.True(t, called)
			assert.False(t, success, "a failed create step must report failure so it is retried")
			assert.Error(t, completionErr)
			assert.ErrorIs(t, completionErr, boom)
			assert.False(t, dt.NRPResources.NATGateways.Has(serviceName),
				"a partially created outbound service must not be recorded as present in NRP")
		})
	}
}

// TestServiceUpdaterUpdateInboundService covers the path that applies a spec change to a live
// LoadBalancer. It re-PUTs only the LoadBalancer: the Public IP allocation is independent of the
// rules, and the ServiceGateway registration references the backend pool by an ID that is stable
// across port edits.
func TestServiceUpdaterUpdateInboundService(t *testing.T) {
	serviceName := inboundServiceName("11111111-1111-1111-1111-111111111111")

	validConfig := func() *InboundConfig {
		return &InboundConfig{
			FrontendPorts: []PortMapping{{Port: 80, Protocol: "TCP"}},
			BackendPorts:  []PortMapping{{Port: 8080, Protocol: "TCP"}},
		}
	}

	t.Run("re-PUTs the LoadBalancer and reports success", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		m := newOutboundMocks(ctrl)
		mockLB := mock_loadbalancerclient.NewMockInterface(ctrl)
		m.factory.EXPECT().GetLoadBalancerClient().Return(mockLB).AnyTimes()
		mockLB.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).Return(nil, nil).Times(1)
		// A port-only update must not touch the Public IP or re-register with the ServiceGateway.
		m.pip.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
		m.sgw.EXPECT().UpdateServices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

		dt := newTestDiffTracker()
		dt.config = testConfig()
		dt.networkClientFactory = m.factory
		got := &outboundCompletion{}
		outboundUpdater(dt, got).updateInboundService(serviceName, validConfig(), "corr")

		called, success, completionErr := got.result()
		assert.True(t, called)
		assert.True(t, success, "a successful LoadBalancer update must report success: %v", completionErr)
	})

	t.Run("transient ARM failure is retryable, not terminal", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		m := newOutboundMocks(ctrl)
		mockLB := mock_loadbalancerclient.NewMockInterface(ctrl)
		m.factory.EXPECT().GetLoadBalancerClient().Return(mockLB).AnyTimes()
		mockLB.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, errors.New("boom")).AnyTimes()

		dt := newTestDiffTracker()
		dt.config = testConfig()
		dt.networkClientFactory = m.factory
		got := &outboundCompletion{}
		outboundUpdater(dt, got).updateInboundService(serviceName, validConfig(), "corr")

		called, success, completionErr := got.result()
		assert.True(t, called)
		assert.False(t, success)
		assert.False(t, isTerminalError(completionErr),
			"an ARM failure must stay retryable so the update is re-attempted")
	})

	t.Run("unsupported spec parks instead of retrying forever", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		m := newOutboundMocks(ctrl)
		mockLB := mock_loadbalancerclient.NewMockInterface(ctrl)
		m.factory.EXPECT().GetLoadBalancerClient().Return(mockLB).AnyTimes()
		// The build fails first, so the LoadBalancer must never be PUT with an unsupported spec.
		mockLB.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

		dualStack := validConfig()
		dualStack.IPFamilies = []string{"IPv4", "IPv6"}

		dt := newTestDiffTracker()
		dt.config = testConfig()
		dt.networkClientFactory = m.factory
		got := &outboundCompletion{}
		outboundUpdater(dt, got).updateInboundService(serviceName, dualStack, "corr")

		called, success, completionErr := got.result()
		assert.True(t, called)
		assert.False(t, success)
		assert.True(t, isTerminalError(completionErr),
			"a deterministic spec failure must be terminal so the engine parks instead of looping")
	})
}

// TestServiceUpdaterUpdateInboundService_PortRemovalDropsOnlyThatRule pins the ARM payload for a
// port removal, which is the only way a Service can lose a load-balancing rule: Kubernetes rejects
// a type=LoadBalancer Service with an empty spec.ports, so a Service can never transition to
// "no ports at all" and the rule set can only shrink to a smaller non-empty set.
//
// updateInboundService rebuilds the LoadBalancer from the new config and PUTs it whole, so the
// rules it sends are the complete desired set and the removed port's rule disappears by omission.
// The sibling subtests above assert only that CreateOrUpdate happened, with gomock.Any() for the
// body; that still passes if the stale rule is carried into the payload, which would leave the
// removed port reachable on the frontend IP. This asserts the body itself.
func TestServiceUpdaterUpdateInboundService_PortRemovalDropsOnlyThatRule(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	serviceName := inboundServiceName("22222222-2222-2222-2222-222222222222")

	m := newOutboundMocks(ctrl)
	mockLB := mock_loadbalancerclient.NewMockInterface(ctrl)
	m.factory.EXPECT().GetLoadBalancerClient().Return(mockLB).AnyTimes()

	var puts []armnetwork.LoadBalancer
	mockLB.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).
		DoAndReturn(func(_ context.Context, _, _ string, lb armnetwork.LoadBalancer) (*armnetwork.LoadBalancer, error) {
			puts = append(puts, lb)
			return nil, nil
		}).Times(1)

	// Dropping a port changes only the rule list. Re-allocating the Public IP would move the
	// Service's external address, and re-registering with the ServiceGateway is unnecessary
	// because the backend pool ID the registration points at does not change.
	m.pip.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	m.sgw.EXPECT().UpdateServices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.networkClientFactory = m.factory

	// The Service previously published 80->8080 and 443->8443; 443 has been removed from spec.ports.
	remaining := &InboundConfig{
		FrontendPorts: []PortMapping{{Port: 80, Protocol: "TCP"}},
		BackendPorts:  []PortMapping{{Port: 8080, Protocol: "TCP"}},
	}

	got := &outboundCompletion{}
	outboundUpdater(dt, got).updateInboundService(serviceName, remaining, "corr-port-removal")

	called, success, completionErr := got.result()
	assert.True(t, called)
	assert.True(t, success, "removing a port must report success: %v", completionErr)

	if assert.Len(t, puts, 1, "the update must PUT the LoadBalancer exactly once") &&
		assert.NotNil(t, puts[0].Properties) {
		rules := puts[0].Properties.LoadBalancingRules
		if assert.Len(t, rules, 1, "the PUT must carry only the surviving rule, so the removed one is deleted by omission") {
			assert.Equal(t, "rule-tcp-80", *rules[0].Name)
			assert.Equal(t, int32(80), *rules[0].Properties.FrontendPort)
			assert.Equal(t, int32(8080), *rules[0].Properties.BackendPort)
		}
		for _, rule := range rules {
			assert.NotEqual(t, "rule-tcp-443", *rule.Name,
				"the removed port's rule must not survive in the payload sent to Azure")
		}
		// The frontend and backend pool are the anchors the surviving rule and the ServiceGateway
		// registration reference; a port edit that dropped either would tear down the data path.
		assert.Len(t, puts[0].Properties.FrontendIPConfigurations, 1,
			"a port removal must keep the frontend IP configuration")
		assert.Len(t, puts[0].Properties.BackendAddressPools, 1,
			"a port removal must keep the backend address pool")
	}
}

func egressRegistration(name, natGatewayID string) *armnetwork.ServiceGatewayService {
	return &armnetwork.ServiceGatewayService{
		Name: ptr.To(name),
		Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
			ServiceType:        ptr.To(armnetwork.ServiceTypeOutbound),
			PublicNatGatewayID: ptr.To(natGatewayID),
		},
	}
}

func TestEgressConfigReconcilesAfterRevival(t *testing.T) {
	serviceName := outboundServiceName("payments")
	for _, test := range []struct {
		name     string
		inFlight bool
		failRead bool
	}{
		{name: "idle"},
		{name: "successful update in flight", inFlight: true},
		{name: "failed update in flight", inFlight: true, failRead: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			m := newOutboundMocks(ctrl)
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			dt.NRPResources.NATGateways.Insert(serviceName)
			old := egressIdleTestPod("old", "payments", "12")
			old.Finalizers = []string{ServiceGatewayPodCleanupFinalizer}
			dt.kubeClient = fake.NewSimpleClientset(old)
			informer := newEgressIdleTestInformer(t, old)
			dt.egressPodInformer = informer
			seedEgressIdleTestVotes(t, dt)
			dt.podInformerAddPod(old)
			dt.NRPResources.Locations[old.Status.HostIP] = NRPLocation{Addresses: map[string]NRPAddress{
				old.Status.PodIP: {Services: newIgnoreCaseSetFromSlice([]string{serviceName})},
			}}
			dt.queueEgressConfig(serviceName)

			_, model, _ := buildOutboundServiceResources(serviceName, baseEgressConfig(false), dt.config)
			live := &model
			live.Etag = ptr.To(`W/"original"`)
			live.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			live.Properties.IdleTimeoutInMinutes = ptr.To[int32](12)
			if test.inFlight {
				live.Properties.IdleTimeoutInMinutes = ptr.To[int32](4)
			}
			started, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			reads := 0
			m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, nil).
				DoAndReturn(func(context.Context, string, string, *string) (*armnetwork.NatGateway, error) {
					reads++
					if reads == 1 {
						close(started)
						if test.inFlight {
							<-release
						}
						if test.failRead {
							return nil, errors.New("read interrupted")
						}
					}
					gateway, properties := *live, *live.Properties
					gateway.Properties = &properties
					return &gateway, nil
				}).AnyTimes()
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
				Return([]*armnetwork.ServiceGatewayService{egressRegistration(serviceName, *model.ID)}, nil).AnyTimes()
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).
				DoAndReturn(func(_ context.Context, _, _ string, desired armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					live = &desired
					live.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
					return live, nil
				}).AnyTimes()
			updater := newTestServiceUpdater(dt)
			updater.onComplete = dt.OnServiceCreationComplete
			updater.processBatch()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("configuration reconciliation did not reach the NAT read")
			}
			if !test.inFlight {
				updater.wg.Wait()
			}

			assert.NoError(t, informer.GetStore().Delete(old))
			dt.observeEgressConfigPod(old, false)
			dt.podInformerRemovePod(old)
			assert.Equal(t, StateDeletionPending, dt.pendingServiceOps[serviceName].State)
			replacement := egressIdleTestPod("replacement", "payments", "20")
			replacement.Finalizers = []string{ServiceGatewayPodCleanupFinalizer}
			replacement.Status.PodIP, replacement.Status.PodIPs = "10.0.0.3", []v1.PodIP{{IP: "10.0.0.3"}}
			_, err := dt.kubeClient.CoreV1().Pods(replacement.Namespace).Create(context.Background(), replacement, metav1.CreateOptions{})
			assert.NoError(t, err)
			assert.NoError(t, informer.GetStore().Add(replacement))
			dt.observeEgressConfigPod(replacement, false)
			dt.podInformerAddPod(replacement)
			unblock()
			updater.wg.Wait()
			if test.failRead {
				dt.mu.Lock()
				op := dt.pendingServiceOps[serviceName]
				assert.Equal(t, StateUpdateInProgress, op.State, "an update failure must not dispatch managed creation")
				assert.Equal(t, 1, op.RetryCount)
				op.NextRetryAt = time.Time{}
				dt.mu.Unlock()
			}
			updater.processBatch()
			updater.wg.Wait()
			assert.Equal(t, int32(20), *live.Properties.IdleTimeoutInMinutes, "revival must reconcile without another Pod event or resync")
			assert.Equal(t, StateCreated, dt.pendingServiceOps[serviceName].State)
			assert.False(t, dt.pendingServiceOps[serviceName].EgressConfigDirty)
		})
	}
}

func TestEgressConfigSkipsRetiringGateway(t *testing.T) {
	name := outboundServiceName("payments")
	for _, tc := range []struct {
		name    string
		state   ResourceState
		queued  bool
		current int32
	}{
		{name: "before admission", state: StateDeletionPending, queued: true},
		{name: "buffered BYO replacement", state: StateDeletionInProgress, queued: true},
		{name: "deletion pending during read", state: StateDeletionPending, current: 4},
		{name: "buffered replacement with same vote during read", state: StateDeletionInProgress, current: 4},
		{name: "retiring gateway already matches", state: StateDeletionInProgress, current: 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newOutboundMocks(gomock.NewController(t))
			dt := newOutboundDiffTracker(name, m, nil)
			op := dt.pendingServiceOps[name]
			op.State = StateCreated
			old := egressIdleTestPod("old", "payments", "12")
			informer := newEgressIdleTestInformer(t, old)
			dt.egressPodInformer = informer
			seedEgressIdleTestVotes(t, dt)
			dt.AddPodWithUID(name, "test/old", string(old.UID), old.Status.HostIP, old.Status.PodIP)
			dt.NRPResources.Locations[old.Status.HostIP] = NRPLocation{Addresses: map[string]NRPAddress{
				old.Status.PodIP: {Services: newIgnoreCaseSetFromSlice([]string{name})},
			}}
			recorder := record.NewFakeRecorder(4)
			dt.SetEventRecorder(recorder)
			dt.queueEgressConfig(name)
			replace := func() {
				assert.Equal(t, StateUpdateInProgress, op.InFlightState)
				assert.NoError(t, informer.GetStore().Delete(old))
				dt.observeEgressConfigPod(old, false)
				dt.DeletePod(name, old.Status.HostIP, []string{old.Status.PodIP}, old.Namespace, old.Name, string(old.UID))
				assert.Equal(t, StateDeletionPending, op.State)
				if tc.state == StateDeletionInProgress {
					dt.mu.Lock()
					delete(dt.NRPResources.Locations, old.Status.HostIP)
					dt.acknowledgePodLocationSyncLocked()
					dt.mu.Unlock()
					dt.CheckPendingServiceDeletions()
				}
				next := egressIdleTestPod("next", "payments", "12")
				next.Status.PodIP, next.Status.PodIPs = "10.0.0.3", []v1.PodIP{{IP: "10.0.0.3"}}
				if tc.queued {
					next.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup] = "customer"
					next.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] = "20"
				}
				assert.NoError(t, informer.GetStore().Add(next))
				dt.observeEgressConfigPod(next, false)
				if tc.state == StateDeletionInProgress {
					dt.AddPodWithUID(name, "test/next", string(next.UID), next.Status.HostIP, next.Status.PodIP)
					assert.Len(t, dt.pendingPods[name], 1)
				}
				assert.Equal(t, tc.state, op.State)
			}
			updater := newTestServiceUpdater(dt)
			updater.onComplete = dt.OnServiceCreationComplete
			if tc.queued {
				updater.semaphore = make(chan struct{}, 1)
				updater.semaphore <- struct{}{}
				updater.processBatch()
				replace()
				<-updater.semaphore
			} else {
				_, gateway, _ := buildOutboundServiceResources(name, baseEgressConfig(false), dt.config)
				gateway.Etag = ptr.To(`W/"original"`)
				gateway.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
				gateway.Properties.IdleTimeoutInMinutes = ptr.To(tc.current)
				m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&gateway, nil)
				m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
					DoAndReturn(func(context.Context, string, string) ([]*armnetwork.ServiceGatewayService, error) {
						replace()
						return []*armnetwork.ServiceGatewayService{egressRegistration(name, *gateway.ID)}, nil
					})
				updater.processBatch()
			}
			updater.wg.Wait()
			assert.Empty(t, recorder.Events)
			assert.Equal(t, tc.state, op.State)
			assert.Zero(t, op.RetryCount)
			assert.False(t, op.EgressConfigDirty)
		})
	}
}

func TestEgressConfigWaitsForCurrentInformerVotes(t *testing.T) {
	serviceName := outboundServiceName("payments")
	a, b := egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "payments", "20")
	a.ResourceVersion, b.ResourceVersion = "1", "1"
	a.Finalizers, b.Finalizers = []string{ServiceGatewayPodCleanupFinalizer}, []string{ServiceGatewayPodCleanupFinalizer}
	b.Status.PodIP, b.Status.PodIPs = "10.0.0.3", []v1.PodIP{{IP: "10.0.0.3"}}
	kube := fake.NewSimpleClientset(a, b)
	blockedA, releaseA := make(chan struct{}), make(chan struct{})
	blockedOther, releaseOther := make(chan struct{}), make(chan struct{})
	var armA atomic.Bool
	var aOnce, otherOnce, releaseAOnce, releaseOtherOnce sync.Once
	unblockA := func() { releaseAOnce.Do(func() { close(releaseA) }) }
	unblockOther := func() { releaseOtherOnce.Do(func() { close(releaseOther) }) }
	defer unblockA()
	defer unblockOther()
	kube.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		switch action.(k8stesting.GetAction).GetName() {
		case "blocker":
			otherOnce.Do(func() { close(blockedOther) })
			<-releaseOther
		case "a":
			if armA.Load() {
				aOnce.Do(func() { close(blockedA) })
				<-releaseA
			}
		}
		return false, nil, nil
	})
	ctrl := gomock.NewController(t)
	m := newOutboundMocks(ctrl)
	dt := newTestDiffTracker()
	dt.config, dt.networkClientFactory, dt.kubeClient = testConfig(), m.factory, kube
	m.nat.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	m.nat.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	dt.NRPResources.NATGateways.Insert(serviceName)
	stop := make(chan struct{})
	defer close(stop)
	if !assert.NoError(t, dt.SetUpPodInformer(stop)) {
		return
	}
	if !assert.Eventually(t, func() bool {
		dt.mu.Lock()
		defer dt.mu.Unlock()
		return dt.egressVotesReady
	}, 5*time.Second, time.Millisecond) {
		return
	}
	updater := newTestServiceUpdater(dt)
	updater.onComplete = dt.OnServiceCreationComplete
	updater.processBatch()
	updater.wg.Wait()

	blocker := egressIdleTestPod("blocker", "unrelated", "")
	_, err := kube.CoreV1().Pods("test").Create(context.Background(), blocker, metav1.CreateOptions{})
	if !assert.NoError(t, err) {
		return
	}
	select {
	case <-blockedOther:
	case <-time.After(5 * time.Second):
		t.Fatal("unrelated handler did not block in its finalizer read")
	}
	armA.Store(true)
	updatedA, updatedB := a.DeepCopy(), b.DeepCopy()
	updatedA.ResourceVersion, updatedB.ResourceVersion = "2", "2"
	updatedA.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] = "20"
	updatedA.Status.HostIP = "10.0.0.10"
	updatedB.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] = "30"
	podResource := v1.SchemeGroupVersion.WithResource("pods")
	assert.NoError(t, kube.Tracker().Update(podResource, updatedA, "test"))
	assert.NoError(t, kube.Tracker().Update(podResource, updatedB, "test"))
	assert.NoError(t, kube.Tracker().Delete(podResource, "test", blocker.Name))
	if !assert.Eventually(t, func() bool {
		for key, wanted := range map[string]string{"test/a": "20", "test/b": "30"} {
			obj, exists, getErr := dt.egressPodInformer.GetStore().GetByKey(key)
			if getErr != nil || !exists || obj.(*v1.Pod).Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] != wanted {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Millisecond) {
		return
	}
	unblockOther()
	select {
	case <-blockedA:
	case <-time.After(5 * time.Second):
		t.Fatal("first changed vote was not processed")
	}
	dt.mu.Lock()
	selected, voteErr := dt.egressVotes.agreed(serviceName)
	dt.mu.Unlock()
	assert.NoError(t, voteErr)
	assert.Equal(t, int32(20), selected.IdleTimeoutMinutes, "the fixture must expose apparently unanimous stale counters")
	updater.processBatch()
	updater.wg.Wait()
	unblockA()
	assert.Eventually(t, func() bool {
		dt.mu.Lock()
		defer dt.mu.Unlock()
		_, err := dt.egressVotes.agreed(serviceName)
		return errors.Is(err, errEgressConfigConflict)
	}, 5*time.Second, time.Millisecond)
}

func TestEgressConfigIsScheduledAfterSuccessfulCreation(t *testing.T) {
	t.Run("new identity", func(t *testing.T) { testEgressConfigAfterCreation(t, false) })
	t.Run("buffered during orphan cleanup", func(t *testing.T) { testEgressConfigAfterCreation(t, true) })
}

func testEgressConfigAfterCreation(t *testing.T, orphanCleanup bool) {
	serviceName := outboundServiceName("payments")
	ctrl := gomock.NewController(t)
	m := newOutboundMocks(ctrl)
	dt := newTestDiffTracker()
	dt.config, dt.networkClientFactory = testConfig(), m.factory
	if orphanCleanup {
		dt.DeleteService(serviceName, false, true)
	}
	pod := egressIdleTestPod("member", "payments", "12")
	dt.egressPodInformer = newEgressIdleTestInformer(t, pod)
	seedEgressIdleTestVotes(t, dt)
	dt.AddPodWithUID(serviceName, "test/member", string(pod.UID), pod.Status.HostIP, pod.Status.PodIP)
	op := dt.pendingServiceOps[serviceName]
	if orphanCleanup {
		dt.OnServiceCreationComplete(serviceName, false, errors.New("transient delete failure"))
		assert.True(t, op.IsOrphan, "a failed cleanup is still an orphan deletion")
		assert.Equal(t, StateDeletionInProgress, op.State)
		dt.OnServiceCreationComplete(serviceName, true, nil)
		assert.False(t, op.IsOrphan, "the new service belongs to the buffered pod")
	}
	assert.Equal(t, StateNotStarted, op.State)
	op.State, op.InFlightState = StateCreationInProgress, StateCreationInProgress
	inFlight := op.Config
	op.InFlightConfig = &inFlight
	dt.NRPResources.NATGateways.Insert(serviceName)

	dt.OnServiceCreationComplete(serviceName, true, nil)
	assert.Equal(t, StateUpdateInProgress, op.State)
	assert.True(t, op.EgressConfigDirty, "registration must be followed by the already-observed configuration")
	_, model, _ := buildOutboundServiceResources(serviceName, baseEgressConfig(false), dt.config)
	gateway := &model
	gateway.Etag = ptr.To(`W/"original"`)
	gateway.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
	gateway.Properties.IdleTimeoutInMinutes = ptr.To[int32](4)
	m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, nil).Return(gateway, nil)
	m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
		Return([]*armnetwork.ServiceGatewayService{egressRegistration(serviceName, *gateway.ID)}, nil)
	var written *int32
	m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).
		DoAndReturn(func(_ context.Context, _, _ string, desired armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
			written = desired.Properties.IdleTimeoutInMinutes
			desired.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			return &desired, nil
		})
	updater := newTestServiceUpdater(dt)
	updater.onComplete = dt.OnServiceCreationComplete
	updater.processBatch()
	updater.wg.Wait()
	if assert.NotNil(t, written) {
		assert.Equal(t, int32(12), *written)
	}
	assert.Equal(t, StateCreated, op.State)
	assert.False(t, op.EgressConfigDirty)
}

func TestServiceUpdaterPreemptedRetries(t *testing.T) {
	RegisterMetrics()
	name := outboundServiceName("payments")
	for _, tc := range []struct {
		name      string
		operation string
		retries   int
		revive    bool
	}{
		{"create", "create", 1, false},
		{"update", "update", 2, false},
		{"revived update", "update", 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serviceOperationRetries.Reset()
			m := newOutboundMocks(gomock.NewController(t))
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			pod := egressIdleTestPod("member", "payments", "12")
			dt.kubeClient = fake.NewSimpleClientset(pod)
			dt.egressPodInformer = newEgressIdleTestInformer(t, pod)
			seedEgressIdleTestVotes(t, dt)
			if tc.operation == "update" {
				dt.NRPResources.NATGateways.Insert(name)
			}
			dt.AddPodWithUID(name, "test/member", string(pod.UID), pod.Status.HostIP, pod.Status.PodIP)
			dt.queueEgressConfig(name)
			op := dt.pendingServiceOps[name]
			updater := newTestServiceUpdater(dt)
			updater.onComplete = dt.OnServiceCreationComplete
			transient := errors.New("temporary NAT read failure")
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(nil, transient).Times(tc.retries)
			for i := 1; i <= tc.retries; i++ {
				updater.processBatch()
				updater.wg.Wait()
				assert.Equal(t, i, op.RetryCount)
				op.NextRetryAt = time.Time{}
			}

			if tc.operation == "create" {
				m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(nil, transient)
			} else {
				_, gateway, _ := buildOutboundServiceResources(name, baseEgressConfig(false), dt.config)
				gateway.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
				gateway.Properties.IdleTimeoutInMinutes = ptr.To[int32](12)
				m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&gateway, nil)
				m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
					Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *gateway.ID)}, nil)
			}
			// Delete after the retry is dispatched, before the engine records completion.
			updater.onComplete = func(serviceName string, success bool, err error) {
				if tc.operation == "create" {
					assert.False(t, success)
					dt.DeleteService(name, false, false)
					assert.Equal(t, StateDeletionInProgress, op.State)
				} else {
					assert.True(t, success)
					assert.NoError(t, dt.egressPodInformer.GetStore().Delete(pod))
					dt.observeEgressConfigPod(pod, false)
					dt.DeletePod(name, pod.Status.HostIP, []string{pod.Status.PodIP}, pod.Namespace, pod.Name, string(pod.UID))
					assert.Equal(t, StateDeletionPending, op.State)
					if tc.revive {
						next := egressIdleTestPod("next", "payments", "12")
						next.Status.PodIP, next.Status.PodIPs = "10.0.0.3", []v1.PodIP{{IP: "10.0.0.3"}}
						assert.NoError(t, dt.egressPodInformer.GetStore().Add(next))
						dt.observeEgressConfigPod(next, false)
						dt.AddPodWithUID(name, "test/next", string(next.UID), next.Status.HostIP, next.Status.PodIP)
					}
				}
				dt.OnServiceCreationComplete(serviceName, success, err)
			}
			updater.processBatch()
			updater.wg.Wait()
			if tc.revive {
				assert.Equal(t, StateUpdateInProgress, op.State)
				assert.True(t, op.EgressConfigDirty)
			} else {
				assert.Equal(t, StateDeletionInProgress, op.State)
			}
			assert.Zero(t, op.RetryCount, "the next operation must start with its own retry budget")
			assert.True(t, op.NextRetryAt.IsZero())

			observer := serviceOperationRetries.WithLabelValues(tc.operation, "outbound")
			count, err := testutil.GetHistogramMetricCount(observer)
			assert.NoError(t, err)
			assert.Equal(t, uint64(1), count)
			sum, err := testutil.GetHistogramMetricValue(observer)
			assert.NoError(t, err)
			assert.Equal(t, float64(tc.retries), sum, "deletion must not erase the interrupted operation's retries")
		})
	}
}

func TestEgressCreationResumesOnRevival(t *testing.T) {
	const name = "payments-natgw"
	for _, tc := range []struct {
		title   string
		timeout string
	}{
		{"before first dispatch", "12"},
		{"waiting for valid votes", "121"},
	} {
		t.Run(tc.title, func(t *testing.T) {
			old := egressIdleTestPod("old", "payments", tc.timeout)
			next := egressIdleTestPod("next", "payments", "20")
			next.Annotations[consts.PodAnnotationServiceEgressGatewayPublicIPCount] = "2"
			next.Status.PodIP, next.Status.PodIPs = "10.0.0.3", []v1.PodIP{{IP: "10.0.0.3"}}
			m := newOutboundMocks(gomock.NewController(t))
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			dt.kubeClient = fake.NewSimpleClientset(old)
			dt.K8sResources.Egresses.Insert(name)
			assert.NoError(t, dt.UpdateK8sPod(UpdatePodInputType{
				PodOperation: Add, PublicOutboundIdentity: name, PodKey: "test/old", PodUID: string(old.UID),
				Location: old.Status.HostIP, Address: old.Status.PodIP,
			}))
			assert.NoError(t, dt.AddService(NewOutboundServiceConfig(name, &OutboundConfig{IPFamilies: egressFamilies(false)})))
			dt.seedEgressOperations(&v1.PodList{Items: []v1.Pod{*old}}, utilsets.NewString(), nil)
			dt.egressPodInformer = newEgressIdleTestInformer(t, old)
			dt.observeEgressConfigPod(old, false)
			dt.finishEgressVoteSyncLocked()
			updater := newTestServiceUpdater(dt)
			updater.onComplete = dt.OnServiceCreationComplete
			op := dt.pendingServiceOps[name]
			if tc.timeout == "121" {
				updater.processBatch()
				updater.wg.Wait()
				assert.True(t, op.waitForEgressVotes)
			}

			store := dt.egressPodInformer.GetStore()
			pods := dt.kubeClient.CoreV1().Pods(old.Namespace)
			assert.NoError(t, pods.Delete(t.Context(), old.Name, metav1.DeleteOptions{}))
			assert.NoError(t, store.Delete(old))
			dt.observeEgressConfigPod(old, false)
			dt.podInformerRemovePod(old)
			assert.Equal(t, StateDeletionPending, op.State)
			drainTrigger(dt.serviceUpdaterTrigger)
			_, err := pods.Create(t.Context(), next, metav1.CreateOptions{})
			assert.NoError(t, err)
			assert.NoError(t, store.Add(next))
			dt.observeEgressConfigPod(next, false)
			dt.podInformerAddPod(next)
			assert.NotContains(t, dt.pendingServiceDeletions, name)
			assert.Empty(t, dt.GetSyncLocationsAddresses().Locations, "do not publish the replacement before registration")
			if !assert.Equal(t, StateNotStarted, op.State) || !assert.Len(t, dt.serviceUpdaterTrigger, 1) {
				return
			}

			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(nil, notFoundError()).Times(2)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(3)
			for _, pip := range []string{name + "-pip", name + "-pip-2"} {
				m.pip.EXPECT().Get(gomock.Any(), "rg", pip, nil).Return(nil, notFoundError()).Times(2)
				m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", pip, gomock.Any()).DoAndReturn(createdEgressIP)
			}
			put := m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).DoAndReturn(
				func(ctx context.Context, rg, id string, nat armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					assert.Len(t, nat.Properties.PublicIPAddresses, 2)
					assert.Equal(t, int32(20), *nat.Properties.IdleTimeoutInMinutes)
					return createdEgressNAT(ctx, rg, id, nat)
				}).Times(1)
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).After(put).Return(nil)
			updater.processBatch()
			updater.wg.Wait()
			assert.True(t, dt.NRPResources.NATGateways.Has(name))
			addresses := dt.GetSyncLocationsAddresses().Locations[next.Status.HostIP].Addresses
			assert.Len(t, addresses, 1)
			assert.True(t, addresses[next.Status.PodIP].ServiceRef.Has(name))
		})
	}
}

func TestEgressCreationRetryAfterRevivalRemainsCreation(t *testing.T) {
	serviceName := outboundServiceName("payments")
	ctrl := gomock.NewController(t)
	m := newOutboundMocks(ctrl)
	dt := newTestDiffTracker()
	dt.config, dt.networkClientFactory = testConfig(), m.factory
	old := egressIdleTestPod("old", "payments", "12")
	old.Finalizers = []string{ServiceGatewayPodCleanupFinalizer}
	dt.kubeClient = fake.NewSimpleClientset(old)
	informer := newEgressIdleTestInformer(t, old)
	dt.egressPodInformer = informer
	seedEgressIdleTestVotes(t, dt)
	if err := dt.UpdateK8sPod(UpdatePodInputType{
		PodOperation: Add, PublicOutboundIdentity: serviceName,
		PodKey: "test/old", PodUID: string(old.UID),
		Location: old.Status.HostIP, Address: old.Status.PodIP,
	}); err != nil {
		t.Fatal(err)
	}
	op := &ServiceOperationState{
		ServiceName: serviceName, Config: NewOutboundServiceConfig(serviceName, nil),
		State: StateNotStarted, RetryCount: maxServiceRetries, RetriesExhausted: true,
		NextRetryAt: time.Now().Add(-time.Second), TriggeringPodNamespace: "test", TriggeringPodName: "old",
	}
	dt.pendingServiceOps[serviceName] = op
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	updater := newTestServiceUpdater(dt)
	updater.onComplete = dt.OnServiceCreationComplete
	t.Cleanup(func() { unblock(); updater.wg.Wait() })
	m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, nil).Return(nil, notFoundError())
	m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil)
	m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).
		DoAndReturn(func(context.Context, string, string, *string) (*armnetwork.PublicIPAddress, error) {
			close(started)
			<-release
			return nil, errors.New("transient PIP read failure")
		})
	updater.processBatch()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("creation retry did not reach PIP read")
	}
	assert.Equal(t, StateCreationInProgress, op.InFlightState)
	assert.Zero(t, op.RetryCount)
	assert.NoError(t, informer.GetStore().Delete(old))
	dt.observeEgressConfigPod(old, false)
	dt.podInformerRemovePod(old)
	assert.Equal(t, StateDeletionPending, op.State)
	replacement := egressIdleTestPod("replacement", "payments", "20")
	replacement.Finalizers = []string{ServiceGatewayPodCleanupFinalizer}
	_, err := dt.kubeClient.CoreV1().Pods("test").Create(context.Background(), replacement, metav1.CreateOptions{})
	assert.NoError(t, err)
	assert.NoError(t, informer.GetStore().Add(replacement))
	dt.observeEgressConfigPod(replacement, false)
	dt.podInformerAddPod(replacement)
	assert.Equal(t, StateCreationInProgress, op.InFlightState, "revival must preserve the dispatched operation")
	assert.Equal(t, StateCreationInProgress, op.State)
	assert.Empty(t, dt.GetSyncLocationsAddresses().Locations, "a dispatched create has not registered yet")
	unblock()
	updater.wg.Wait()
	assert.Equal(t, StateNotStarted, op.State, "failed provisioning must retry creation, not configuration")
	assert.False(t, dt.NRPResources.NATGateways.Has(serviceName))
}

func TestManagedEgressRechecksCapacityBeforeWriting(t *testing.T) {
	const name = "payments-natgw"
	for _, tc := range []string{"occupied", "occupied after 404", "wrong family", "wrong region", "wrong ID", "in use", "quota", "stale voter", "new selector", "retiring", "wrong result"} {
		t.Run(tc, func(t *testing.T) {
			m := newOutboundMocks(gomock.NewController(t))
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			pod := egressIdleTestPod("member", "payments", "20")
			key := consts.PodAnnotationServiceEgressGatewayPublicIPCount
			pod.Annotations[key] = "2"
			dt.kubeClient = fake.NewSimpleClientset(pod)
			dt.egressPodInformer = newEgressIdleTestInformer(t, pod)
			seedEgressIdleTestVotes(t, dt)
			dt.AddPodWithUID(name, "test/member", string(pod.UID), pod.Status.HostIP, pod.Status.PodIP)
			op := dt.pendingServiceOps[name]
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(nil, notFoundError()).AnyTimes()
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).AnyTimes()
			ips, _, _ := buildOutboundServiceResources(name, egressConfig{IdleTimeoutMinutes: 20, IPv4Count: 2}, dt.config)
			first, second := *ips[0].Name, *ips[1].Name
			pip, err := createdEgressIP(t.Context(), "rg", second, ips[1])
			assert.NoError(t, err)
			m.pip.EXPECT().Get(gomock.Any(), "rg", first, nil).Return(nil, notFoundError()).MinTimes(1)
			switch tc {
			case "occupied", "wrong family", "wrong region", "wrong ID", "in use":
				switch tc {
				case "occupied":
					pip.Tags = nil
				case "wrong family":
					pip.Properties.PublicIPAddressVersion = ptr.To(armnetwork.IPVersionIPv6)
				case "wrong region":
					pip.Location = ptr.To("elsewhere")
				case "wrong ID":
					pip.ID = ptr.To(dt.config.managedPublicIPID(first))
				case "in use":
					pip.Properties.IPConfiguration = &armnetwork.IPConfiguration{ID: ptr.To("nic")}
				}
				m.pip.EXPECT().Get(gomock.Any(), "rg", second, nil).Return(pip, nil)
			default:
				m.pip.EXPECT().Get(gomock.Any(), "rg", second, nil).Return(nil, notFoundError())
				m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", first, gomock.Any()).DoAndReturn(createdEgressIP)
				if tc == "occupied after 404" {
					pip.Tags = nil
					m.pip.EXPECT().Get(gomock.Any(), "rg", second, nil).Return(pip, nil)
					break
				}
				m.pip.EXPECT().Get(gomock.Any(), "rg", second, nil).Return(nil, notFoundError())
				m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", second, gomock.Any()).DoAndReturn(
					func(context.Context, string, string, armnetwork.PublicIPAddress) (*armnetwork.PublicIPAddress, error) {
						switch tc {
						case "quota":
							return nil, errors.New("quota")
						case "retiring":
							dt.DeleteService(name, false, false)
						case "stale voter", "new selector":
							next := pod.DeepCopy()
							if tc == "new selector" {
								next.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup] = "user-rg"
							} else {
								next.Annotations[key] = "1"
							}
							assert.NoError(t, dt.egressPodInformer.GetStore().Update(next))
						}
						return pip, nil
					})
				if tc == "wrong result" {
					m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).DoAndReturn(
						func(ctx context.Context, rg, id string, nat armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
							nat.Properties.PublicIPAddresses = nat.Properties.PublicIPAddresses[:1]
							return createdEgressNAT(ctx, rg, id, nat)
						})
				}
			}
			u := newTestServiceUpdater(dt)
			u.onComplete = dt.OnServiceCreationComplete
			u.processBatch()
			u.wg.Wait()
			assert.False(t, dt.NRPResources.NATGateways.Has(name))
			switch tc {
			case "retiring":
				assert.Equal(t, StateDeletionInProgress, op.State)
			case "stale voter", "new selector":
				assert.Zero(t, op.RetryCount)
				assert.Equal(t, StateNotStarted, op.State)
			default:
				assert.Equal(t, 1, op.RetryCount)
				assert.Equal(t, StateNotStarted, op.State)
			}
		})
	}
}

func TestManagedEgressCleanupAfterResize(t *testing.T) {
	const name = "payments-natgw"
	for _, outcome := range []string{"delete", "absent", "lost ownership", "failed unowned", "in use", "needed again", "inconsistent link", "read failed", "poll missing", "unknown 404"} {
		t.Run(outcome, func(t *testing.T) {
			m := newOutboundMocks(gomock.NewController(t))
			dt := newOutboundDiffTracker(name, m, nil)
			pod := egressIdleTestPod("member", "payments", "")
			dt.egressPodInformer = newEgressIdleTestInformer(t, pod)
			seedEgressIdleTestVotes(t, dt)
			rec := record.NewFakeRecorder(16)
			dt.SetEventRecorder(rec)
			op := dt.pendingServiceOps[name]
			op.State = StateCreated
			dt.queueEgressConfig(name)
			ips, nat, _ := buildOutboundServiceResources(name, egressConfig{IdleTimeoutMinutes: 12, IPv4Count: 2}, dt.config)
			nat.Etag = ptr.To("before")
			nat.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			for i := range ips {
				ips[i].Etag = ptr.To("initial")
				ips[i].Properties.NatGateway = &armnetwork.NatGateway{ID: nat.ID}
				ips[i].Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			}
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&nat, nil).Times(5)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
				Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *nat.ID)}, nil).Times(5)
			m.pip.EXPECT().Get(gomock.Any(), "rg", *ips[0].Name, nil).Return(&ips[0], nil)
			m.pip.EXPECT().Get(gomock.Any(), "rg", *ips[1].Name, nil).Return(&ips[1], nil).Times(2)
			put := m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).DoAndReturn(
				func(_ context.Context, _, _ string, desired armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					assert.Equal(t, "before", *desired.Etag)
					assert.Equal(t, int32(4), *desired.Properties.IdleTimeoutInMinutes)
					assert.Equal(t, []*armnetwork.SubResource{{ID: ips[0].ID}}, desired.Properties.PublicIPAddresses)
					desired.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
					nat = desired
					ips[1].Properties.NatGateway = nil
					return &nat, nil
				}).Times(1)
			deleteErr := errors.New("locked")
			switch outcome {
			case "poll missing":
				deleteErr = &azcore.ResponseError{StatusCode: http.StatusNotFound, RawResponse: &http.Response{Request: &http.Request{Method: http.MethodGet}}}
			case "unknown 404":
				deleteErr = notFoundError()
			}
			deletion := m.pip.EXPECT().Delete(gomock.Any(), "rg", *ips[1].Name).After(put).Return(deleteErr).Times(1)
			if outcome == "poll missing" || outcome == "unknown 404" {
				m.pip.EXPECT().Get(gomock.Any(), "rg", *ips[1].Name, nil).After(deletion).Return(&ips[1], nil)
			}
			u := newTestServiceUpdater(dt)
			u.onComplete = dt.OnServiceCreationComplete
			u.processBatch()
			u.wg.Wait()
			assert.Equal(t, StateUpdateInProgress, op.State)
			assert.Equal(t, 1, op.RetryCount)
			assert.Equal(t, egressIPSlots{3, 0}, op.egressIPs)
			first := strings.Join(drainEvents(rec), " ")
			assert.Contains(t, first, "1 IPv4")
			assert.Contains(t, first, *ips[1].Name)
			assert.Contains(t, first, consts.ServiceEgressGatewayReasonConfigRetrying)
			assert.NotContains(t, first, consts.ServiceEgressGatewayReasonConfigApplied)

			op.NextRetryAt = time.Time{}
			m.pip.EXPECT().Get(gomock.Any(), "rg", *ips[1].Name, nil).DoAndReturn(
				func(context.Context, string, string, *string) (*armnetwork.PublicIPAddress, error) {
					switch outcome {
					case "delete":
						ips[1].Etag = ptr.To("after")
					case "absent", "poll missing", "unknown 404":
						return nil, notFoundError()
					case "lost ownership":
						ips[1].Tags = nil
					case "failed unowned":
						ips[1].Tags = nil
						ips[1].Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
					case "in use":
						ips[1].Properties.NatGateway = &armnetwork.NatGateway{ID: ptr.To(byoNATGatewayARMID("other"))}
					case "inconsistent link":
						ips[1].Properties.NatGateway = &armnetwork.NatGateway{ID: nat.ID}
					case "read failed":
						return nil, errors.New("403")
					case "needed again":
						next := pod.DeepCopy()
						next.Annotations = map[string]string{consts.PodAnnotationServiceEgressGatewayPublicIPCount: "2"}
						assert.NoError(t, dt.egressPodInformer.GetStore().Update(next))
						dt.observeEgressConfigPod(next, false)
					}
					return &ips[1], nil
				})
			if outcome == "delete" {
				m.pip.EXPECT().Delete(gomock.Any(), "rg", *ips[1].Name).Return(nil)
			}
			u.processBatch()
			u.wg.Wait()
			events := strings.Join(drainEvents(rec), " ")
			switch outcome {
			case "read failed", "inconsistent link", "needed again", "failed unowned":
				assert.Equal(t, StateUpdateInProgress, op.State)
				assert.Equal(t, egressIPSlots{3, 0}, op.egressIPs)
				assert.NotContains(t, events, consts.ServiceEgressGatewayReasonConfigApplied)
			default:
				assert.Equal(t, StateCreated, op.State)
				assert.Equal(t, egressIPSlots{1, 0}, op.egressIPs)
				assert.Contains(t, events, consts.ServiceEgressGatewayReasonConfigApplied)
				if outcome == "in use" || outcome == "lost ownership" {
					assert.Contains(t, events, consts.ServiceEgressGatewayReasonPublicIPRetained)
				}
			}
		})
	}
}

func TestManagedEgressExactIDs(t *testing.T) {
	const name = "payments-natgw"
	for _, tc := range []struct {
		name string
		edit func(*armnetwork.NatGatewayPropertiesFormat)
		ok   bool
	}{
		{"reordered and recased", func(p *armnetwork.NatGatewayPropertiesFormat) {
			p.PublicIPAddresses[1].ID = ptr.To(strings.ToUpper(*p.PublicIPAddresses[1].ID))
			p.PublicIPAddresses[0], p.PublicIPAddresses[1] = p.PublicIPAddresses[1], p.PublicIPAddresses[0]
		}, true},
		{"duplicate", func(p *armnetwork.NatGatewayPropertiesFormat) { p.PublicIPAddresses[1] = p.PublicIPAddresses[0] }, false},
		{"other subscription", func(p *armnetwork.NatGatewayPropertiesFormat) {
			p.PublicIPAddresses[0].ID = ptr.To(strings.Replace(*p.PublicIPAddresses[0].ID, "/sub/", "/elsewhere/", 1))
		}, false},
		{"swapped families", func(p *armnetwork.NatGatewayPropertiesFormat) {
			p.PublicIPAddresses[0], p.PublicIPAddressesV6[0] = p.PublicIPAddressesV6[0], p.PublicIPAddresses[0]
		}, false},
		{"blocked resize also holds timeout", func(p *armnetwork.NatGatewayPropertiesFormat) {
			p.PublicIPAddresses = p.PublicIPAddresses[:1]
			p.PublicIPPrefixes = []*armnetwork.SubResource{{ID: ptr.To("other")}}
			p.IdleTimeoutInMinutes = ptr.To[int32](20)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newOutboundMocks(gomock.NewController(t))
			dt := newOutboundDiffTracker(name, m, nil)
			dt.clusterHasIPv6.Store(true)
			dt.pendingServiceOps[name].State = StateUpdateInProgress
			pod := egressIdleTestPod("member", "payments", "12")
			pod.Annotations[consts.PodAnnotationServiceEgressGatewayPublicIPCount] = "2"
			dt.egressPodInformer = newEgressIdleTestInformer(t, pod)
			seedEgressIdleTestVotes(t, dt)
			cfg, err := dt.egressVotes.agreed(name)
			assert.NoError(t, err)
			_, nat, _ := buildOutboundServiceResources(name, cfg, dt.config)
			nat.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			tc.edit(nat.Properties)
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&nat, nil)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *nat.ID)}, nil)
			changed, pods, err := dt.updateEgressConfig(t.Context(), name, cfg)
			assert.False(t, changed)
			assert.Equal(t, tc.ok, err == nil, "%v", err)
			assert.Len(t, pods, wantedCalls(tc.ok))
		})
	}
}

func TestUpdateEgressIdleTimeout(t *testing.T) {
	serviceName := outboundServiceName("payments")
	cfg := testConfig()
	id := fmt.Sprintf(consts.NatGatewayIDTemplate, cfg.networkResourceSubscriptionID(), cfg.ResourceGroup, serviceName)
	registered := egressRegistration(serviceName, id)
	defaultService := egressRegistration(serviceName, id)
	defaultService.Properties.IsDefault = ptr.To(true)
	inbound := egressRegistration(serviceName, id)
	inbound.Properties.ServiceType = ptr.To(armnetwork.ServiceTypeInbound)
	for _, invalid := range []string{"payments", inboundServiceName("payments"), DefaultOutboundNATGatewayName} {
		changed, _, err := newTestDiffTracker().updateEgressConfig(context.Background(), invalid, egressConfig{IdleTimeoutMinutes: 12, IPv4Count: 1})
		assert.Error(t, err)
		assert.False(t, changed)
	}
	for _, test := range []struct {
		name       string
		edit       func(*DiffTracker, *armnetwork.NatGateway)
		getErr     error
		services   []*armnetwork.ServiceGatewayService
		serviceErr error
		putErr     error
		wantGet    bool
		wantList   bool
		wantRepair bool
		wantPut    bool
		wantError  bool
	}{
		{name: "updates only idle timeout", wantGet: true, wantList: true, wantPut: true},
		{name: "already matches", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.IdleTimeoutInMinutes = ptr.To[int32](12)
		}, wantGet: true, wantList: true},
		{name: "untagged", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) { n.Tags = nil }, wantGet: true, wantError: true},
		{name: "not CCM-managed", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Tags[consts.ServiceGatewayManagedTagKey] = ptr.To("false")
		}, wantGet: true, wantError: true},
		{name: "wrong gateway ID", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.ID = ptr.To(byoNATGatewayARMID(serviceName))
		}, wantGet: true, wantError: true},
		{name: "wrong gateway name", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Name = ptr.To("another-natgw")
		}, wantGet: true, wantError: true},
		{name: "missing gateway", getErr: notFoundError(), wantGet: true, wantError: true},
		{name: "read failure", getErr: errors.New("ARM read unavailable"), wantGet: true, wantError: true},
		{name: "missing properties", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) { n.Properties = nil }, wantGet: true, wantError: true},
		{name: "provisioning incomplete", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateUpdating)
		}, wantGet: true, wantError: true},
		{name: "creating", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateCreating)
		}, wantGet: true, wantError: true},
		{name: "deleting", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateDeleting)
		}, wantGet: true, wantError: true},
		{name: "canceled", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateCanceled)
		}, wantGet: true, wantError: true},
		{name: "missing provisioning state", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState = nil
		}, wantGet: true, wantError: true},
		{name: "unknown provisioning state", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningState("Unknown"))
		}, wantGet: true, wantError: true},
		{name: "failed with old timeout", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
		}, wantGet: true, wantList: true, wantRepair: true, wantPut: true},
		{name: "failed but not owned", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState, n.Tags = ptr.To(armnetwork.ProvisioningStateFailed), nil
		}, wantGet: true, wantError: true},
		{name: "failed without etag", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState, n.Etag = ptr.To(armnetwork.ProvisioningStateFailed), nil
		}, wantGet: true, wantList: true, wantRepair: true, wantError: true},
		{name: "failed but now default", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
		}, services: []*armnetwork.ServiceGatewayService{defaultService}, wantGet: true, wantList: true, wantError: true},
		{name: "foreign link", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) {
			n.Properties.ServiceGateway.ID = ptr.To("/subscriptions/other/resourceGroups/rg/providers/Microsoft.Network/serviceGateways/foreign")
		}, wantGet: true, wantError: true},
		{name: "service listing failure", serviceErr: errors.New("services unavailable"), wantGet: true, wantList: true, wantError: true},
		{name: "service gateway missing", serviceErr: notFoundError(), wantGet: true, wantList: true, wantError: true},
		{name: "no registration", services: []*armnetwork.ServiceGatewayService{}, wantGet: true, wantList: true, wantError: true},
		{name: "now default", services: []*armnetwork.ServiceGatewayService{defaultService}, wantGet: true, wantList: true, wantError: true},
		{name: "wrong direction", services: []*armnetwork.ServiceGatewayService{inbound}, wantGet: true, wantList: true, wantError: true},
		{name: "missing service properties", services: []*armnetwork.ServiceGatewayService{{Name: ptr.To(serviceName)}}, wantGet: true, wantList: true, wantError: true},
		{name: "unknown service type", services: []*armnetwork.ServiceGatewayService{
			{Name: ptr.To(serviceName), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{PublicNatGatewayID: ptr.To(id)}},
		}, wantGet: true, wantList: true, wantError: true},
		{name: "missing NAT ID", services: []*armnetwork.ServiceGatewayService{
			{Name: ptr.To(serviceName), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{ServiceType: ptr.To(armnetwork.ServiceTypeOutbound)}},
		}, wantGet: true, wantList: true, wantError: true},
		{name: "same NAT name in another group", services: []*armnetwork.ServiceGatewayService{
			egressRegistration(serviceName, byoNATGatewayARMID(serviceName)),
		}, wantGet: true, wantList: true, wantError: true},
		{name: "duplicate registration", services: []*armnetwork.ServiceGatewayService{
			registered, egressRegistration(strings.ToUpper(serviceName), id),
		}, wantGet: true, wantList: true, wantError: true},
		{name: "shared gateway", services: []*armnetwork.ServiceGatewayService{
			registered, egressRegistration("other-natgw", strings.ToUpper(id)),
		}, wantGet: true, wantList: true, wantError: true},
		{name: "unnamed gateway user", services: []*armnetwork.ServiceGatewayService{
			egressRegistration("", id), registered,
		}, wantGet: true, wantList: true, wantError: true},
		{name: "incomplete service list", services: []*armnetwork.ServiceGatewayService{registered, nil}, wantGet: true, wantList: true, wantError: true},
		{name: "unrelated gateway and case-insensitive binding", services: []*armnetwork.ServiceGatewayService{
			egressRegistration("other-natgw", byoNATGatewayARMID("other")), egressRegistration(strings.ToUpper(serviceName), strings.ToUpper(id)),
		}, wantGet: true, wantList: true, wantPut: true},
		{name: "missing etag", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) { n.Etag = nil }, wantGet: true, wantList: true, wantError: true},
		{name: "wildcard etag", edit: func(_ *DiffTracker, n *armnetwork.NatGateway) { n.Etag = ptr.To("*") }, wantGet: true, wantList: true, wantError: true},
		{name: "write failure", putErr: errors.New("PUT result unknown"), wantGet: true, wantList: true, wantPut: true, wantError: true},
		{name: "BYO binding", edit: func(dt *DiffTracker, _ *armnetwork.NatGateway) {
			dt.setBYONATGatewayID(serviceName, "/subscriptions/sub/resourceGroups/customer/providers/Microsoft.Network/natGateways/payments")
		}, wantError: true},
		{name: "independent inbound with the same label", edit: func(dt *DiffTracker, _ *armnetwork.NatGateway) {
			dt.NRPResources.LoadBalancers.Insert(inboundServiceName("payments"))
		}, wantGet: true, wantList: true, wantPut: true},
		{name: "RP-owned identity", edit: func(dt *DiffTracker, _ *armnetwork.NatGateway) {
			dt.NRPResources.ReservedOutboundServices = utilsets.NewString(serviceName)
		}, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			m := newOutboundMocks(ctrl)
			dt := newOutboundDiffTracker(serviceName, m, nil)
			dt.pendingServiceOps[serviceName].State = StateUpdateInProgress
			dt.clusterHasIPv6.Store(true)
			dt.egressPodInformer = newEgressIdleTestInformer(t, egressIdleTestPod("member", "payments", "12"))
			seedEgressIdleTestVotes(t, dt)
			gateway := &armnetwork.NatGateway{
				Name: ptr.To(serviceName), ID: ptr.To(id), Etag: ptr.To(`W/"version-1"`),
				Location: ptr.To("eastus"), Zones: []*string{ptr.To("1")},
				SKU:  &armnetwork.NatGatewaySKU{Name: ptr.To(armnetwork.NatGatewaySKUNameStandardV2)},
				Tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To(consts.ServiceGatewayManagedTagValue), "owner-note": ptr.To("keep")},
				Properties: &armnetwork.NatGatewayPropertiesFormat{
					ProvisioningState:    ptr.To(armnetwork.ProvisioningStateSucceeded),
					IdleTimeoutInMinutes: ptr.To[int32](4),
					ServiceGateway:       &armnetwork.SubResource{ID: ptr.To(dt.config.ServiceGatewayResourceID())},
					PublicIPAddresses:    []*armnetwork.SubResource{{ID: ptr.To(cfg.managedPublicIPID(PublicIPName(serviceName)))}},
					PublicIPAddressesV6:  []*armnetwork.SubResource{{ID: ptr.To(cfg.managedPublicIPID(PublicIPNameV6(serviceName)))}},
					PublicIPPrefixes:     []*armnetwork.SubResource{{ID: ptr.To("v4-prefix")}},
					PublicIPPrefixesV6:   []*armnetwork.SubResource{{ID: ptr.To("v6-prefix")}},
				},
			}
			if test.edit != nil {
				test.edit(dt, gateway)
			}
			reads := 1 + wantedCalls(test.wantRepair)
			if test.wantRepair {
				ips, _, _ := buildOutboundServiceResources(serviceName, baseEgressConfig(true), cfg)
				expectAttachedPublicIPs(m.pip, ips, gateway.ID)
			}
			if test.wantGet {
				m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, nil).Return(gateway, test.getErr).Times(reads)
			}
			if test.wantList {
				services := test.services
				if services == nil && test.serviceErr == nil {
					services = []*armnetwork.ServiceGatewayService{registered}
				}
				m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(services, test.serviceErr).Times(reads)
			}
			if test.wantPut {
				want, properties := *gateway, *gateway.Properties
				properties.ProvisioningState = nil
				properties.IdleTimeoutInMinutes = ptr.To[int32](12)
				want.Properties = &properties
				m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).
					DoAndReturn(func(_ context.Context, _, _ string, got armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
						assert.Equal(t, want, got, "preserve every other configured property")
						assert.Equal(t, int32(4), *gateway.Properties.IdleTimeoutInMinutes, "the fetched object must not be mutated")
						got.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
						got.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(strings.ToUpper(cfg.ServiceGatewayResourceID()))}
						return &got, test.putErr
					})
			}
			changed, _, err := dt.updateEgressConfig(context.Background(), serviceName, egressConfig{IdleTimeoutMinutes: 12, IPv4Count: 1, IPv6Count: 1})
			assert.Equal(t, test.wantPut && !test.wantError, changed)
			if test.serviceErr != nil {
				assert.ErrorIs(t, err, test.serviceErr)
			}
			if test.putErr != nil {
				assert.ErrorIs(t, err, test.putErr)
			}
			if test.wantError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestEgressConfigRechecksPublicIPsBeforeRepair(t *testing.T) {
	name := outboundServiceName("payments")
	for _, tc := range []struct {
		name string
		edit func(*armnetwork.PublicIPAddress)
	}{
		{"still attached", nil},
		{"lost ownership", func(ip *armnetwork.PublicIPAddress) { ip.Tags = nil }},
		{"detached", func(ip *armnetwork.PublicIPAddress) { ip.Properties.NatGateway = nil }},
		{"attached elsewhere", func(ip *armnetwork.PublicIPAddress) {
			ip.Properties.NatGateway = &armnetwork.NatGateway{ID: ptr.To(byoNATGatewayARMID("other"))}
		}},
	} {
		for _, dual := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/dual=%t", tc.name, dual), func(t *testing.T) {
				m := newOutboundMocks(gomock.NewController(t))
				dt := newOutboundDiffTracker(name, m, nil)
				dt.clusterHasIPv6.Store(dual)
				pod := egressIdleTestPod("member", "payments", "12")
				key := consts.PodAnnotationServiceEgressGatewayPublicIPCount
				if dual {
					key = consts.PodAnnotationServiceEgressGatewayPublicIPCountIPv6
				}
				pod.Annotations[key] = "2"
				dt.egressPodInformer = newEgressIdleTestInformer(t, pod)
				seedEgressIdleTestVotes(t, dt)
				cfg, err := dt.egressVotes.agreed(name)
				assert.NoError(t, err)
				ips, nat, _ := buildOutboundServiceResources(name, cfg, dt.config)
				nat.Etag = ptr.To(`W/"failed"`)
				nat.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
				expectAttachedPublicIPs(m.pip, ips, nat.ID)
				if tc.edit != nil {
					tc.edit(&ips[len(ips)-1])
				}
				reads := 1 + wantedCalls(tc.edit == nil)
				m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&nat, nil).Times(reads)
				m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
					Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *nat.ID)}, nil).Times(reads)
				if tc.edit == nil {
					m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).DoAndReturn(createdEgressNAT)
				}
				rec := record.NewFakeRecorder(8)
				dt.SetEventRecorder(rec)
				dt.pendingServiceOps[name].State = StateUpdateInProgress
				err = dt.reconcileEgressConfig(t.Context(), name)
				events := strings.Join(drainEvents(rec), " ")
				if tc.edit != nil {
					assert.ErrorContains(t, err, *ips[len(ips)-1].Name)
					assert.Contains(t, events, consts.ServiceEgressGatewayReasonConfigRetrying)
					assert.NotContains(t, events, consts.ServiceEgressGatewayReasonConfigApplied)
				} else {
					assert.NoError(t, err)
					assert.Contains(t, events, consts.ServiceEgressGatewayReasonConfigApplied)
				}
			})
		}
	}
}

func TestEgressConfigRequiresConfirmedRepair(t *testing.T) {
	name := outboundServiceName("payments")
	for _, tc := range []struct {
		name string
		edit func(*armnetwork.NatGateway)
	}{
		{"still failed", func(n *armnetwork.NatGateway) {
			n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
		}},
		{"no state", func(n *armnetwork.NatGateway) { n.Properties.ProvisioningState = nil }},
		{"wrong timeout", func(n *armnetwork.NatGateway) { n.Properties.IdleTimeoutInMinutes = ptr.To[int32](8) }},
		{"no timeout", func(n *armnetwork.NatGateway) { n.Properties.IdleTimeoutInMinutes = nil }},
		{"another gateway", func(n *armnetwork.NatGateway) { n.ID = ptr.To(byoNATGatewayARMID(name)) }},
		{"wrong name", func(n *armnetwork.NatGateway) { n.Name = ptr.To("other-natgw") }},
		{"missing ownership", func(n *armnetwork.NatGateway) { n.Tags = nil }},
		{"lost ownership", func(n *armnetwork.NatGateway) {
			n.Tags = map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("false")}
		}},
		{"missing link", func(n *armnetwork.NatGateway) { n.Properties.ServiceGateway = nil }},
		{"wrong link", func(n *armnetwork.NatGateway) {
			n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To("/subscriptions/other/resourceGroups/rg/providers/Microsoft.Network/serviceGateways/sgw")}
		}},
		{"no properties", func(n *armnetwork.NatGateway) { n.Properties = nil }},
		{"no resource", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newOutboundMocks(gomock.NewController(t))
			dt := newOutboundDiffTracker(name, m, nil)
			dt.pendingServiceOps[name].State = StateUpdateInProgress
			dt.egressPodInformer = newEgressIdleTestInformer(t, egressIdleTestPod("member", "payments", "12"))
			seedEgressIdleTestVotes(t, dt)
			ips, gateway, _ := buildOutboundServiceResources(name, baseEgressConfig(false), dt.config)
			gateway.Etag = ptr.To(`W/"failed"`)
			gateway.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
			gateway.Properties.IdleTimeoutInMinutes = ptr.To[int32](12)
			expectAttachedPublicIPs(m.pip, ips, gateway.ID)
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&gateway, nil).Times(2)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
				Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *gateway.ID)}, nil).Times(2)
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).
				DoAndReturn(func(_ context.Context, _, _ string, result armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					if tc.edit == nil {
						return nil, nil
					}
					result.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
					tc.edit(&result)
					return &result, nil
				})
			changed, _, err := dt.updateEgressConfig(context.Background(), name, egressConfig{IdleTimeoutMinutes: 12, IPv4Count: 1})
			assert.Error(t, err)
			assert.False(t, isTerminalError(err))
			assert.False(t, changed)
			assert.Equal(t, armnetwork.ProvisioningStateFailed, *gateway.Properties.ProvisioningState)
		})
	}
}

type changingEgressIndex struct {
	cache.Indexer
	afterSnapshot func()
	check         func(string, any) ([]any, error)
}

func (i *changingEgressIndex) Index(index string, obj any) ([]any, error) {
	if i.check != nil {
		return i.check(index, obj)
	}
	return i.Indexer.Index(index, obj)
}

func (i *changingEgressIndex) ByIndex(index, value string) ([]any, error) {
	pods, err := i.Indexer.ByIndex(index, value)
	if i.afterSnapshot != nil {
		i.afterSnapshot()
		i.afterSnapshot = nil
	}
	return pods, err
}

func TestEgressConfigRechecksVotesBeforePut(t *testing.T) {
	const name = "payments-natgw"
	for _, tc := range []struct {
		name           string
		allocate       bool
		cacheOnly      bool
		duringSnapshot bool
	}{
		{name: "timeout conflict"},
		{name: "invalid count", allocate: true},
		{name: "cache ahead of callback", cacheOnly: true},
		{name: "conflict during NAT authorization", duringSnapshot: true},
		{name: "invalid count during IP authorization", allocate: true, duringSnapshot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			factory := mock_azclient.NewMockClientFactory(ctrl)
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), factory
			op := newEgressOperation(name, egressFamilies(false), StateUpdateInProgress)
			dt.pendingServiceOps[name] = op
			a, b := egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "payments", "12")
			if tc.allocate {
				a.Annotations[consts.PodAnnotationServiceEgressGatewayPublicIPCount] = "2"
				b.Annotations[consts.PodAnnotationServiceEgressGatewayPublicIPCount] = "2"
			}
			informer := dt.newEgressIdleTestInformer(t, a, b)
			dt.egressPodInformer = informer
			seedEgressIdleTestVotes(t, dt)
			cfg, err := dt.egressVotes.agreed(name)
			assert.NoError(t, err)
			ips, gateway, _ := buildOutboundServiceResources(name, baseEgressConfig(false), dt.config)
			live, err := createdEgressNAT(t.Context(), "rg", name, gateway)
			assert.NoError(t, err)

			changeVote := func() {
				next := b.DeepCopy()
				if tc.allocate {
					next.Annotations[consts.PodAnnotationServiceEgressGatewayPublicIPCount] = "17"
				} else {
					next.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] = "20"
				}
				assert.NoError(t, informer.GetStore().Update(next))
				if !tc.cacheOnly && !tc.duringSnapshot {
					dt.observeEgressConfigPod(next, false)
				}
			}
			beforePut := changeVote
			if tc.duringSnapshot {
				// The index can change while the vote callback waits for the tracker lock.
				beforePut = func() {
					informer.indexer = &changingEgressIndex{Indexer: informer.GetIndexer(), afterSnapshot: changeVote}
				}
			}
			if tc.allocate {
				pip := mock_publicipaddressclient.NewMockInterface(ctrl)
				expectAttachedPublicIPs(pip, ips, live.ID)
				pip.EXPECT().Get(gomock.Any(), "rg", name+"-pip-2", nil).Return(nil, notFoundError()).Times(2)
				factory.EXPECT().GetPublicIPAddressClient().Return(pip).Times(3)
				factory.EXPECT().GetPublicIPAddressClient().Do(beforePut).Return(pip)
			} else {
				nat := mock_natgatewayclient.NewMockInterface(ctrl)
				factory.EXPECT().GetNatGatewayClient().Do(beforePut).Return(nat)
			}

			changed, _, err := dt.applyManagedNAT(t.Context(), egressRequest{name: name, config: cfg}, live)
			assert.ErrorIs(t, err, errEgressConfigSuperseded)
			assert.False(t, changed)
			assert.Zero(t, op.egressIPs[egressV4]&2, "a rejected allocation must not claim slot 2")
		})
	}
}

func TestEgressWriteDuringInformerUpdate(t *testing.T) {
	const name = "payments-natgw"
	for _, tc := range []struct {
		name   string
		allow  bool
		checks int
	}{
		{name: "peer changes before dispatch", checks: 1},
		{name: "callback changes and reverts", checks: 1},
		{name: "gateway disappears on relist", checks: 1},
		{name: "other gateway only on relist", checks: 1},
		{name: "empty on revalidation", checks: 2},
		{name: "lookup fails", checks: 1},
		{name: "equivalent vote", allow: true, checks: 2},
		{name: "another gateway", allow: true, checks: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dt := newTestDiffTracker()
			dt.pendingServiceOps[name] = newEgressOperation(name, egressFamilies(false), StateUpdateInProgress)
			a, b := egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "payments", "12")
			informer := dt.newEgressIdleTestInformer(t, a, b)
			dt.egressPodInformer = informer
			seedEgressIdleTestVotes(t, dt)
			cfg, err := dt.egressVotes.agreed(name)
			assert.NoError(t, err)
			indexer := informer.GetIndexer()
			checks := 0
			informer.indexer = &changingEgressIndex{Indexer: indexer, check: func(index string, obj any) ([]any, error) {
				checks++
				_, active := dt.egressWriteChecks.Load(name)
				assert.True(t, active)
				switch tc.name {
				case "gateway disappears on relist":
					assert.NoError(t, indexer.Replace(nil, "2"))
				case "other gateway only on relist":
					assert.NoError(t, indexer.Replace([]any{egressIdleTestPod("c", "shipping", "20")}, "2"))
				case "another gateway":
					assert.NoError(t, indexer.Update(egressIdleTestPod("c", "shipping", "20")))
				case "lookup fails":
					return nil, errors.New("index unavailable")
				case "equivalent vote", "empty on revalidation":
					if checks == 1 {
						next := b.DeepCopy()
						next.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] = "012"
						assert.NoError(t, indexer.Update(next))
					} else if tc.name == "empty on revalidation" {
						assert.NoError(t, indexer.Replace(nil, "3"))
					}
				default:
					next := b.DeepCopy()
					next.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] = "20"
					assert.NoError(t, indexer.Update(next))
					if tc.name == "callback changes and reverts" {
						dt.observeEgressConfigPod(next, false)
						assert.NoError(t, indexer.Update(b))
						dt.observeEgressConfigPod(b, false)
					}
				}
				pods, err := indexer.Index(index, obj)
				_, active = dt.egressWriteChecks.Load(name)
				assert.False(t, active, "authorization must finish inside the index lookup")
				return pods, err
			}}
			assert.Equal(t, tc.allow, dt.authorizeEgressWrite(egressRequest{name: name, config: cfg}, egressIPSlots{}))
			assert.Equal(t, tc.checks, checks)
			_, active := dt.egressWriteChecks.Load(name)
			assert.False(t, active)
		})
	}
}

func TestEgressConfigRechecksVotesAfterAzureReads(t *testing.T) {
	name := outboundServiceName("payments")
	for _, tc := range []struct {
		name       string
		current    int32
		votes      []string
		cacheOnly  bool
		wantWrites []int32
	}{
		{name: "conflict", current: 20, votes: []string{"20"}},
		{name: "invalid", current: 20, votes: []string{"121"}},
		{name: "matching gateway but votes conflict", current: 12, votes: []string{"20"}},
		{name: "cache ahead of callback", current: 20, votes: []string{"20"}, cacheOnly: true},
		{name: "new consensus", current: 20, votes: []string{"30", "30"}, wantWrites: []int32{30}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newOutboundMocks(gomock.NewController(t))
			dt := newOutboundDiffTracker(name, m, nil)
			op := dt.pendingServiceOps[name]
			op.State = StateCreated
			a, b := egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "payments", "12")
			b.Status.PodIP, b.Status.PodIPs = "10.0.0.3", []v1.PodIP{{IP: "10.0.0.3"}}
			dt.egressPodInformer = newEgressIdleTestInformer(t, a, b)
			seedEgressIdleTestVotes(t, dt)
			pods := []*v1.Pod{a, b}
			for _, pod := range pods {
				dt.AddPodWithUID(name, "test/"+pod.Name, string(pod.UID), pod.Status.HostIP, pod.Status.PodIP)
			}
			recorder := record.NewFakeRecorder(16)
			dt.SetEventRecorder(recorder)

			_, gateway, _ := buildOutboundServiceResources(name, baseEgressConfig(false), dt.config)
			gateway.Etag = ptr.To(`W/"initial"`)
			gateway.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			gateway.Properties.IdleTimeoutInMinutes = ptr.To(tc.current)
			reads := 1 + len(tc.wantWrites)
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&gateway, nil).Times(reads)
			var change sync.Once
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
				DoAndReturn(func(context.Context, string, string) ([]*armnetwork.ServiceGatewayService, error) {
					change.Do(func() {
						for i, vote := range tc.votes {
							pod := pods[i].DeepCopy()
							pod.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] = vote
							assert.NoError(t, dt.egressPodInformer.GetStore().Update(pod))
							if !tc.cacheOnly {
								dt.observeEgressConfigPod(pod, false)
							}
						}
					})
					return []*armnetwork.ServiceGatewayService{egressRegistration(name, *gateway.ID)}, nil
				}).Times(reads)
			var writes []int32
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).
				DoAndReturn(func(_ context.Context, _, _ string, desired armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					writes = append(writes, *desired.Properties.IdleTimeoutInMinutes)
					desired.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
					return &desired, nil
				}).AnyTimes()

			updater := newTestServiceUpdater(dt)
			updater.onComplete = dt.OnServiceCreationComplete
			dt.queueEgressConfig(name)
			updater.processBatch()
			updater.wg.Wait()
			assert.Empty(t, writes, "the original 12-minute decision is stale")
			assert.Equal(t, StateUpdateInProgress, op.State)
			assert.Zero(t, op.RetryCount, "a superseded decision is not an Azure failure")
			for len(recorder.Events) > 0 {
				event := <-recorder.Events
				assert.NotContains(t, event, consts.ServiceEgressGatewayReasonConfigApplied)
				assert.NotContains(t, event, consts.ServiceEgressGatewayReasonConfigRetrying)
			}

			if tc.cacheOnly {
				dt.observeEgressConfigPod(a, false)
			}
			updater.processBatch()
			updater.wg.Wait()
			assert.Equal(t, tc.wantWrites, writes)
			assert.Equal(t, StateCreated, op.State)
		})
	}
}

func TestEgressConfigNotifiesCurrentVoters(t *testing.T) {
	name := outboundServiceName("payments")
	for _, tc := range []struct {
		name       string
		before     string
		after      string
		duringPut  bool
		fail       bool
		wantReason string
	}{
		{name: "matching read", before: "4", after: "4", wantReason: consts.ServiceEgressGatewayReasonConfigApplied},
		{name: "explicit default added", after: "4", wantReason: consts.ServiceEgressGatewayReasonConfigApplied},
		{name: "explicit default removed", before: "4"},
		{name: "failed read", before: "12", after: "12", fail: true, wantReason: consts.ServiceEgressGatewayReasonConfigRetrying},
		{name: "successful write", before: "12", after: "12", duringPut: true, wantReason: consts.ServiceEgressGatewayReasonConfigApplied},
		{name: "failed write", before: "12", after: "12", duringPut: true, fail: true, wantReason: consts.ServiceEgressGatewayReasonConfigRetrying},
		{name: "changed vote during write", before: "12", after: "20", duringPut: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newOutboundMocks(gomock.NewController(t))
			dt := newOutboundDiffTracker(name, m, nil)
			op := dt.pendingServiceOps[name]
			op.State = StateCreated
			old := egressIdleTestPod("member", "payments", tc.before)
			current := egressIdleTestPod("member", "payments", tc.after)
			if tc.before == tc.after {
				current.UID = "replacement"
			}
			informer := newEgressIdleTestInformer(t, old)
			dt.egressPodInformer = informer
			seedEgressIdleTestVotes(t, dt)
			recorder := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(4)}
			dt.SetEventRecorder(recorder)
			observe := func() {
				assert.NoError(t, informer.GetStore().Update(current))
				dt.observeEgressConfigPod(current, false)
			}
			_, gateway, _ := buildOutboundServiceResources(name, baseEgressConfig(false), dt.config)
			gateway.Etag = ptr.To(`W/"initial"`)
			gateway.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			gateway.Properties.IdleTimeoutInMinutes = ptr.To[int32](4)
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&gateway, nil)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
				DoAndReturn(func(context.Context, string, string) ([]*armnetwork.ServiceGatewayService, error) {
					if !tc.duringPut {
						observe()
						if tc.fail {
							return nil, errors.New("registration read failed")
						}
					}
					return []*armnetwork.ServiceGatewayService{egressRegistration(name, *gateway.ID)}, nil
				})
			if tc.duringPut {
				m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).
					DoAndReturn(func(_ context.Context, _, _ string, desired armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
						observe()
						if tc.fail {
							return nil, errors.New("timeout write failed")
						}
						desired.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
						return &desired, nil
					})
			}

			updater := newTestServiceUpdater(dt)
			updater.onComplete = dt.OnServiceCreationComplete
			dt.queueEgressConfig(name)
			updater.processBatch()
			updater.wg.Wait()
			assert.Equal(t, wantedCalls(tc.fail), op.RetryCount)
			assert.Equal(t, tc.after == "20", op.EgressConfigDirty)
			if tc.wantReason == "" {
				assert.Empty(t, recorder.objects)
			} else if assert.Len(t, recorder.objects, 1) {
				assert.Same(t, current, recorder.objects[0])
				assert.Contains(t, <-recorder.Events, tc.wantReason)
			}
		})
	}
}

func TestEgressConfigAppliedWithDelayedVotes(t *testing.T) {
	name := outboundServiceName("payments")
	a := egressIdleTestPod("a", "payments", "12")
	b := egressIdleTestPod("b", "payments", "012")
	b.Namespace = "team-b"
	b.Status.PodIP, b.Status.PodIPs = "10.0.0.3", []v1.PodIP{{IP: "10.0.0.3"}}
	replacement := a.DeepCopy()
	replacement.UID = "replacement"
	implicitA, implicitB := a.DeepCopy(), b.DeepCopy()
	implicitA.Annotations, implicitB.Annotations = nil, nil

	for _, tc := range []struct {
		name    string
		initial []*v1.Pod
		during  []any
		live    int32
		want    []runtime.Object
	}{
		{"agreeing join", []*v1.Pod{a}, []any{a, b}, 4, []runtime.Object{a, b}},
		{"replacement UID", []*v1.Pod{a}, []any{replacement}, 4, []runtime.Object{replacement}},
		{"departure", []*v1.Pod{a, b}, []any{b}, 4, []runtime.Object{b}},
		{"implicit reset", []*v1.Pod{implicitA}, []any{implicitA, implicitB}, 12, []runtime.Object{implicitA, implicitB}},
		{"conflicting join", []*v1.Pod{a}, []any{a, egressIdleTestPod("c", "payments", "20")}, 4, nil},
		{"invalid join", []*v1.Pod{a}, []any{a, egressIdleTestPod("c", "payments", "121")}, 4, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newOutboundMocks(gomock.NewController(t))
			dt := newOutboundDiffTracker(name, m, nil)
			op := dt.pendingServiceOps[name]
			op.State = StateCreated
			dt.egressPodInformer = newEgressIdleTestInformer(t, tc.initial...)
			seedEgressIdleTestVotes(t, dt)
			recorder := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(4)}
			dt.SetEventRecorder(recorder)

			_, gateway, _ := buildOutboundServiceResources(name, baseEgressConfig(false), dt.config)
			gateway.Etag = ptr.To(`W/"initial"`)
			gateway.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			gateway.Properties.IdleTimeoutInMinutes = ptr.To(tc.live)
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&gateway, nil)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
				Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *gateway.ID)}, nil)
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", name, gomock.Any()).
				DoAndReturn(func(_ context.Context, _, _ string, desired armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					// Advance the index without delivering its callbacks until after the PUT.
					assert.NoError(t, dt.egressPodInformer.GetStore().Replace(tc.during, "2"))
					desired.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
					return &desired, nil
				})

			updater := newTestServiceUpdater(dt)
			updater.onComplete = dt.OnServiceCreationComplete
			dt.queueEgressConfig(name)
			updater.processBatch()
			updater.wg.Wait()
			assert.ElementsMatch(t, tc.want, recorder.objects)
			for _, event := range drainEvents(&recorder.FakeRecorder) {
				assert.Contains(t, event, consts.ServiceEgressGatewayReasonConfigApplied)
			}
			assert.Equal(t, StateCreated, op.State)
			assert.Zero(t, op.RetryCount)
		})
	}
}

func TestEgressConfigWaitsForCurrentRegistration(t *testing.T) {
	name := outboundServiceName("payments")
	m := newOutboundMocks(gomock.NewController(t))
	dt := newOutboundDiffTracker(name, m, nil)
	op := dt.pendingServiceOps[name]
	op.State = StateCreated
	pod := egressIdleTestPod("p", "payments", "12")
	dt.egressPodInformer = newEgressIdleTestInformer(t, pod)
	seedEgressIdleTestVotes(t, dt)
	dt.pendingPods[name] = []PendingPodUpdate{{PodKey: "test/p", PodUID: string(pod.UID)}}
	recorder := record.NewFakeRecorder(4)
	dt.SetEventRecorder(recorder)

	_, gateway, _ := buildOutboundServiceResources(name, baseEgressConfig(false), dt.config)
	gateway.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
	gateway.Properties.IdleTimeoutInMinutes = ptr.To[int32](12)
	m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(&gateway, nil).Times(2)
	gomock.InOrder(
		m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
			Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, byoNATGatewayARMID("payments"))}, nil),
		m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
			Return([]*armnetwork.ServiceGatewayService{egressRegistration(name, *gateway.ID)}, nil),
	)

	updater := newTestServiceUpdater(dt)
	updater.onComplete = dt.OnServiceCreationComplete
	dt.queueEgressConfig(name)
	updater.processBatch()
	updater.wg.Wait()
	assert.Equal(t, StateUpdateInProgress, op.State)
	assert.Equal(t, 1, op.RetryCount)
	if assert.Len(t, recorder.Events, 1) {
		assert.Contains(t, <-recorder.Events, consts.ServiceEgressGatewayReasonConfigRetrying)
	}

	op.NextRetryAt = time.Time{}
	updater.processBatch()
	updater.wg.Wait()
	assert.Equal(t, StateCreated, op.State)
	if assert.Len(t, recorder.Events, 1) {
		assert.Contains(t, <-recorder.Events, consts.ServiceEgressGatewayReasonConfigApplied)
	}
}

func TestManagedEgressRechecksVotesBeforeRegistration(t *testing.T) {
	const name = "payments-natgw"
	for _, tc := range []struct {
		name, key, value string
		dual, register   bool
	}{
		{"timeout conflict", consts.PodAnnotationServiceEgressGatewayIdleTimeout, "20", false, false},
		{"invalid count", consts.PodAnnotationServiceEgressGatewayPublicIPCount, "17", false, false},
		{"IPv6 count conflict", consts.PodAnnotationServiceEgressGatewayPublicIPCountIPv6, "2", true, false},
		{"equivalent vote", consts.PodAnnotationServiceEgressGatewayIdleTimeout, "012", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "payments", "12")
			b.Namespace, b.Status.PodIP = "other", "10.0.0.3"
			b.Status.PodIPs = []v1.PodIP{{IP: b.Status.PodIP}}
			m := newOutboundMocks(gomock.NewController(t))
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			dt.kubeClient = fake.NewSimpleClientset(a, b)
			dt.clusterHasIPv6.Store(tc.dual)
			informer := dt.newEgressIdleTestInformer(t, a, b)
			dt.egressPodInformer = informer
			seedEgressIdleTestVotes(t, dt)
			dt.AddPodWithUID(name, "test/a", string(a.UID), a.Status.HostIP, a.Status.PodIP)
			dt.AddPodWithUID(name, "other/b", string(b.UID), b.Status.HostIP, b.Status.PodIP)

			cfg, err := dt.egressVotes.agreed(name)
			assert.NoError(t, err)
			ips, nat, _ := buildOutboundServiceResources(name, cfg, dt.config)
			live, err := createdEgressNAT(t.Context(), "rg", name, nat)
			assert.NoError(t, err)
			expectAttachedPublicIPs(m.pip, ips, live.ID)
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(live, nil).Times(2)
			reads := m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(2)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").After(reads).
				Do(func(context.Context, string, string) {
					// Change the peer after the final snapshot but before its callback runs.
					informer.indexer = &changingEgressIndex{Indexer: informer.GetIndexer(), afterSnapshot: func() {
						next := b.DeepCopy()
						next.Annotations[tc.key] = tc.value
						assert.NoError(t, informer.GetStore().Update(next))
					}}
				}).Return(nil, nil)
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(wantedCalls(tc.register))

			u := newTestServiceUpdater(dt)
			u.onComplete = dt.OnServiceCreationComplete
			u.processBatch()
			u.wg.Wait()
			assert.Equal(t, tc.register, dt.NRPResources.NATGateways.Has(name))
			assert.Zero(t, dt.pendingServiceOps[name].RetryCount)
			if !tc.register {
				assert.Len(t, dt.pendingPods[name], 2)
				assert.False(t, dt.pendingServiceOps[name].registrationPending)
			}
		})
	}
}

func TestManagedEgressRecoversRegistrationDuringDisagreement(t *testing.T) {
	name := outboundServiceName("payments")
	for _, tc := range []struct {
		name       string
		secondVote string
		registered bool
		readFails  bool
		joinOnRead bool
	}{
		{name: "applied before conflict", secondVote: "3", registered: true},
		{name: "applied before invalid vote", secondVote: "17", registered: true},
		{name: "unconfirmed read retries", secondVote: "3", registered: true, readFails: true},
		{name: "not applied", secondVote: "3"},
		{name: "conflict while confirming absence", secondVote: "3", joinOnRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, second := egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "payments", "12")
			first.Annotations[consts.PodAnnotationServiceEgressGatewayPublicIPCount] = "2"
			second.Annotations[consts.PodAnnotationServiceEgressGatewayPublicIPCount] = tc.secondVote
			second.Status.PodIP, second.Status.PodIPs = "10.0.0.3", []v1.PodIP{{IP: "10.0.0.3"}}
			m := newOutboundMocks(gomock.NewController(t))
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			dt.kubeClient = fake.NewSimpleClientset(first, second)
			dt.egressPodInformer = newEgressIdleTestInformer(t, first)
			seedEgressIdleTestVotes(t, dt)
			dt.podInformerAddPod(first)
			rec := record.NewFakeRecorder(16)
			dt.SetEventRecorder(rec)
			op := dt.pendingServiceOps[name]
			u := newTestServiceUpdater(dt)
			u.onComplete = dt.OnServiceCreationComplete
			run := func() { op.NextRetryAt = time.Time{}; u.processBatch(); u.wg.Wait() }

			ips, nat, _ := buildOutboundServiceResources(name, egressConfig{IdleTimeoutMinutes: 12, IPv4Count: 2}, dt.config)
			live, err := createdEgressNAT(t.Context(), "rg", name, nat)
			assert.NoError(t, err)
			expectAttachedPublicIPs(m.pip, ips, live.ID)
			m.nat.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(live, nil).Times(3 + wantedCalls(tc.readFails))
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(3)
			post := m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(errors.New("lost response")).Times(1)
			run()
			assert.Equal(t, 1, op.RetryCount)
			assert.False(t, dt.NRPResources.NATGateways.Has(name))

			join := func() {
				assert.NoError(t, dt.egressPodInformer.GetStore().Add(second))
				dt.observeEgressConfigPod(second, false)
				dt.podInformerAddPod(second)
				drainEvents(rec)
			}
			if !tc.joinOnRead {
				join()
			}
			if tc.readFails {
				m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").After(post).Return(nil, errors.New("unavailable"))
				run()
				assert.Equal(t, 2, op.RetryCount)
				assert.False(t, op.waitForEgressVotes)
				assert.False(t, dt.NRPResources.NATGateways.Has(name))
			}
			var services []*armnetwork.ServiceGatewayService
			if tc.registered {
				services = []*armnetwork.ServiceGatewayService{egressRegistration(name, *live.ID)}
			}
			read := m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").After(post)
			if tc.joinOnRead {
				read.Do(func(context.Context, string, string) { join() })
				read.Return(nil, nil)
				run()
				assert.False(t, op.waitForEgressVotes)
			} else {
				read.Return(services, nil)
			}
			run()
			assert.Equal(t, tc.registered, dt.NRPResources.NATGateways.Has(name))
			assert.Equal(t, !tc.registered, op.waitForEgressVotes)
			assert.Equal(t, tc.registered, dt.isServiceReadyToSync(name, false))
			for _, pod := range []*v1.Pod{first, second} {
				assert.Equal(t, tc.registered, dt.outboundPodExistsLocked(name, pod.Status.HostIP, pod.Status.PodIP))
			}
			run()
			events := strings.Join(drainEvents(rec), " ")
			reason := consts.ServiceEgressGatewayReasonConfigConflict
			if tc.secondVote == "17" {
				reason = consts.ServiceEgressGatewayReasonInvalidConfig
			}
			assert.Equal(t, 2, strings.Count(events, reason))
			assert.NotContains(t, events, consts.ServiceEgressGatewayReasonConfigApplied)
			dt.observeEgressConfigPod(first, true)
			run()
			assert.Equal(t, !tc.registered, op.waitForEgressVotes)
		})
	}
}

func TestEgressConflictNotifiesJoiningVoters(t *testing.T) {
	name := outboundServiceName("payments")
	dt := newOutboundDiffTracker(name, newOutboundMocks(gomock.NewController(t)), nil)
	op := dt.pendingServiceOps[name]
	op.State = StateCreated
	first := egressIdleTestPod("member", "payments", "12")
	informer := newEgressIdleTestInformer(t, first)
	dt.egressPodInformer = informer
	seedEgressIdleTestVotes(t, dt)
	dt.AddPodWithUID(name, "test/member", string(first.UID), first.Status.HostIP, first.Status.PodIP)
	recorder := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(12)}
	dt.SetEventRecorder(recorder)

	// The vote is observed before the finalizer GET and address registration.
	second := egressIdleTestPod("member", "PAYMENTS", "20")
	second.Namespace, second.UID = "team-b", "second"
	second.Status.PodIP = "10.0.0.3"
	second.Status.PodIPs = []v1.PodIP{{IP: "10.0.0.3"}, {IP: "fd00::3"}}
	second.Status.HostIPs = []v1.HostIP{{IP: second.Status.HostIP}, {IP: "fd00::1"}}
	assert.NoError(t, informer.GetStore().Add(second))
	dt.observeEgressConfigPod(second, false)
	updater := newTestServiceUpdater(dt)
	updater.onComplete = dt.OnServiceCreationComplete
	updater.processBatch()
	updater.wg.Wait()
	assert.Equal(t, StateCreated, op.State)
	assert.ElementsMatch(t, []runtime.Object{first, second}, recorder.objects)
	if assert.Len(t, recorder.Events, 2) {
		for range 2 {
			assert.Contains(t, <-recorder.Events, consts.ServiceEgressGatewayReasonConfigConflict)
		}
	}

	third := egressIdleTestPod("third", "payments", "30")
	third.Status.PodIP, third.Status.PodIPs = "10.0.0.4", []v1.PodIP{{IP: "10.0.0.4"}}
	assert.NoError(t, informer.GetStore().Add(third))
	dt.observeEgressConfigPod(third, false)
	dt.observeEgressConfigPod(third, false)
	assert.Equal(t, StateCreated, op.State, "joining an existing conflict must not requeue the group")
	assert.ElementsMatch(t, []runtime.Object{first, second, third}, recorder.objects)
	if assert.Len(t, recorder.Events, 1) {
		assert.Contains(t, <-recorder.Events, consts.ServiceEgressGatewayReasonConfigConflict)
	}

	replacement := third.DeepCopy()
	replacement.UID = "new-third"
	assert.NoError(t, informer.GetStore().Update(replacement))
	dt.observeEgressConfigPod(third, false)
	dt.observeEgressConfigPod(replacement, false)
	if assert.Len(t, recorder.objects, 4) {
		assert.Equal(t, replacement, recorder.objects[3], "a stale callback must notify only the current UID")
	}
}

func TestEgressInvalidGroupNotifiesJoiningVoter(t *testing.T) {
	name := outboundServiceName("payments")
	dt := newOutboundDiffTracker(name, newOutboundMocks(gomock.NewController(t)), nil)
	op := dt.pendingServiceOps[name]
	op.State = StateCreated
	invalid := egressIdleTestPod("invalid", "payments", "121")
	informer := newEgressIdleTestInformer(t, invalid)
	dt.egressPodInformer = informer
	seedEgressIdleTestVotes(t, dt)
	recorder := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(8)}
	dt.SetEventRecorder(recorder)

	join := egressIdleTestPod("member", "payments", "12")
	join.Namespace = "team-b"
	assert.NoError(t, informer.GetStore().Add(join))
	dt.observeEgressConfigPod(join, false)
	dt.observeEgressConfigPod(join, false)
	assert.Equal(t, StateCreated, op.State)
	assert.Equal(t, []runtime.Object{join}, recorder.objects)
	if assert.Len(t, recorder.Events, 1) {
		assert.Contains(t, <-recorder.Events, errInvalidEgressVotes.Error())
	}

	// The invalid vote was corrected in the store before the handler saw that update.
	corrected := invalid.DeepCopy()
	corrected.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] = "12"
	assert.NoError(t, informer.GetStore().Update(corrected))
	replacement := join.DeepCopy()
	replacement.UID = "replacement"
	assert.NoError(t, informer.GetStore().Update(replacement))
	dt.observeEgressConfigPod(join, false)
	assert.Empty(t, recorder.Events)
	assert.True(t, op.EgressConfigDirty)
}

func TestEgressConflictJoinDuringDispatch(t *testing.T) {
	name := outboundServiceName("payments")
	dt := newOutboundDiffTracker(name, newOutboundMocks(gomock.NewController(t)), nil)
	dt.pendingServiceOps[name].State = StateCreated
	a, b := egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "payments", "20")
	informer := newEgressIdleTestInformer(t, a, b)
	dt.egressPodInformer = informer
	seedEgressIdleTestVotes(t, dt)
	recorder := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(8)}
	dt.SetEventRecorder(recorder)

	updater := newTestServiceUpdater(dt)
	updater.onComplete = dt.OnServiceCreationComplete
	updater.semaphore = make(chan struct{}, 1)
	updater.semaphore <- struct{}{}
	dt.queueEgressConfig(name)
	updater.processBatch()
	c := egressIdleTestPod("c", "payments", "12")
	assert.NoError(t, informer.GetStore().Add(c))
	dt.observeEgressConfigPod(c, false)
	<-updater.semaphore
	updater.wg.Wait()
	assert.ElementsMatch(t, []runtime.Object{a, b, c}, recorder.objects, "the pending group notification already covers the join")

	// The store has the correction but its callback has not updated the counters yet.
	corrected := b.DeepCopy()
	corrected.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout] = "12"
	assert.NoError(t, informer.GetStore().Update(corrected))
	replacement := c.DeepCopy()
	replacement.UID = "replacement"
	assert.NoError(t, informer.GetStore().Update(replacement))
	dt.observeEgressConfigPod(c, false)
	assert.Len(t, recorder.objects, 3, "do not warn a replacement about a conflict already resolved in the cache")
	assert.True(t, dt.pendingServiceOps[name].EgressConfigDirty, "reconsider the conflict once the cache and counters agree")
}

func TestReconcileEgressIdleTimeoutDoesNotWriteBlockedConfiguration(t *testing.T) {
	serviceName := outboundServiceName("payments")
	for _, test := range []struct {
		name   string
		pods   []*v1.Pod
		byo    bool
		reason string
	}{
		{name: "no members"},
		{name: "conflict", pods: []*v1.Pod{
			egressIdleTestPod("a", "payments", "12"), egressIdleTestPod("b", "payments", "20"),
		}, reason: consts.ServiceEgressGatewayReasonConfigConflict},
		{name: "invalid", pods: []*v1.Pod{egressIdleTestPod("a", "payments", "bad")}, reason: consts.ServiceEgressGatewayReasonInvalidConfig},
		{name: "BYO configuration refused", pods: []*v1.Pod{egressIdleTestPod("a", "payments", "12")}, byo: true, reason: consts.ServiceEgressGatewayReasonInvalidConfig},
		{name: "BYO selector alone", pods: []*v1.Pod{egressIdleTestPod("a", "payments", "")}, byo: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dt := newTestDiffTracker()
			if test.byo {
				dt.setBYONATGatewayID(serviceName, "/subscriptions/sub/resourceGroups/customer/providers/Microsoft.Network/natGateways/payments")
				for _, pod := range test.pods {
					if pod.Annotations == nil {
						pod.Annotations = map[string]string{}
					}
					pod.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup] = "customer"
				}
			}
			dt.egressPodInformer = newEgressIdleTestInformer(t, test.pods...)
			seedEgressIdleTestVotes(t, dt)
			dt.NRPResources.NATGateways.Insert(serviceName)
			dt.queueEgressConfig(serviceName)
			for _, pod := range test.pods {
				dt.pendingPods[serviceName] = append(dt.pendingPods[serviceName], PendingPodUpdate{
					PodKey: pod.Namespace + "/" + pod.Name, PodUID: string(pod.UID),
					Location: pod.Status.HostIP, Address: pod.Status.PodIP,
				})
			}
			recorder := record.NewFakeRecorder(20)
			dt.SetEventRecorder(recorder)
			assert.NoError(t, dt.reconcileEgressConfig(context.Background(), serviceName))
			if test.reason == "" {
				assert.Empty(t, recorder.Events)
			} else if assert.NotEmpty(t, recorder.Events) {
				assert.Contains(t, <-recorder.Events, test.reason)
			}
		})
	}
}

func TestServiceUpdaterOutboundUpdateWithoutMembersIsCountedAsSkipped(t *testing.T) {
	RegisterMetrics()

	dt := newTestDiffTracker()
	dt.egressPodInformer = newEgressIdleTestInformer(t)
	seedEgressIdleTestVotes(t, dt)
	serviceName := outboundServiceName("outbound-update")
	dt.pendingServiceOps[serviceName] = &ServiceOperationState{
		ServiceName: serviceName,
		Config:      NewOutboundServiceConfig(serviceName, &OutboundConfig{}),
		State:       StateUpdateInProgress,
	}

	before, err := testutil.GetCounterMetricValue(outboundServiceUpdatesSkippedTotal)
	assert.NoError(t, err)

	got := &outboundCompletion{}
	updater := outboundUpdater(dt, got)
	updater.processBatch()
	updater.wg.Wait()

	called, success, opErr := got.result()
	assert.True(t, called, "the operation must be completed so the state machine does not strand")
	assert.True(t, success, "an identity without members has no configuration to apply")
	assert.NoError(t, opErr)

	after, err := testutil.GetCounterMetricValue(outboundServiceUpdatesSkippedTotal)
	assert.NoError(t, err)
	assert.Equal(t, 1.0, after-before, "a no-op reconciliation must be counted exactly once")
}

// newRetryTimerTestUpdater builds an updater whose fired timer is observable as a buffered token.
func newRetryTimerTestUpdater(t *testing.T) (*ServiceUpdater, *DiffTracker) {
	t.Helper()
	dt := newTestDiffTracker()
	ctx, cancel := context.WithCancel(context.Background())
	s := &ServiceUpdater{
		diffTracker: dt,
		ctx:         ctx,
		cancel:      cancel,
		activeOps:   make(map[string]bool),
		retryTimers: make(map[string]*time.Timer),
		logger:      dt.logger,
	}
	return s, dt
}

// TestServiceUpdaterStop_CancelsPendingRetryTimers pins that a parked operation's self-arm cannot
// outlive the updater. Those timers are not tracked by wg nor bound to ctx, so unless Stop cancels
// them each keeps the whole DiffTracker reachable and then fires into a stopped updater. The
// still-running case is the control: the timer is the only thing that re-arms a parked service.
func TestServiceUpdaterStop_CancelsPendingRetryTimers(t *testing.T) {
	stopped, stoppedDT := newRetryTimerTestUpdater(t)
	stopped.scheduleRetry("svc-lb", 60*time.Millisecond)
	stopped.Stop()

	time.Sleep(200 * time.Millisecond)
	assert.Empty(t, stoppedDT.serviceUpdaterTrigger,
		"a retry timer must not push a trigger token into a stopped updater")
	assert.Empty(t, len(stopped.retryTimers), "Stop must release the retained timers")

	// Control: an updater that is still running must still be re-armed by the same mechanism.
	running, runningDT := newRetryTimerTestUpdater(t)
	defer running.Stop()
	running.scheduleRetry("svc-lb", 60*time.Millisecond)

	assert.Eventually(t, func() bool {
		return len(runningDT.serviceUpdaterTrigger) > 0
	}, 2*time.Second, 20*time.Millisecond,
		"control: the self-arm is the only driver for a parked service and must still fire")
}

// TestServiceUpdaterScheduleRetry_ReplacesPendingTimer pins that repeated backoff passes for the
// same service do not accumulate timers, each holding the DiffTracker until it fires.
func TestServiceUpdaterScheduleRetry_ReplacesPendingTimer(t *testing.T) {
	s, _ := newRetryTimerTestUpdater(t)
	defer s.Stop()

	for i := 0; i < 5; i++ {
		s.scheduleRetry("svc-lb", time.Hour)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Len(t, s.retryTimers, 1, "re-arming the same service must replace its pending revisit, not add one")
}

// TestGuardDeleteOutboundService_NATDeleteFailureRetainsLastPodFinalizer pins the failure half of
// the drain-before-release ordering.
//
// The happy path is guarded by RemovesLastPodFinalizerOnlyAfterNATGatewayDeletion, but nothing
// covered the case where the NAT Gateway delete FAILS. The finalizer must stay attached: releasing
// it lets the pod disappear while its NAT Gateway is still live in Azure, which is exactly the
// traffic-blackhole the finalizer exists to prevent. Structurally the sweep sits inside the
// lastErr == nil branch, but without this test that guard can be deleted with no signal.
func TestGuardDeleteOutboundService_NATDeleteFailureRetainsLastPodFinalizer(t *testing.T) {
	const (
		serviceName = "egress-nat-fail-natgw"
		podNS       = "default"
		podName     = "egress-last-pod"
		podUID      = "pod-uid-nat-fail"
	)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:       podName,
			Namespace:  podNS,
			UID:        types.UID(podUID),
			Finalizers: []string{ServiceGatewayPodCleanupFinalizer},
		},
	}
	kube := fake.NewSimpleClientset(pod)

	m := newOutboundMocks(ctrl)
	m.expectNoDisassociation()
	m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).AnyTimes()
	// The NAT Gateway teardown fails, so the Azure resource is still live afterwards.
	m.nat.EXPECT().Delete(gomock.Any(), "rg", serviceName).Return(errors.New("nat gateway delete failed")).Times(1)
	m.expectOwnedPublicIPs(serviceName, 1)
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPName(serviceName)).Return(nil).AnyTimes()
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPNameV6(serviceName)).Return(nil).AnyTimes()

	dt := newOutboundDiffTracker(serviceName, m, kube)
	dt.pendingPodDeletions[podNS+"/"+podName] = &PendingPodDeletion{
		Namespace:   podNS,
		Name:        podName,
		UID:         podUID,
		ServiceName: serviceName,
		Addresses:   []string{"10.244.0.5"},
		IsLastPod:   true,
	}

	got := &outboundCompletion{}
	outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")

	called, success, _ := got.result()
	assert.True(t, called)
	assert.False(t, success, "a delete whose NAT Gateway teardown failed must be reported as failed")

	live, err := kube.CoreV1().Pods(podNS).Get(context.Background(), podName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.True(t, hasPodFinalizer(live),
		"the last pod must keep its cleanup finalizer while the NAT Gateway is still live in Azure")

	_, stillPending := dt.pendingPodDeletions[podNS+"/"+podName]
	assert.True(t, stillPending,
		"the last-pod entry must survive so the retried delete can release the finalizer")
}

// TestGuardDeleteOutboundService_FinalizerReleasedOnRetryAfterNATFailure pins the other direction of
// the same invariant: the pod must not be stranded Terminating forever.
//
// Holding the finalizer through a failed teardown is only correct if a later successful attempt
// actually releases it. Without this, a fix that permanently held the finalizer on any prior failure
// would look correct to the test above while blocking node drain and namespace deletion indefinitely.
func TestGuardDeleteOutboundService_FinalizerReleasedOnRetryAfterNATFailure(t *testing.T) {
	const (
		serviceName = "egress-nat-retry-natgw"
		podNS       = "default"
		podName     = "egress-last-pod"
		podUID      = "pod-uid-nat-retry"
	)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	kube := fake.NewSimpleClientset(&v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:       podName,
			Namespace:  podNS,
			UID:        types.UID(podUID),
			Finalizers: []string{ServiceGatewayPodCleanupFinalizer},
		},
	})

	m := newOutboundMocks(ctrl)
	m.expectNoDisassociation()
	m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).AnyTimes()
	// First attempt fails, second succeeds.
	gomock.InOrder(
		m.nat.EXPECT().Delete(gomock.Any(), "rg", serviceName).Return(errors.New("nat gateway delete failed")).Times(1),
		m.nat.EXPECT().Delete(gomock.Any(), "rg", serviceName).Return(nil).Times(1),
	)
	m.expectOwnedPublicIPs(serviceName, 2)
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPName(serviceName)).Return(nil).AnyTimes()
	m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPNameV6(serviceName)).Return(nil).AnyTimes()

	dt := newOutboundDiffTracker(serviceName, m, kube)
	entry := &PendingPodDeletion{
		Namespace:   podNS,
		Name:        podName,
		UID:         podUID,
		ServiceName: serviceName,
		Addresses:   []string{"10.244.0.5"},
		IsLastPod:   true,
	}
	dt.pendingPodDeletions[podNS+"/"+podName] = entry

	updater := outboundUpdater(dt, &outboundCompletion{})
	updater.deleteOutboundService(serviceName, "corr-1")

	live, err := kube.CoreV1().Pods(podNS).Get(context.Background(), podName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.True(t, hasPodFinalizer(live), "precondition: the failed attempt must retain the finalizer")

	got := &outboundCompletion{}
	outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr-2")

	_, success, completionErr := got.result()
	assert.True(t, success, "the retried delete must succeed: %v", completionErr)

	live, err = kube.CoreV1().Pods(podNS).Get(context.Background(), podName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.False(t, hasPodFinalizer(live),
		"a successful retry must release the finalizer, or the pod stays Terminating forever")
}

// TestRefreshOperationGauges_ReflectsPodDrivenAndAbortedOperations pins that the periodic recompute
// converges on the truth for operations the four event-driven refresh points never see.
//
// Outbound services are created only by pod events, so a gauge refreshed solely from
// AddService/UpdateService/DeleteService/OnServiceCreationComplete never counts the egress fleet.
// The abort path is the mirror: it untracks the operation, so a stale count has nothing left to
// bring it back down and pages forever on an idle cluster.
func TestRefreshOperationGauges_ReflectsPodDrivenAndAbortedOperations(t *testing.T) {
	RegisterMetrics()
	pendingServiceOperations.Reset()

	s, dt := newRetryTimerTestUpdater(t)
	defer s.Stop()

	// A pod-driven outbound operation: created by AddPod, which does not refresh the gauges.
	dt.AddPodWithUID(outboundServiceName("team-egress"), "team/pod", "pod-uid", "10.0.0.1", "10.244.0.5")

	dt.mu.Lock()
	tracked := len(dt.pendingServiceOps)
	dt.mu.Unlock()
	assert.Equal(t, 1, tracked, "the pod must have created an outbound operation")

	s.refreshOperationGauges()
	after, err := testutil.GetGaugeMetricValue(pendingServiceOperations.WithLabelValues("not_started", "outbound"))
	assert.NoError(t, err)
	assert.Equal(t, float64(1), after, "the recompute must count a pod-driven outbound operation")

	// Aborting untracks it; the recompute must drop the count rather than leave a phantom.
	dt.mu.Lock()
	delete(dt.pendingServiceOps, outboundServiceName("team-egress"))
	dt.mu.Unlock()

	s.refreshOperationGauges()
	cleared, err := testutil.GetGaugeMetricValue(pendingServiceOperations.WithLabelValues("not_started", "outbound"))
	assert.NoError(t, err)
	assert.Zero(t, cleared, "an untracked operation must not leave a phantom count")
}

// TestCreateInboundService_StatusPatchFailureKeepsLoadBalancerLive pins that a failed Kubernetes
// status write does not un-provision a service Azure and NRP have already accepted.
//
// The status write touches only Kubernetes, so failing it leaves the PIP, the LoadBalancer and the
// ServiceGateway registration in place. Recording the registration only after that write would
// demote the operation to StateNotStarted with no LoadBalancer tracked, and isServiceReadyToSync
// then withholds the service's endpoints - leaving a public IP with no backends until the patch
// eventually succeeds. The successful write is the control.
func TestCreateInboundService_StatusPatchFailureKeepsLoadBalancerLive(t *testing.T) {
	const uid = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	serviceName := inboundServiceName(uid)

	run := func(t *testing.T, statusPatchFails bool) *DiffTracker {
		t.Helper()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		svc := &v1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: types.UID(uid)},
			Spec: v1.ServiceSpec{
				Type:  v1.ServiceTypeLoadBalancer,
				Ports: []v1.ServicePort{{Port: 80, Protocol: v1.ProtocolTCP}},
			},
		}
		kube := fake.NewSimpleClientset(svc)
		if statusPatchFails {
			// Only the status patch fails; the finalizer add earlier in the create uses update and
			// must still succeed so the run reaches the ServiceGateway registration.
			kube.PrependReactor("patch", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("apiserver unavailable")
			})
		}

		m := newOutboundMocks(ctrl)
		mockLB := mock_loadbalancerclient.NewMockInterface(ctrl)
		m.factory.EXPECT().GetLoadBalancerClient().Return(mockLB).AnyTimes()

		// PIP and LoadBalancer create succeed, and the ServiceGateway registration succeeds, so the
		// service is genuinely live in Azure before the status write is attempted.
		m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).Return(nil, notFoundError()).Times(1)
		m.pip.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(&armnetwork.PublicIPAddress{
				Name:       ptr.To(PublicIPName(serviceName)),
				Properties: &armnetwork.PublicIPAddressPropertiesFormat{IPAddress: ptr.To("20.30.40.50")},
			}, nil).AnyTimes()
		mockLB.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(&armnetwork.LoadBalancer{Name: ptr.To(serviceName)}, nil).AnyTimes()
		m.sgw.EXPECT().UpdateServices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil).AnyTimes()

		dt := newTestDiffTracker()
		dt.config = testConfig()
		dt.networkClientFactory = m.factory
		dt.kubeClient = kube

		s := NewServiceUpdater(context.Background(), dt, func(string, bool, error) {}, dt.serviceUpdaterTrigger)
		s.createInboundService(serviceName, makeInboundConfig(80), "corr")
		return dt
	}

	failed := run(t, true)
	failed.mu.Lock()
	liveAfterFailure := failed.NRPResources.LoadBalancers.Has(serviceName)
	readyAfterFailure := failed.isServiceReadyToSync(serviceName, true)
	failed.mu.Unlock()
	assert.True(t, liveAfterFailure,
		"the LoadBalancer is registered in NRP, so a failed Kubernetes status write must not un-track it")
	assert.True(t, readyAfterFailure,
		"its endpoints must still publish, or the public IP serves nothing")

	ok := run(t, false)
	ok.mu.Lock()
	liveAfterSuccess := ok.NRPResources.LoadBalancers.Has(serviceName)
	ok.mu.Unlock()
	assert.True(t, liveAfterSuccess, "control: a successful create tracks the LoadBalancer")
}

// TestDeleteOutboundService_CountsSwallowedDisassociationFailure pins that a delete sub-step which
// fails and is continued past is still counted.
//
// The deletion proceeds deliberately, because the later steps free the resources, and it is recorded
// as a successful delete. Logging that at V(4) left a sustained NRP failure invisible in both metrics
// and production logs while every deleted service kept a stale ServiceGateway association. The
// successful disassociation is the control.
func TestDeleteOutboundService_CountsSwallowedDisassociationFailure(t *testing.T) {
	const serviceName = "egress-uid-natgw"
	cfg := testConfig()

	run := func(t *testing.T, disassociationFails bool) float64 {
		t.Helper()
		RegisterMetrics()
		deleteSubstepFailuresTotal.Reset()

		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		m := newOutboundMocks(ctrl)

		gateway := &armnetwork.NatGateway{
			Name: ptr.To(serviceName), Tags: managedResourceTags(),
			Properties: &armnetwork.NatGatewayPropertiesFormat{
				ServiceGateway: &armnetwork.SubResource{ID: ptr.To(cfg.ServiceGatewayResourceID())},
			},
		}
		var unlinkErr error
		if disassociationFails {
			unlinkErr = errors.New("NRP unavailable")
		}
		m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, nil).Return(gateway, nil).Times(1)
		m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(1)
		m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).Return(nil, unlinkErr).Times(1)
		m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)
		m.nat.EXPECT().Delete(gomock.Any(), "rg", serviceName).Return(nil).Times(1)
		m.expectOwnedPublicIPs(serviceName, 1)
		m.pip.EXPECT().Delete(gomock.Any(), "rg", gomock.Any()).Return(nil).Times(2)

		dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
		completion := &outboundCompletion{}
		s := outboundUpdater(dt, completion)
		s.deleteOutboundService(serviceName, "corr")
		called, success, completionErr := completion.result()
		assert.True(t, called)
		assert.True(t, success)
		assert.NoError(t, completionErr)

		got, err := testutil.GetCounterMetricValue(deleteSubstepFailuresTotal.WithLabelValues(deleteStepDisassociateNAT))
		assert.NoError(t, err)
		return got
	}

	assert.Equal(t, float64(1), run(t, true),
		"a swallowed disassociation failure must be counted, or a sustained NRP failure is invisible")
	assert.Zero(t, run(t, false), "control: a successful disassociation counts nothing")
}

const byoNATGatewayRG = "byo-rg"

func byoNATGatewayARMID(name string) string {
	return "/subscriptions/sub/resourceGroups/" + byoNATGatewayRG + "/providers/Microsoft.Network/natGateways/" + name
}

func wantedCalls(wanted bool) int {
	if wanted {
		return 1
	}
	return 0
}

func byoNATGateway(name string) *armnetwork.NatGateway {
	return &armnetwork.NatGateway{
		ID:       ptr.To(byoNATGatewayARMID(name)),
		Name:     ptr.To(name),
		Etag:     ptr.To(`W/"byo-etag"`),
		SKU:      &armnetwork.NatGatewaySKU{Name: ptr.To(armnetwork.NatGatewaySKUNameStandardV2)},
		Location: ptr.To("eastus"),
		Tags:     map[string]*string{"owner": ptr.To("team-a")},
		Zones:    []*string{ptr.To("1")},
		Properties: &armnetwork.NatGatewayPropertiesFormat{
			IdleTimeoutInMinutes: ptr.To[int32](10),
			Nat64:                ptr.To(armnetwork.Nat64StateEnabled),
			SourceVirtualNetwork: &armnetwork.SubResource{ID: ptr.To("/subscriptions/sub/resourceGroups/owner-rg/providers/Microsoft.Network/virtualNetworks/owner-vnet")},
			PublicIPAddresses:    []*armnetwork.SubResource{{ID: ptr.To("pip-v4")}},
			PublicIPAddressesV6:  []*armnetwork.SubResource{{ID: ptr.To("pip-v6")}},
			PublicIPPrefixes:     []*armnetwork.SubResource{{ID: ptr.To("prefix-v4")}},
			PublicIPPrefixesV6:   []*armnetwork.SubResource{{ID: ptr.To("prefix-v6")}},
			ProvisioningState:    ptr.To(armnetwork.ProvisioningStateSucceeded),
		},
	}
}

func byoPod(rawLabel, resourceGroup string) *v1.Pod {
	return egressTestPod("pod", "pod-uid", rawLabel, resourceGroup)
}

func egressTestPod(name string, uid types.UID, identity, resourceGroup string) *v1.Pod {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: uid},
		Status:     v1.PodStatus{Phase: v1.PodPending, HostIP: "10.0.0.1", PodIP: "10.0.0.2"},
	}
	if identity != "" {
		pod.Labels = map[string]string{consts.PodLabelServiceEgressGateway: identity}
	}
	if resourceGroup != "" {
		pod.Annotations = map[string]string{consts.PodAnnotationServiceEgressGatewayResourceGroup: resourceGroup}
	}
	return pod
}

func drainEvents(rec *record.FakeRecorder) []string {
	var events []string
	for {
		select {
		case e := <-rec.Events:
			events = append(events, e)
		default:
			return events
		}
	}
}

func TestSetBYONATGatewayID(t *testing.T) {
	dt := newTestDiffTracker()
	identity := outboundServiceName("payments")
	id := byoNATGatewayARMID("payments")
	const contenders = 8
	start := make(chan struct{})
	results := make(chan bool, contenders)
	for i := 0; i < contenders; i++ {
		go func() {
			<-start
			target := id
			if i%2 == 0 {
				target = strings.ToUpper(target)
			}
			results <- dt.setBYONATGatewayID(strings.ToUpper(identity), target)
		}()
	}
	close(start)
	freshRecords := 0
	for i := 0; i < contenders; i++ {
		if <-results {
			freshRecords++
		}
	}
	assert.Equal(t, 1, freshRecords)
	assert.Equal(t, strings.ToLower(id), strings.ToLower(dt.byoNATGatewayID(identity)))
	assert.False(t, dt.setBYONATGatewayID(identity, id))
	assert.False(t, dt.setBYONATGatewayID(strings.ToUpper(identity), ""))
	assert.Empty(t, dt.byoNATGatewayID(identity))
	assert.True(t, dt.setBYONATGatewayID(identity, id))
}

func TestManagedCreationCannotManufacturePublicIPOwnership(t *testing.T) {
	const rawLabel = "payments"
	identity := outboundServiceName(rawLabel)
	for _, tc := range []struct {
		name  string
		tags  map[string]*string
		owned bool
	}{
		{name: "untagged"},
		{name: "unknown marker", tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("other")}},
		{name: "nil marker", tags: map[string]*string{consts.ServiceGatewayManagedTagKey: nil}},
		{name: "empty marker", tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("")}},
		{name: "uppercase marker", tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("TRUE")}},
		{name: "marker with whitespace", tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("true ")}},
		{name: "old identity tag", tags: map[string]*string{"k8s-azure-egress-identity": ptr.To(rawLabel)}},
		{name: "old inbound marker", tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("inbound")}},
		{name: "old outbound marker", tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("outbound")}},
		{name: "false marker", tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("false")}},
		{name: "managed marker", tags: managedResourceTags(), owned: true},
		{name: "owned retry", tags: map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To(consts.ServiceGatewayManagedTagValue), "extra": ptr.To("keep")}, owned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)
			m.expectNoDisassociation()
			original, _, _ := buildOutboundServiceResources(identity, baseEgressConfig(false), testConfig())
			stored := &original[0]
			stored.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			stored.Etag, stored.Tags = ptr.To(`W/"pip-version"`), tc.tags
			pipWrites, natWrites, pipDeletes := 0, 0, 0
			m.pip.EXPECT().Get(gomock.Any(), "rg", gomock.Any(), nil).DoAndReturn(
				func(_ context.Context, _, name string, _ *string) (*armnetwork.PublicIPAddress, error) {
					if name != PublicIPName(identity) {
						return nil, notFoundError()
					}
					result := *stored
					return &result, nil
				}).AnyTimes()
			m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", PublicIPName(identity), gomock.Any()).DoAndReturn(
				func(_ context.Context, _, _ string, value armnetwork.PublicIPAddress) (*armnetwork.PublicIPAddress, error) {
					pipWrites++
					stored = &value
					return stored, nil
				}).AnyTimes()
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", identity, gomock.Any()).DoAndReturn(
				func(ctx context.Context, rg, name string, nat armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					natWrites++
					return createdEgressNAT(ctx, rg, name, nat)
				}).AnyTimes()
			m.nat.EXPECT().Delete(gomock.Any(), "rg", identity).Return(nil).AnyTimes()
			m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPName(identity)).DoAndReturn(
				func(context.Context, string, string) error { pipDeletes++; return nil }).AnyTimes()
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).AnyTimes()
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = testConfig(), m.factory
			dt.kubeClient = fake.NewSimpleClientset(byoPod(rawLabel, ""))
			startBaseEgressCreate(dt, identity)
			created := &outboundCompletion{}
			outboundUpdater(dt, created).createOutboundService(identity, &OutboundConfig{}, "corr", "ns", "pod")
			_, success, err := created.result()
			assert.Equal(t, tc.owned, success, "%v", err)
			assert.Zero(t, pipWrites, "reuse a verified address without overwriting it")
			assert.Equal(t, wantedCalls(tc.owned), natWrites)
			assert.Equal(t, tc.tags, stored.Tags, "a managed request must not adopt an existing PIP or discard its tags")
			assert.Equal(t, `W/"pip-version"`, derefString(stored.Etag))
			if !tc.owned {
				assert.True(t, isEgressRejected(err), "%v", err)
			}
			deleted := &outboundCompletion{}
			outboundUpdater(dt, deleted).deleteOutboundService(identity, "corr")
			_, success, err = deleted.result()
			assert.True(t, success, "%v", err)
			assert.Equal(t, wantedCalls(tc.owned), pipDeletes, "only an address already owned before creation may be deleted")
		})
	}
}

func TestServiceUpdaterCleanupManagedOutboundResources(t *testing.T) {
	identity := outboundServiceName("leftover")
	cfg := testConfig()
	boom := errors.New("ARM unavailable")
	owned := &armnetwork.NatGateway{
		Name: ptr.To(identity), Tags: managedResourceTags(), Properties: &armnetwork.NatGatewayPropertiesFormat{},
	}
	missingPIPs := func(m *outboundMocks) {
		for _, name := range OutboundPublicIPNames(identity) {
			m.pip.EXPECT().Get(gomock.Any(), "rg", name, nil).Return(nil, notFoundError()).Times(1)
		}
	}
	for _, tc := range []struct {
		name    string
		setup   func(*outboundMocks)
		wantErr bool
	}{
		{name: "no leftovers require no writes", setup: func(m *outboundMocks) {
			m.expectNoManagedOutboundResources(identity, 1)
		}},
		{name: "foreign NAT and its Public IPs are untouched", setup: func(m *outboundMocks) {
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).
				Return(&armnetwork.NatGateway{Name: ptr.To(identity)}, nil).Times(1)
		}},
		{name: "managed NAT linked to another Service Gateway is untouched", setup: func(m *outboundMocks) {
			_, linked, _ := buildOutboundServiceResources(identity, baseEgressConfig(false), cfg)
			linked.Properties.ServiceGateway.ID = ptr.To(cfg.ServiceGatewayResourceID() + "-other")
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(&linked, nil).Times(1)
		}},
		{name: "NAT used by the default service is untouched", setup: func(m *outboundMocks) {
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(owned, nil).Times(1)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return([]*armnetwork.ServiceGatewayService{{
				Name: ptr.To("default-natgw"), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
					IsDefault: ptr.To(true),
					PublicNatGatewayID: ptr.To(fmt.Sprintf(consts.NatGatewayIDTemplate,
						cfg.networkResourceSubscriptionID(), cfg.ResourceGroup, identity)),
				},
			}}, nil).Times(1)
		}},
		{name: "unreadable NAT is retried", wantErr: true, setup: func(m *outboundMocks) {
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(nil, boom).Times(1)
		}},
		{name: "unknown NAT users are retried", wantErr: true, setup: func(m *outboundMocks) {
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(owned, nil).Times(1)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, boom).Times(1)
		}},
		{name: "failed disassociation prevents deletion", wantErr: true, setup: func(m *outboundMocks) {
			linked := *owned
			linked.Properties = &armnetwork.NatGatewayPropertiesFormat{
				ServiceGateway: &armnetwork.SubResource{ID: ptr.To(cfg.ServiceGatewayResourceID())},
			}
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(&linked, nil).Times(1)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(1)
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", identity, gomock.Any()).Return(nil, boom).Times(1)
		}},
		{name: "failed NAT deletion remains retryable after Public IP checks", wantErr: true, setup: func(m *outboundMocks) {
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(owned, nil).Times(1)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(1)
			m.nat.EXPECT().Delete(gomock.Any(), "rg", identity).Return(boom).Times(1)
			missingPIPs(m)
		}},
		{name: "NAT disappears after inspection and its owned Public IPs are still cleaned", setup: func(m *outboundMocks) {
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(owned, nil).Times(1)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(1)
			m.nat.EXPECT().Delete(gomock.Any(), "rg", identity).Return(notFoundError()).Times(1)
			m.expectOwnedPublicIPs(identity, 1)
			for _, name := range OutboundPublicIPNames(identity) {
				m.pip.EXPECT().Delete(gomock.Any(), "rg", name).Return(nil).Times(1)
			}
		}},
		{name: "failed Public IP read is retried", wantErr: true, setup: func(m *outboundMocks) {
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(nil, notFoundError()).Times(1)
			m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(identity), nil).Return(nil, boom).Times(1)
			m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPNameV6(identity), nil).Return(nil, notFoundError()).Times(1)
		}},
		{name: "failed Public IP deletion is retried", wantErr: true, setup: func(m *outboundMocks) {
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(nil, notFoundError()).Times(1)
			ips, _, _ := buildOutboundServiceResources(identity, baseEgressConfig(false), cfg)
			ips[0].Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
			ips[0].Etag = ptr.To(`W/"pip"`)
			m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(identity), nil).
				Return(&ips[0], nil).Times(1)
			m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPNameV6(identity), nil).Return(nil, notFoundError()).Times(1)
			m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPName(identity)).Return(boom).Times(1)
		}},
		{name: "unowned Public IPs are not deleted", setup: func(m *outboundMocks) {
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).Return(nil, notFoundError()).Times(1)
			for _, name := range OutboundPublicIPNames(identity) {
				m.pip.EXPECT().Get(gomock.Any(), "rg", name, nil).
					Return(&armnetwork.PublicIPAddress{Name: ptr.To(name), ID: ptr.To(cfg.managedPublicIPID(name)),
						Properties: &armnetwork.PublicIPAddressPropertiesFormat{ProvisioningState: ptr.To(armnetwork.ProvisioningStateSucceeded)}}, nil).Times(1)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newOutboundMocks(gomock.NewController(t))
			tc.setup(m)
			dt := newTestDiffTracker()
			dt.config, dt.networkClientFactory = cfg, m.factory
			err := outboundUpdater(dt, &outboundCompletion{}).cleanupManagedOutboundResources(context.Background(), identity, "cleanup")
			if tc.wantErr {
				assert.ErrorIs(t, err, boom)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestServiceUpdaterCreateOutboundService_ManagedToBYORetry(t *testing.T) {
	for _, failure := range []string{"nat-create", "sgw-register", "sgw-register-applied"} {
		for _, mode := range []string{"managed", "byo", "byo-cleanup-retry", "byo-prelinked-delete"} {
			for _, dualStack := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/dual=%t", failure, mode, dualStack), func(t *testing.T) {
					ctx := context.Background()
					config := testConfig()
					raw := "retry-egress"
					identity := outboundServiceName(raw)
					switchToBYO := mode != "managed"
					cleanupFailure := mode == "byo-cleanup-retry" || mode == "byo-prelinked-delete"
					pod := egressTestPod("pod", "pod-uid", raw, "")
					pod.Spec.NodeName = "node"
					pod.Status.HostIP, pod.Status.PodIP = "10.0.0.1", "10.244.0.9"
					pod.Status.HostIPs = []v1.HostIP{{IP: pod.Status.HostIP}}
					pod.Status.PodIPs = []v1.PodIP{{IP: pod.Status.PodIP}}
					if dualStack {
						pod.Status.HostIPs = append(pod.Status.HostIPs, v1.HostIP{IP: "fd00::1"})
						pod.Status.PodIPs = append(pod.Status.PodIPs, v1.PodIP{IP: "fd01::9"})
					}
					kube := fake.NewSimpleClientset(pod)
					m := newOutboundMocks(gomock.NewController(t))
					nats := map[string]*armnetwork.NatGateway{
						byoNATGatewayRG + "/" + raw: byoNATGateway(raw),
					}
					if mode == "byo-prelinked-delete" {
						nats[byoNATGatewayRG+"/"+raw].Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(config.ServiceGatewayResourceID())}
					}
					pips := map[string]*armnetwork.PublicIPAddress{}
					services := map[string]*armnetwork.ServiceGatewayService{}
					injected := false
					cleanupFailures := 0
					deleting := false
					byoLinks := 0
					m.nat.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), nil).DoAndReturn(
						func(_ context.Context, rg, name string, _ *string) (*armnetwork.NatGateway, error) {
							stored := nats[rg+"/"+name]
							if stored == nil {
								return nil, notFoundError()
							}
							result := *stored
							if stored.Properties != nil {
								properties := *stored.Properties
								result.Properties = &properties
							}
							return &result, nil
						}).AnyTimes()
					m.nat.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
						func(_ context.Context, rg, name string, nat armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
							if rg == "rg" && failure == "nat-create" && !injected {
								injected = true
								return nil, errors.New("transient NAT creation failure")
							}
							if rg == byoNATGatewayRG && natGatewayServiceGatewayID(&nat) != "" {
								byoLinks++
								assert.Empty(t, pips, "managed Public IPs must be cleaned before linking BYO")
								assert.NotContains(t, nats, "rg/"+identity, "managed NAT must be cleaned before linking BYO")
							}
							nat.Etag = ptr.To(`W/"nat-version"`)
							nat.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
							for _, refs := range [][]*armnetwork.SubResource{nat.Properties.PublicIPAddresses, nat.Properties.PublicIPAddressesV6} {
								for _, ref := range refs {
									for _, pip := range pips {
										if strings.EqualFold(*ref.ID, *pip.ID) {
											pip.Properties.NatGateway = &armnetwork.NatGateway{ID: nat.ID}
										}
									}
								}
							}
							nats[rg+"/"+name] = &nat
							return &nat, nil
						}).AnyTimes()
					m.nat.EXPECT().Delete(gomock.Any(), "rg", identity).DoAndReturn(
						func(context.Context, string, string) error {
							if nat := nats["rg/"+identity]; nat != nil {
								assert.Empty(t, natGatewayServiceGatewayID(nat), "unlink the managed NAT before deleting it")
							}
							if service := services[identity]; service != nil {
								assert.NotEqual(t, fmt.Sprintf(consts.NatGatewayIDTemplate, config.networkResourceSubscriptionID(), "rg", identity),
									ptr.Deref(service.Properties.PublicNatGatewayID, ""), "clear the managed registration before deleting its NAT")
							}
							delete(nats, "rg/"+identity)
							for _, pip := range pips {
								pip.Properties.NatGateway = nil
							}
							return nil
						}).AnyTimes()
					m.pip.EXPECT().Get(gomock.Any(), "rg", gomock.Any(), nil).DoAndReturn(
						func(_ context.Context, _, name string, _ *string) (*armnetwork.PublicIPAddress, error) {
							if pip := pips[name]; pip != nil {
								result := *pip
								return &result, nil
							}
							return nil, notFoundError()
						}).AnyTimes()
					m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", gomock.Any(), gomock.Any()).DoAndReturn(
						func(_ context.Context, _, name string, pip armnetwork.PublicIPAddress) (*armnetwork.PublicIPAddress, error) {
							pip.Etag = ptr.To(`W/"pip-version"`)
							pip.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
							pips[name] = &pip
							return &pip, nil
						}).AnyTimes()
					m.pip.EXPECT().Delete(gomock.Any(), "rg", gomock.Any()).DoAndReturn(
						func(_ context.Context, _, name string) error {
							if cleanupFailure && (cleanupFailures == 0 || mode == "byo-prelinked-delete" && deleting && cleanupFailures == 1) {
								cleanupFailures++
								return errors.New("transient Public IP cleanup failure")
							}
							delete(pips, name)
							return nil
						}).AnyTimes()
					m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").DoAndReturn(
						func(context.Context, string, string) ([]*armnetwork.ServiceGatewayService, error) {
							var result []*armnetwork.ServiceGatewayService
							for _, service := range services {
								serviceCopy := *service
								properties := *service.Properties
								serviceCopy.Properties = &properties
								result = append(result, &serviceCopy)
							}
							return result, nil
						}).AnyTimes()
					m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).DoAndReturn(
						func(_ context.Context, _, _ string, request armnetwork.ServiceGatewayUpdateServicesRequest) error {
							failAfterWrite := failure == "sgw-register-applied" && !injected
							if failure == "sgw-register" && !injected {
								injected = true
								return errors.New("transient SGW registration failure")
							}
							for _, entry := range request.ServiceRequests {
								name := ptr.Deref(entry.Service.Name, "")
								if ptr.Deref(entry.IsDelete, false) {
									delete(services, name)
								} else {
									services[name] = entry.Service
								}
							}
							if failAfterWrite {
								injected = true
								return errors.New("registration applied before its response failed")
							}
							return nil
						}).AnyTimes()

					dt := newTestDiffTracker()
					dt.config, dt.kubeClient, dt.networkClientFactory = config, kube, m.factory
					dt.clusterHasIPv6.Store(dualStack)
					dt.egressPodInformer = newEgressIdleTestInformer(t, pod)
					seedEgressIdleTestVotes(t, dt)
					updater := outboundUpdater(dt, &outboundCompletion{})
					updater.onComplete = dt.OnServiceCreationComplete
					dt.podInformerAddPod(pod)
					dispatchCreate := func() {
						op := dt.pendingServiceOps[identity]
						op.State = StateCreationInProgress
						snapshot := op.Config
						op.InFlightConfig = &snapshot
						updater.createOutboundService(identity, snapshot.OutboundConfig, "retry", "ns", "pod")
					}
					dispatchCreate()
					assert.True(t, injected)
					assert.Equal(t, StateNotStarted, dt.pendingServiceOps[identity].State)
					assert.Equal(t, 1, dt.pendingServiceOps[identity].RetryCount)
					assert.Empty(t, dt.byoNATGatewayID(identity))
					assert.NotEmpty(t, pips)

					pod, err := kube.CoreV1().Pods("ns").Get(ctx, "pod", metav1.GetOptions{})
					assert.NoError(t, err)
					if switchToBYO {
						pod.Annotations = map[string]string{consts.PodAnnotationServiceEgressGatewayResourceGroup: byoNATGatewayRG}
						_, err = kube.CoreV1().Pods("ns").Update(ctx, pod, metav1.UpdateOptions{})
						assert.NoError(t, err)
					}
					dispatchCreate()
					if cleanupFailure {
						assert.Equal(t, 1, cleanupFailures)
						assert.Equal(t, StateNotStarted, dt.pendingServiceOps[identity].State)
						assert.Equal(t, 2, dt.pendingServiceOps[identity].RetryCount)
						assert.Zero(t, byoLinks, "cleanup failures must prevent a new BYO link")
						assert.NotEmpty(t, pips)
						assert.Equal(t, mode == "byo-prelinked-delete", dt.byoNATGatewayID(identity) != "")
						if mode == "byo-cleanup-retry" {
							dispatchCreate()
						}
					}
					if mode != "byo-prelinked-delete" {
						assert.Equal(t, StateUpdateInProgress, dt.pendingServiceOps[identity].State, "successful registration queues the normal vote check")
						if switchToBYO {
							assert.Equal(t, byoNATGatewayARMID(raw), dt.byoNATGatewayID(identity))
							assert.Equal(t, byoNATGatewayARMID(raw), ptr.Deref(services[identity].Properties.PublicNatGatewayID, ""))
						}
						for _, address := range PodEgressAddresses(pod) {
							location, ok := NodeLocationForAddress(PodNodeLocationsByFamily(pod), address)
							assert.True(t, ok)
							dt.NRPResources.Locations[location] = NRPLocation{
								Addresses: map[string]NRPAddress{address: {Services: utilsets.NewString(identity)}},
							}
						}
					}
					now := metav1.Now()
					pod.DeletionTimestamp = &now
					_, err = kube.CoreV1().Pods("ns").Update(ctx, pod, metav1.UpdateOptions{})
					assert.NoError(t, err)
					dt.podInformerRemovePod(pod)
					if mode != "byo-prelinked-delete" {
						assert.Equal(t, StateDeletionPending, dt.pendingServiceOps[identity].State)
						if assert.Contains(t, dt.pendingPodDeletions, "ns/pod") {
							assert.True(t, dt.pendingPodDeletions["ns/pod"].IsLastPod)
						}
						dt.NRPResources.Locations = map[string]NRPLocation{}
						dt.CheckPendingServiceDeletions()
					}
					assert.Equal(t, StateDeletionInProgress, dt.pendingServiceOps[identity].State)
					deleting = true
					updater.deleteOutboundService(identity, "delete")
					if mode == "byo-prelinked-delete" {
						assert.Equal(t, 2, cleanupFailures)
						assert.Contains(t, dt.pendingServiceOps, identity)
						assert.Equal(t, byoNATGatewayARMID(raw), dt.byoNATGatewayID(identity))
						assert.NotEmpty(t, pips, "a failed cleanup must keep its retry obligation")
						updater.deleteOutboundService(identity, "delete-retry")
					}
					assert.NotContains(t, dt.pendingServiceOps, identity)
					assert.Empty(t, dt.pendingPodDeletions)
					assert.Empty(t, dt.byoNATGatewayID(identity))
					assert.Empty(t, services)
					deleted, err := kube.CoreV1().Pods("ns").Get(ctx, "pod", metav1.GetOptions{})
					assert.NoError(t, err)
					assert.False(t, hasPodFinalizer(deleted))
					assert.Contains(t, nats, byoNATGatewayRG+"/"+raw)
					assert.Empty(t, natGatewayServiceGatewayID(nats[byoNATGatewayRG+"/"+raw]))
					assert.Empty(t, pips, "successful deletion must not forget the earlier managed Public IPs")
					assert.NotContains(t, nats, "rg/"+identity, "successful deletion must not forget the earlier managed NAT")
				})
			}
		}
	}
}

func TestServiceUpdaterCreateOutboundService_BYONATGateway(t *testing.T) {
	const egressIdentity = "byo-egress"
	serviceName := outboundServiceName(egressIdentity)
	cfg := testConfig()
	serviceGatewayID := cfg.ServiceGatewayResourceID()
	forbidden := &azcore.ResponseError{StatusCode: http.StatusForbidden}
	boom := errors.New("ARM failure")
	named := byoNATGatewayRG
	ips, _, _ := buildOutboundServiceResources(serviceName, baseEgressConfig(false), cfg)
	failed := ips[0]
	failed.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
	foreign := failed
	foreign.Tags = map[string]*string{consts.ServiceGatewayManagedTagKey: ptr.To("false")}

	for _, tc := range []struct {
		name                string
		annotation          string
		networkSubscription string
		explicitEmpty       bool
		families            []string
		nodeRGExists        bool
		nodeRGForeign       bool
		nodeRGErr           error
		nodeRGPIP           *armnetwork.PublicIPAddress
		staleSnapshot       bool
		byo                 func() *armnetwork.NatGateway
		byoErr              error
		// noRead: the annotation is rejected before any Azure call.
		noRead       bool
		services     []*armnetwork.ServiceGatewayService
		servicesErr  error
		linkErr      error
		registerErr  error
		wantManaged  bool
		wantLink     bool
		wantRegister bool
		wantSuccess  bool
		wantRecorded bool
		checkOrder   bool
		wantEvent    string
		wantErrText  string

		wantEventTexts []string
	}{
		{name: "without the annotation its own cluster resource group NAT Gateway is reused", nodeRGExists: true, wantManaged: true, wantSuccess: true},
		{name: "without the annotation a managed NAT Gateway is created", wantManaged: true, wantSuccess: true},
		{name: "a removed unmanaged gateway no longer blocks managed creation", staleSnapshot: true, wantManaged: true, wantSuccess: true},
		{name: "without the annotation a transient cluster resource group lookup error is retried without an event", nodeRGErr: boom},
		{name: "without the annotation a cluster resource group NAT Gateway not created by this controller is rejected", nodeRGForeign: true,
			wantEvent: egressNATGatewayRejectedReason},
		{name: "links and registers the annotated NAT Gateway", annotation: named, wantRecorded: true, checkOrder: true, byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "failed unowned Public IP does not block BYO", annotation: named, nodeRGPIP: &foreign,
			byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) }, wantRecorded: true,
			wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "failed managed Public IP still blocks BYO", annotation: named, nodeRGPIP: &failed,
			byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) }, wantErrText: "not ready"},
		{name: "selection uses the configured network subscription", annotation: named, networkSubscription: "network-sub",
			byo: func() *armnetwork.NatGateway {
				n := byoNATGateway(egressIdentity)
				n.ID = ptr.To(fmt.Sprintf(consts.NatGatewayIDTemplate, "network-sub", byoNATGatewayRG, egressIdentity))
				return n
			},
			wantRecorded: true, wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "an unrelated node resource group name does not block explicit BYO", annotation: named, staleSnapshot: true,
			wantRecorded: true, byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "whitespace around the annotation, as a YAML block scalar leaves it, is ignored", annotation: " " + named + "\n", wantRecorded: true,
			byo:      func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "a fresh claim reasserts an already linked gateway", annotation: named, wantRecorded: true, byo: func() *armnetwork.NatGateway {
			n := byoNATGateway(egressIdentity)
			n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(strings.ToUpper(serviceGatewayID))}
			return n
		}, wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "linked gateway that is not Succeeded is written again", annotation: named, wantRecorded: true, byo: func() *armnetwork.NatGateway {
			n := byoNATGateway(egressIdentity)
			n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(serviceGatewayID)}
			n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
			return n
		}, wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "a missing same-named gateway is rejected without alternate lookup or managed fallback", annotation: named, byoErr: notFoundError(),
			wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{`NAT Gateway "byo-egress" not found in resource group "byo-rg"`}},
		{name: "an annotated NAT Gateway that cannot be read is rejected, never replaced by a managed one", annotation: named, byoErr: forbidden,
			wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{`Egress identity "byo-egress-natgw" cannot be used`, "access denied when reading"}},
		{name: "a transient read failure of the annotated NAT Gateway is retried without an event", annotation: named, byoErr: boom},
		{name: "an explicitly empty resource group does not select managed egress", explicitEmpty: true, noRead: true,
			wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{"valid Azure resource group name"}},
		{name: "whitespace-only resource group is rejected", annotation: " \n", noRead: true,
			wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{"valid Azure resource group name"}},
		{name: "a full ID is not a resource group name", annotation: byoNATGatewayARMID(egressIdentity), noRead: true,
			wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{"valid Azure resource group name"}},
		{name: "the node resource group is rejected case-insensitively", annotation: "RG", noRead: true,
			wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{"is the cluster resource group"}},
		{name: "wrong SKU is rejected, also while the Service Gateway services cannot be read", annotation: named, byo: func() *armnetwork.NatGateway {
			n := byoNATGateway(egressIdentity)
			n.SKU.Name = ptr.To(armnetwork.NatGatewaySKUNameStandard)
			return n
		}, servicesErr: boom, wantEvent: egressNATGatewayRejectedReason},
		{name: "gateway linked to another Service Gateway is rejected", annotation: named, byo: func() *armnetwork.NatGateway {
			n := byoNATGateway(egressIdentity)
			n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To("/subscriptions/sub/resourceGroups/other/providers/Microsoft.Network/serviceGateways/sgw")}
			return n
		}, wantEvent: egressNATGatewayRejectedReason},
		{name: "a gateway without IPv6 addresses is linked on a dual-stack cluster, its owner adds them", annotation: named, wantRecorded: true,
			families: []string{"IPv4", "IPv6"}, byo: func() *armnetwork.NatGateway {
				n := byoNATGateway(egressIdentity)
				n.Properties.PublicIPAddressesV6, n.Properties.PublicIPPrefixesV6 = nil, nil
				return n
			}, wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "a gateway without addresses is linked, its owner adds them", annotation: named, wantRecorded: true, byo: func() *armnetwork.NatGateway {
			n := byoNATGateway(egressIdentity)
			n.Properties.PublicIPAddresses, n.Properties.PublicIPAddressesV6 = nil, nil
			n.Properties.PublicIPPrefixes, n.Properties.PublicIPPrefixesV6 = nil, nil
			return n
		}, wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "default outbound gateway is rejected", annotation: named, byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			services: []*armnetwork.ServiceGatewayService{{Name: ptr.To("default-natgw"), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
				IsDefault: ptr.To(true), PublicNatGatewayID: ptr.To(strings.ToLower(byoNATGatewayARMID(egressIdentity)))}}},
			wantEvent: egressNATGatewayRejectedReason},
		{name: "a prelinked default outbound gateway is rejected but remains recorded for cleanup", annotation: named, wantRecorded: true,
			byo: func() *armnetwork.NatGateway {
				n := byoNATGateway(egressIdentity)
				n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(serviceGatewayID)}
				return n
			},
			services: []*armnetwork.ServiceGatewayService{{Name: ptr.To("default-natgw"), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
				IsDefault: ptr.To(true), PublicNatGatewayID: ptr.To(byoNATGatewayARMID(egressIdentity))}}},
			wantEvent: egressNATGatewayRejectedReason},
		{name: "an invalid response ID is rejected without writes", annotation: named, byo: func() *armnetwork.NatGateway {
			n := byoNATGateway(egressIdentity)
			n.ID = ptr.To("not-an-arm-id")
			n.Name = ptr.To("wrong-response-name")
			return n
		}, wantErrText: "parsing NAT Gateway ID"},
		{name: "a missing response ID is rejected without writes", annotation: named, byo: func() *armnetwork.NatGateway {
			n := byoNATGateway(egressIdentity)
			n.ID = nil
			return n
		}, wantErrText: "parsing NAT Gateway ID"},
		{name: "an empty successful response never falls back to managed creation", annotation: named,
			byo: func() *armnetwork.NatGateway { return &armnetwork.NatGateway{} }, wantErrText: "parsing NAT Gateway ID"},
		{name: "its own earlier registration does not block a retry", annotation: named, wantRecorded: true, byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			services: []*armnetwork.ServiceGatewayService{{Name: ptr.To(serviceName), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{PublicNatGatewayID: ptr.To(byoNATGatewayARMID(egressIdentity))}}},
			wantLink: true, wantRegister: true, wantSuccess: true, wantEvent: egressNATGatewayLinkedReason},
		{name: "a transient link failure is retried without an event", annotation: named, wantRecorded: true, checkOrder: true, byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			linkErr: boom, wantLink: true},
		{name: "unreadable Service Gateway services are retried, nothing linked", annotation: named, byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			servicesErr: boom},
		{name: "a throttled read of the annotated NAT Gateway is retried without an event", annotation: named,
			byoErr: &azcore.ResponseError{StatusCode: http.StatusTooManyRequests}},
		{name: "a gateway already linked here that cannot be used is rejected and stays recorded for the unlink", annotation: named,
			wantRecorded: true, byo: func() *armnetwork.NatGateway {
				n := byoNATGateway(egressIdentity)
				n.SKU.Name = ptr.To(armnetwork.NatGatewaySKUNameStandard)
				n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(serviceGatewayID)}
				return n
			}, wantEvent: egressNATGatewayRejectedReason},
		{name: "a gateway already linked here stays recorded for the unlink when the Service Gateway services cannot be read", annotation: named,
			wantRecorded: true, byo: func() *armnetwork.NatGateway {
				n := byoNATGateway(egressIdentity)
				n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(serviceGatewayID)}
				return n
			}, servicesErr: boom},
		{name: "a link denied by Azure is rejected and forgotten, so the annotation is read again", annotation: named,
			byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) }, linkErr: forbidden, wantLink: true, wantEvent: egressNATGatewayRejectedReason,
			wantEventTexts: []string{`Egress identity "byo-egress-natgw" cannot use NAT Gateway`, "access denied when linking"}},
		{name: "a link refused with another 4xx is rejected with Azure's error code and forgotten", annotation: named,
			byo:     func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			linkErr: &azcore.ResponseError{StatusCode: http.StatusBadRequest, ErrorCode: "InvalidNatGatewayReference"}, wantLink: true,
			wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{"Azure refused to link it to the Service Gateway (HTTP 400 InvalidNatGatewayReference)"}},
		{name: "a refused link of a gateway already linked here keeps it recorded for the unlink", annotation: named, wantRecorded: true,
			byo: func() *armnetwork.NatGateway {
				n := byoNATGateway(egressIdentity)
				n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(serviceGatewayID)}
				n.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
				return n
			}, linkErr: forbidden, wantLink: true, wantEvent: egressNATGatewayRejectedReason},
		{name: "a link timeout is retried without an event and stays recorded", annotation: named, wantRecorded: true,
			byo:     func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			linkErr: &azcore.ResponseError{StatusCode: http.StatusRequestTimeout}, wantLink: true},
		{name: "a conflicting operation on the link is retried without an event and stays recorded", annotation: named, wantRecorded: true,
			byo:     func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			linkErr: &azcore.ResponseError{StatusCode: http.StatusConflict, ErrorCode: "AnotherOperationInProgress"}, wantLink: true},
		{name: "a stale first link is retried without an event or ownership record", annotation: named, checkOrder: true,
			byo:     func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			linkErr: &azcore.ResponseError{StatusCode: http.StatusPreconditionFailed, ErrorCode: "PreconditionFailed"}, wantLink: true},
		{name: "a gateway without an ETag is retried without writing or recording a new link", annotation: named, checkOrder: true,
			byo: func() *armnetwork.NatGateway {
				n := byoNATGateway(egressIdentity)
				n.Etag = nil
				return n
			}},
		{name: "a link answered 404, its resource group gone, is rejected and forgotten", annotation: named,
			byo:     func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			linkErr: &azcore.ResponseError{StatusCode: http.StatusNotFound, ErrorCode: "ResourceGroupNotFound"}, wantLink: true,
			wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{"(HTTP 404 ResourceGroupNotFound)"}},
		{name: "a link blocked by a resource lock is rejected and forgotten", annotation: named,
			byo:     func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			linkErr: &azcore.ResponseError{StatusCode: http.StatusConflict, ErrorCode: "ScopeLocked"}, wantLink: true,
			wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{"Azure refused to link it to the Service Gateway (HTTP 409 ScopeLocked)"}},
		{name: "a throttled link is retried without an event and stays recorded", annotation: named, wantRecorded: true,
			byo:     func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			linkErr: &azcore.ResponseError{StatusCode: http.StatusTooManyRequests}, wantLink: true},
		{name: "a server error on the link is retried without an event and stays recorded, as the write may have been applied", annotation: named,
			wantRecorded: true, byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			linkErr: &azcore.ResponseError{StatusCode: http.StatusInternalServerError, ErrorCode: "InternalServerError"}, wantLink: true},
		{name: "a gateway read without its properties is rejected, nothing written", annotation: named, byo: func() *armnetwork.NatGateway {
			n := byoNATGateway(egressIdentity)
			n.Properties = nil
			return n
		}, wantEvent: egressNATGatewayRejectedReason, wantEventTexts: []string{"was read without its properties"}},
		{name: "registration failure is retried", annotation: named, wantRecorded: true, checkOrder: true, byo: func() *armnetwork.NatGateway { return byoNATGateway(egressIdentity) },
			wantLink: true, registerErr: boom, wantRegister: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			config := cfg
			config.NetworkResourceSubscriptionID = tc.networkSubscription
			expectedID := fmt.Sprintf(consts.NatGatewayIDTemplate, config.networkResourceSubscriptionID(), byoNATGatewayRG, egressIdentity)
			m := newOutboundMocks(ctrl)
			var operationCtx context.Context
			if tc.nodeRGPIP != nil {
				m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, nil).Return(nil, notFoundError())
				m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).Return(tc.nodeRGPIP, nil)
				m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPNameV6(serviceName), nil).Return(nil, notFoundError())
			} else if tc.annotation != "" {
				m.expectNoManagedOutboundResources(serviceName, wantedCalls(tc.wantLink))
			}
			switch {
			case tc.noRead:
			case tc.annotation == "" && tc.nodeRGExists:
				ips, nat, _ := buildOutboundServiceResources(serviceName, baseEgressConfig(false), config)
				nat.Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
				ips[0].Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateSucceeded)
				ips[0].Properties.NatGateway = &armnetwork.NatGateway{ID: nat.ID}
				m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(&nat, nil).Times(2)
				m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).Return(&ips[0], nil)
			case tc.annotation == "" && tc.nodeRGErr != nil:
				m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(nil, tc.nodeRGErr).Times(1)
			case tc.annotation == "" && tc.nodeRGForeign:
				m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(&armnetwork.NatGateway{Name: ptr.To(serviceName)}, nil).Times(1)
			case tc.annotation == "":
				m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(nil, notFoundError()).Times(2)
			case !tc.noRead:
				var gateway *armnetwork.NatGateway
				if tc.byo != nil {
					gateway = tc.byo()
				}
				m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).
					DoAndReturn(func(ctx context.Context, _, _ string, _ *string) (*armnetwork.NatGateway, error) {
						operationCtx = ctx
						return gateway, tc.byoErr
					}).Times(1)
			}
			servicesReads := 0
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").DoAndReturn(func(context.Context, string, string) ([]*armnetwork.ServiceGatewayService, error) {
				servicesReads++
				return tc.services, tc.servicesErr
			}).MaxTimes(1 + 2*wantedCalls(tc.wantManaged))

			linkCalls := 0
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).
				DoAndReturn(func(_ context.Context, _, _ string, n armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					linkCalls++
					want := tc.byo()
					want.ID = ptr.To(expectedID)
					want.Name = ptr.To(egressIdentity)
					want.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(config.ServiceGatewayResourceID())}
					assert.Equal(t, *want, n, "only the link may change on the owner's NAT Gateway")
					return &n, initialNATPutError(tc.linkErr)
				}).AnyTimes()
			registered := 0
			var registrationCall *gomock.Call
			if tc.wantManaged {
				if !tc.nodeRGExists {
					m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).Return(nil, notFoundError()).Times(2)
					m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", PublicIPName(serviceName), gomock.Any()).DoAndReturn(createdEgressIP)
					m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).DoAndReturn(createdEgressNAT)
				}
				registrationCall = m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)
			} else {
				registrationCall = m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).
					DoAndReturn(func(_ context.Context, _, _ string, req armnetwork.ServiceGatewayUpdateServicesRequest) error {
						registered++
						assert.Equal(t, serviceName, derefString(req.ServiceRequests[0].Service.Name))
						assert.Equal(t, expectedID, derefString(req.ServiceRequests[0].Service.Properties.PublicNatGatewayID))
						return tc.registerErr
					}).AnyTimes()
			}

			dt := newTestDiffTracker()
			dt.config = config
			dt.networkClientFactory = m.factory
			pod := byoPod(egressIdentity, tc.annotation)
			if tc.annotation == "" {
				startBaseEgressCreate(dt, serviceName)
				if tc.nodeRGExists {
					dt.isInitializing = 0
					pod.Status.HostIP, pod.Status.PodIP = "10.0.0.1", "10.0.0.2"
					dt.egressPodInformer = newEgressIdleTestInformer(t, pod)
					seedEgressIdleTestVotes(t, dt)
				}
			}
			if tc.explicitEmpty {
				pod.Annotations = map[string]string{consts.PodAnnotationServiceEgressGatewayResourceGroup: ""}
			}
			dt.kubeClient = fake.NewSimpleClientset(pod)
			if tc.staleSnapshot {
				dt.NRPResources.UnmanagedNATGateways = utilsets.NewString(serviceName)
			}
			rec := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(10)}
			dt.eventRecorder = rec
			got := &outboundCompletion{}
			updater := outboundUpdater(dt, got)
			if tc.checkOrder {
				defer assertOutboundCreationOrder(t, updater, serviceName, &operationCtx, &rec.FakeRecorder, true)()
				registrationCall.Do(func(context.Context, string, string, armnetwork.ServiceGatewayUpdateServicesRequest) {
					assertOutboundRegistrationOrder(t, dt, serviceName)
				})
			}
			updater.createOutboundService(serviceName, &OutboundConfig{IPFamilies: tc.families}, "corr", "ns", "pod")
			for _, object := range rec.objects {
				assert.Equal(t, types.UID("pod-uid"), object.(*v1.Pod).UID, "events must be recorded on the pod whose annotation decided")
			}

			called, success, err := got.result()
			assert.True(t, called)
			assert.Equal(t, tc.wantSuccess, success, "completion error: %v", err)
			if tc.wantSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				assert.False(t, isTerminalError(err), "a failed attempt must be retried, so a fixed annotation is used: %v", err)
				assert.Equal(t, tc.wantEvent == egressNATGatewayRejectedReason, isEgressRejected(err),
					"only BYO admission rejections are classified as egressRejectedError: %v", err)
			}
			if tc.wantErrText != "" {
				assert.ErrorContains(t, err, tc.wantErrText)
			}
			assert.Equal(t, tc.wantSuccess, dt.NRPResources.NATGateways.Has(serviceName))
			assert.Equal(t, wantedCalls(tc.wantLink), linkCalls, "link writes")
			if tc.noRead || tc.byoErr != nil {
				assert.Zero(t, servicesReads, "the Service Gateway is read only for a NAT Gateway that was read")
			}
			if !tc.wantManaged {
				assert.Equal(t, wantedCalls(tc.wantRegister), registered, "registrations")
			}
			if tc.wantRecorded {
				assert.Equal(t, expectedID, dt.byoNATGatewayID(serviceName), "a linked gateway must be recorded so a delete unlinks it")
			} else {
				assert.Empty(t, dt.byoNATGatewayID(serviceName), "a gateway that was never linked must not be unlinked on delete")
			}
			events := drainEvents(&rec.FakeRecorder)
			if tc.wantEvent == "" {
				assert.Empty(t, events)
			} else if assert.Len(t, events, 1) {
				assert.Contains(t, events[0], tc.wantEvent)
				for _, text := range tc.wantEventTexts {
					assert.Contains(t, events[0], text)
				}
				wantType := v1.EventTypeWarning
				if tc.wantEvent != egressNATGatewayRejectedReason {
					wantType = v1.EventTypeNormal
				}
				assert.True(t, strings.HasPrefix(events[0], wantType), "event %q should be %s", events[0], wantType)
			}
		})
	}
}

func TestServiceUpdaterCreateOutboundService_KeepsLinkedBYONATGateway(t *testing.T) {
	const egressIdentity = "byo-linked"
	serviceName := outboundServiceName(egressIdentity)
	forbidden := &azcore.ResponseError{StatusCode: http.StatusForbidden}
	cfg := testConfig()
	linkedHere := func() *armnetwork.NatGateway {
		n := byoNATGateway(egressIdentity)
		n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(cfg.ServiceGatewayResourceID())}
		return n
	}

	recorded := byoNATGatewayARMID(egressIdentity)
	gone := func() (*armnetwork.NatGateway, error) { return nil, notFoundError() }

	for _, tc := range []struct {
		name     string
		linked   func() (*armnetwork.NatGateway, error)
		services []*armnetwork.ServiceGatewayService
		// Read the current annotation only after the recorded gateway is gone.
		resourceGroup string
		namedErr      error
		readsNamed    bool
		wantManaged   bool
		wantSuccess   bool
		wantRecord    string
		wantRejected  bool
	}{
		{name: "reuses the linked gateway without resolving again", linked: func() (*armnetwork.NatGateway, error) { return linkedHere(), nil },
			resourceGroup: "other-rg", wantSuccess: true, wantRecord: recorded},
		{name: "missing properties do not erase the recorded gateway", linked: func() (*armnetwork.NatGateway, error) {
			n := linkedHere()
			n.Properties = nil
			return n, nil
		}, wantRecord: recorded, wantRejected: true},
		{name: "missing response ID does not erase the recorded gateway", linked: func() (*armnetwork.NatGateway, error) {
			n := linkedHere()
			n.ID = nil
			return n, nil
		}, wantRecord: recorded},
		{name: "an empty successful read retains the recorded gateway", linked: func() (*armnetwork.NatGateway, error) {
			return &armnetwork.NatGateway{}, nil
		}, wantRecord: recorded},
		{name: "a gateway its owner deleted is forgotten and pods without the annotation get a managed one", linked: gone,
			wantManaged: true, wantSuccess: true},
		{name: "a gateway its owner deleted is forgotten and the gateway the pods name now is used", linked: gone,
			resourceGroup: "replacement-rg", readsNamed: true, wantSuccess: true,
			wantRecord: fmt.Sprintf(consts.NatGatewayIDTemplate, "sub", "replacement-rg", egressIdentity)},
		{name: "a gateway its owner deleted is forgotten, and a missing gateway the pods name is rejected, never replaced by a managed one",
			linked: gone, resourceGroup: "missing-rg", namedErr: notFoundError(), readsNamed: true, wantRejected: true},
		{name: "a recorded gateway now used by another service is rejected but stays recorded for the unlink",
			linked: func() (*armnetwork.NatGateway, error) { return linkedHere(), nil },
			services: []*armnetwork.ServiceGatewayService{{Name: ptr.To("other-natgw"), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
				PublicNatGatewayID: ptr.To(byoNATGatewayARMID(egressIdentity))}}},
			wantRecord: recorded, wantRejected: true},
		{name: "an unusable recorded gateway that carries no link of ours is rejected and forgotten", linked: func() (*armnetwork.NatGateway, error) {
			n := byoNATGateway(egressIdentity)
			n.SKU.Name = ptr.To(armnetwork.NatGatewaySKUNameStandard)
			return n, nil
		}, wantRejected: true},
		{name: "a recorded gateway its owner linked to another Service Gateway is rejected and forgotten", linked: func() (*armnetwork.NatGateway, error) {
			n := byoNATGateway(egressIdentity)
			n.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To("/subscriptions/sub/resourceGroups/other-rg/providers/Microsoft.Network/serviceGateways/other")}
			return n, nil
		}, wantRejected: true},
		{name: "an unreadable recorded gateway is rejected, stays recorded, and is never replaced by a managed one",
			linked: func() (*armnetwork.NatGateway, error) { return nil, forbidden }, wantRecord: recorded, wantRejected: true},
		{name: "a recorded gateway that cannot be read for now is retried and stays recorded",
			linked: func() (*armnetwork.NatGateway, error) {
				return nil, &azcore.ResponseError{StatusCode: http.StatusInternalServerError, ErrorCode: "InternalServerError"}
			}, wantRecord: recorded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)
			linked, linkedErr := tc.linked()
			m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).Return(linked, linkedErr).Times(1)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(tc.services, nil).AnyTimes()
			if tc.wantSuccess && !tc.wantManaged {
				m.expectNoManagedOutboundResources(serviceName, 1)
			}
			// The recorded gateway stays selected, but creation still requires a successful reassertion.
			if tc.wantSuccess && !tc.wantManaged && !tc.readsNamed {
				m.nat.EXPECT().CreateOrUpdate(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).Return(nil, nil).Times(1)
			}
			if tc.readsNamed {
				var named *armnetwork.NatGateway
				if tc.namedErr == nil {
					named = byoNATGateway(egressIdentity)
					named.ID = ptr.To(fmt.Sprintf(consts.NatGatewayIDTemplate, cfg.networkResourceSubscriptionID(), tc.resourceGroup, egressIdentity))
				}
				m.nat.EXPECT().Get(gomock.Any(), tc.resourceGroup, egressIdentity, gomock.Any()).Return(named, tc.namedErr).Times(1)
				m.nat.EXPECT().CreateOrUpdate(gomock.Any(), tc.resourceGroup, egressIdentity, gomock.Any()).Return(nil, nil).Times(wantedCalls(tc.namedErr == nil))
			}
			if tc.wantManaged {
				m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(nil, notFoundError()).Times(2)
				m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).Return(nil, notFoundError()).Times(2)
				m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", PublicIPName(serviceName), gomock.Any()).DoAndReturn(createdEgressIP)
				m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).DoAndReturn(createdEgressNAT)
			}
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).AnyTimes()

			dt := newTestDiffTracker()
			dt.config = testConfig()
			dt.networkClientFactory = m.factory
			dt.kubeClient = fake.NewSimpleClientset(byoPod(egressIdentity, tc.resourceGroup))
			if tc.wantManaged {
				startBaseEgressCreate(dt, serviceName)
			}
			rec := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(10)}
			dt.eventRecorder = rec
			dt.setBYONATGatewayID(serviceName, recorded)
			got := &outboundCompletion{}
			outboundUpdater(dt, got).createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")

			_, success, err := got.result()
			assert.Equal(t, tc.wantSuccess, success, "completion error: %v", err)
			if tc.wantSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
			assert.Equal(t, tc.wantRejected, isEgressRejected(err), "%v", err)
			assert.Equal(t, tc.wantRecord, dt.byoNATGatewayID(serviceName))
			events := drainEvents(&rec.FakeRecorder)
			switch {
			case tc.wantRejected:
				if assert.Len(t, events, 1) {
					assert.Contains(t, events[0], egressNATGatewayRejectedReason)
				}
			case tc.wantSuccess && !tc.wantManaged:
				if assert.Len(t, events, 1) {
					assert.Contains(t, events[0], egressNATGatewayLinkedReason)
				}
			default:
				assert.Empty(t, events)
			}
			for _, object := range rec.objects {
				assert.Equal(t, types.UID("pod-uid"), object.(*v1.Pod).UID, "the identity's events go to its member pod")
			}
		})
	}
}

func TestBYOCreationCoexistsWithRecoveredInboundIdentity(t *testing.T) {
	for _, rawIdentity := range []string{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "payments-lb", "payments-natgw", "default-natgw"} {
		for _, source := range []string{"NRP", "Kubernetes"} {
			t.Run(rawIdentity+"/"+source, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				defer ctrl.Finish()
				m := newOutboundMocks(ctrl)
				dt := newTestDiffTracker()
				dt.config, dt.networkClientFactory = testConfig(), m.factory
				inboundName := inboundServiceName(rawIdentity)
				outboundName := outboundServiceName(rawIdentity)
				m.expectNoManagedOutboundResources(outboundName, 2)
				dt.kubeClient = fake.NewSimpleClientset(byoPod(rawIdentity, byoNATGatewayRG))
				inboundOp := &ServiceOperationState{
					ServiceName: inboundName, Config: NewInboundServiceConfig(inboundName, makeInboundConfig(80)), State: StateCreated,
				}
				dt.pendingServiceOps[inboundName] = inboundOp
				if source == "NRP" {
					dt.NRPResources.LoadBalancers.Insert(inboundName)
				} else {
					dt.K8sResources.Services.Insert(inboundName)
				}
				gateway := byoNATGateway(rawIdentity)
				m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, rawIdentity, gomock.Any()).
					DoAndReturn(func(context.Context, string, string, *string) (*armnetwork.NatGateway, error) {
						return gateway, nil
					}).Times(2)
				m.nat.EXPECT().CreateOrUpdate(gomock.Any(), byoNATGatewayRG, rawIdentity, gomock.Any()).
					DoAndReturn(func(_ context.Context, _, _ string, value armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
						gateway = &value
						return gateway, nil
					}).Times(2)
				m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).AnyTimes()
				m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).
					DoAndReturn(func(_ context.Context, _, _ string, request armnetwork.ServiceGatewayUpdateServicesRequest) error {
						assert.Equal(t, outboundName, derefString(request.ServiceRequests[0].Service.Name))
						return nil
					}).Times(2)
				result := &outboundCompletion{}
				outboundUpdater(dt, result).createOutboundService(outboundName, &OutboundConfig{}, "corr", "ns", "pod")
				called, success, err := result.result()
				assert.True(t, called)
				assert.True(t, success, "%v", err)
				assert.NoError(t, err)
				assert.Equal(t, byoNATGatewayARMID(rawIdentity), dt.byoNATGatewayID(outboundName))
				assert.True(t, dt.NRPResources.NATGateways.Has(outboundName))
				assert.NotEqual(t, inboundName, outboundName)
				assert.Same(t, inboundOp, dt.pendingServiceOps[inboundName])

				dt.pendingServiceOps[outboundName] = &ServiceOperationState{
					ServiceName: outboundName, Config: NewOutboundServiceConfig(outboundName, nil), State: StateDeletionInProgress,
				}
				outboundUpdater(dt, result).deleteOutboundService(outboundName, "corr-delete")
				_, success, err = result.result()
				assert.True(t, success, "%v", err)
				assert.NoError(t, err)
				dt.OnServiceCreationComplete(outboundName, success, err)
				assert.Empty(t, dt.byoNATGatewayID(outboundName))
				assert.False(t, dt.NRPResources.NATGateways.Has(outboundName))
				assert.Same(t, inboundOp, dt.pendingServiceOps[inboundName])
				assert.Equal(t, StateCreated, inboundOp.State)
				assert.Equal(t, source == "NRP", dt.NRPResources.LoadBalancers.Has(inboundName))
				assert.Equal(t, source == "Kubernetes", dt.K8sResources.Services.Has(inboundName))
			})
		}
	}
}

func TestServiceUpdaterCreateOutboundService_RejectsReservedOutboundService(t *testing.T) {
	const egressIdentity = "custom-default"
	serviceName := outboundServiceName(egressIdentity)
	for name, annotation := range map[string]string{"managed": "", "BYO": byoNATGatewayRG} {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)

			dt := newTestDiffTracker()
			dt.config = testConfig()
			dt.networkClientFactory = m.factory
			dt.NRPResources.ReservedOutboundServices = utilsets.NewString(strings.ToUpper(serviceName))
			dt.kubeClient = fake.NewSimpleClientset(byoPod(egressIdentity, annotation))
			rec := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(10)}
			dt.eventRecorder = rec
			got := &outboundCompletion{}
			outboundUpdater(dt, got).createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")

			_, success, err := got.result()
			assert.False(t, success)
			assert.True(t, isEgressRejected(err), "only the user can resolve it, so it must not hold the initial sync open: %v", err)
			assert.False(t, dt.NRPResources.NATGateways.Has(serviceName))
			events := drainEvents(&rec.FakeRecorder)
			if assert.Len(t, events, 1) {
				assert.Contains(t, events[0], egressNATGatewayRejectedReason)
				assert.True(t, strings.HasPrefix(events[0], v1.EventTypeWarning), events[0])
				assert.Equal(t, types.UID("pod-uid"), rec.objects[0].(*v1.Pod).UID, "the event must be on the pod whose annotation decided")
			}
		})
	}
}

func TestServiceUpdaterCreateOutboundService_RetriesWithoutAMemberPod(t *testing.T) {
	const egressIdentity = "byo-egress"
	serviceName := outboundServiceName(egressIdentity)
	for _, tc := range []struct {
		name    string
		pods    []runtime.Object
		readErr error
		wantErr string
	}{
		{name: "the triggering pod cannot be read", pods: []runtime.Object{byoPod(egressIdentity, byoNATGatewayRG)},
			readErr: errors.New("apiserver down"), wantErr: "apiserver down"},
		{name: "no pod of the identity is left", wantErr: `no active member pod: "byo-egress-natgw"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)

			kube := fake.NewSimpleClientset(tc.pods...)
			if tc.readErr != nil {
				kube.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, tc.readErr })
			}
			dt := newTestDiffTracker()
			dt.config = testConfig()
			dt.networkClientFactory = m.factory
			dt.kubeClient = kube
			rec := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(10)}
			dt.eventRecorder = rec
			got := &outboundCompletion{}
			outboundUpdater(dt, got).createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")

			_, success, err := got.result()
			assert.False(t, success)
			assert.ErrorContains(t, err, tc.wantErr)
			assert.Equal(t, tc.readErr == nil, errors.Is(err, errNoEgressMember))
			assert.False(t, isEgressRejected(err), "%v", err)
			assert.False(t, isTerminalError(err), "%v", err)
			assert.False(t, dt.NRPResources.NATGateways.Has(serviceName))
			assert.Empty(t, drainEvents(&rec.FakeRecorder))
		})
	}
}

func TestServiceUpdaterCreateOutboundService_NoBYOLookupWithoutTheAnnotation(t *testing.T) {
	const rawLabel = "egress-managed"
	serviceName := outboundServiceName(rawLabel)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	m := newOutboundMocks(ctrl)
	m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(nil, notFoundError()).Times(2)
	m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).Times(3)
	m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).Return(nil, notFoundError()).Times(2)
	m.pip.EXPECT().CreateOrUpdate(gomock.Any(), "rg", PublicIPName(serviceName), gomock.Any()).
		DoAndReturn(createdEgressIP).Times(1)
	m.nat.EXPECT().CreateOrUpdate(gomock.Any(), "rg", serviceName, gomock.Any()).DoAndReturn(createdEgressNAT).Times(1)
	m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)

	dt := newTestDiffTracker()
	dt.config = testConfig()
	dt.config.VNetResourceGroup = "vnet-rg"
	dt.networkClientFactory = m.factory
	dt.kubeClient = fake.NewSimpleClientset(byoPod(rawLabel, ""))
	startBaseEgressCreate(dt, serviceName)
	got := &outboundCompletion{}
	outboundUpdater(dt, got).createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")

	_, success, err := got.result()
	assert.True(t, success, "%v", err)
}

// TestServiceUpdaterCreateOutboundService_UsesAFixedAnnotationAfterARejection checks
// that rejections allow annotation edits, while an ambiguous write keeps the original
// gateway selected so deletion can unlink it.
func TestServiceUpdaterCreateOutboundService_UsesAFixedAnnotationAfterARejection(t *testing.T) {
	const egressIdentity = "byo-fixed"
	serviceName := outboundServiceName(egressIdentity)
	for _, tc := range []struct {
		name         string
		firstGetErr  error
		firstLinkErr error
		want         string
		triggerPhase v1.PodPhase
	}{
		{name: "after a NAT Gateway that does not exist", firstGetErr: notFoundError(), want: "second"},
		{name: "after a refused link", firstLinkErr: initialNATPutError(&azcore.ResponseError{StatusCode: http.StatusForbidden}), want: "second"},
		{name: "a 403 without request provenance keeps its gateway", firstLinkErr: &azcore.ResponseError{StatusCode: http.StatusForbidden}, want: "first"},
		{name: "a 412 without request provenance keeps its gateway", firstLinkErr: &azcore.ResponseError{StatusCode: http.StatusPreconditionFailed}, want: "first"},
		{name: "a link failure that may have been applied keeps its gateway", firstLinkErr: errors.New("ARM failure"), want: "first"},
		{name: "a succeeded trigger cannot keep the old RG", firstGetErr: notFoundError(), want: "second", triggerPhase: v1.PodSucceeded},
		{name: "a failed trigger cannot keep the old RG", firstGetErr: notFoundError(), want: "second", triggerPhase: v1.PodFailed},
		{name: "an unknown-phase trigger cannot keep the old RG", firstGetErr: notFoundError(), want: "second", triggerPhase: v1.PodUnknown},
		{name: "a completed trigger does not retarget a possibly linked gateway", firstLinkErr: errors.New("ARM failure"), want: "first", triggerPhase: v1.PodSucceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)
			m.expectNoManagedOutboundResources(serviceName, 1+wantedCalls(tc.firstLinkErr != nil))
			m.nat.EXPECT().Get(gomock.Any(), gomock.Any(), egressIdentity, gomock.Any()).DoAndReturn(
				func(_ context.Context, resourceGroup, _ string, _ *string) (*armnetwork.NatGateway, error) {
					if resourceGroup == "first" && tc.firstGetErr != nil {
						return nil, tc.firstGetErr
					}
					n := byoNATGateway(egressIdentity)
					n.ID = ptr.To(fmt.Sprintf(consts.NatGatewayIDTemplate, "sub", resourceGroup, egressIdentity))
					return n, nil
				}).AnyTimes()
			links := map[string]int{}
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), gomock.Any(), egressIdentity, gomock.Any()).DoAndReturn(
				func(_ context.Context, resourceGroup, _ string, n armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					links[resourceGroup]++
					if resourceGroup == "first" && links[resourceGroup] == 1 && tc.firstLinkErr != nil {
						return nil, tc.firstLinkErr
					}
					return &n, nil
				}).AnyTimes()
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).AnyTimes()
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).AnyTimes()

			dt := newTestDiffTracker()
			dt.config = testConfig()
			dt.networkClientFactory = m.factory
			kube := fake.NewSimpleClientset(byoPod(egressIdentity, "first"))
			dt.kubeClient = kube
			if tc.triggerPhase != "" {
				_, err := kube.CoreV1().Pods("ns").Create(context.Background(), egressTestPod("remaining", "member-uid", egressIdentity, "first"), metav1.CreateOptions{})
				if !assert.NoError(t, err) {
					return
				}
				dt.pendingPods[serviceName] = []PendingPodUpdate{{PodKey: "ns/remaining"}}
			}
			got := &outboundCompletion{}
			updater := outboundUpdater(dt, got)

			updater.createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")
			_, success, err := got.result()
			if !assert.False(t, success, "the first attempt must fail") {
				return
			}
			assert.False(t, isTerminalError(err), "%v", err)

			trigger := byoPod(egressIdentity, "second")
			if tc.triggerPhase != "" {
				trigger = byoPod(egressIdentity, "first")
				trigger.Status.Phase = tc.triggerPhase
				_, err = kube.CoreV1().Pods("ns").Update(context.Background(), egressTestPod("remaining", "member-uid", egressIdentity, "second"), metav1.UpdateOptions{})
				if !assert.NoError(t, err) {
					return
				}
			}
			_, err = kube.CoreV1().Pods("ns").Update(context.Background(), trigger, metav1.UpdateOptions{})
			if !assert.NoError(t, err) {
				return
			}
			updater.createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")
			_, success, err = got.result()
			assert.True(t, success, "%v", err)
			assert.Equal(t, fmt.Sprintf(consts.NatGatewayIDTemplate, "sub", tc.want, egressIdentity), dt.byoNATGatewayID(serviceName))
			assert.Equal(t, tc.want == "second", links["second"] > 0, "links of the same-named gateway in the second resource group")
		})
	}
}

func TestServiceUpdaterCreateOutboundService_RecordsEventsOnTheDecidingPod(t *testing.T) {
	const egressIdentity = "byo-events"
	serviceName := outboundServiceName(egressIdentity)
	named := byoNATGatewayRG
	for _, tc := range []struct {
		name     string
		trigger  string
		pods     []runtime.Object
		buffered []string
		known    []string
	}{
		{name: "a creation started at start-up", pods: []runtime.Object{egressTestPod("member", "member-uid", egressIdentity, named)}, known: []string{"ns/member"}},
		{name: "a triggering pod that left the identity", trigger: "pod",
			pods:     []runtime.Object{egressTestPod("pod", "pod-uid", "other", ""), egressTestPod("member", "member-uid", egressIdentity, named)},
			buffered: []string{"ns/member"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)
			m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).Return(nil, notFoundError()).Times(1)

			dt := newTestDiffTracker()
			dt.config = testConfig()
			dt.networkClientFactory = m.factory
			dt.kubeClient = fake.NewSimpleClientset(tc.pods...)
			for _, key := range tc.buffered {
				dt.pendingPods[serviceName] = append(dt.pendingPods[serviceName], PendingPodUpdate{PodKey: key})
			}
			node := newNode()
			for i, key := range tc.known {
				node.Pods[fmt.Sprintf("10.0.0.%d", i+1)] = Pod{PublicOutboundIdentity: serviceName, OutboundPodKey: key}
			}
			dt.K8sResources.Nodes = map[string]Node{"10.1.0.1": node}
			rec := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(10)}
			dt.eventRecorder = rec
			got := &outboundCompletion{}
			podNS := ""
			if tc.trigger != "" {
				podNS = "ns"
			}
			outboundUpdater(dt, got).createOutboundService(serviceName, &OutboundConfig{}, "corr", podNS, tc.trigger)

			_, success, err := got.result()
			assert.False(t, success)
			assert.True(t, isEgressRejected(err), "%v", err)
			if assert.Len(t, rec.objects, 1) {
				assert.Equal(t, types.UID("member-uid"), rec.objects[0].(*v1.Pod).UID)
			}
			events := drainEvents(&rec.FakeRecorder)
			if assert.Len(t, events, 1) {
				assert.Contains(t, events[0], "not found in resource group")
			}
		})
	}
}

// TestEgressMemberPod verifies API read failures do not fall through to another member or managed creation.
func TestEgressMemberPod(t *testing.T) {
	identity := outboundServiceName("egress-a")
	member := func(name string) *v1.Pod { return egressTestPod(name, types.UID(name+"-uid"), "Egress-A", "id-"+name) }
	relabelled := func(name string) *v1.Pod { return egressTestPod(name, types.UID(name+"-uid"), "egress-b", "id-other") }
	phased := func(name string, phase v1.PodPhase) *v1.Pod {
		pod := member(name)
		pod.Status.Phase = phase
		return pod
	}
	deleting := member("deleting")
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	deleting.Finalizers = []string{"test"}
	replacement := egressTestPod("a", "new-uid", "egress-a", "id-a")
	replacement.Status = v1.PodStatus{Phase: v1.PodPending}
	unmatched := member("v6")
	unmatched.Status.PodIP = "fd00::2"
	dual := member("dual")
	dual.Status.HostIP = "fd00::1"
	dual.Status.PodIPs = []v1.PodIP{{IP: dual.Status.PodIP}, {IP: "fd00::2"}}
	for _, tc := range []struct {
		name     string
		pods     []runtime.Object
		trigger  string
		buffered []string
		// known maps the keys of pods in the Kubernetes state (found at start-up) to their identity.
		known      map[string]string
		unreadable string
		noClient   bool
		want       string
		wantReads  int
		wantOrder  []string
		wantErr    string
	}{
		{name: "the triggering pod decides and is the only pod read", trigger: "a", pods: []runtime.Object{member("a"), member("b"), member("k")},
			buffered: []string{"ns/b"}, known: map[string]string{"ns/k": identity}, want: "a", wantReads: 1},
		{name: "a buffered pod decides when the triggering pod is gone", trigger: "gone", pods: []runtime.Object{member("b")},
			buffered: []string{"ns/gone", "ns/b"}, want: "b", wantReads: 2},
		{name: "an addressless replacement cannot select its BYO gateway", trigger: "a", pods: []runtime.Object{replacement, member("b")},
			buffered: []string{"ns/b"}, want: "b", wantReads: 2, wantOrder: []string{"a", "b"}},
		{name: "a buffered pod without a matching host family is skipped", pods: []runtime.Object{unmatched, member("k")},
			buffered: []string{"ns/v6"}, known: map[string]string{"ns/k": identity}, want: "k", wantReads: 2},
		{name: "a usable secondary address qualifies the trigger", trigger: "dual", pods: []runtime.Object{dual}, want: "dual", wantReads: 1},
		{name: "no eligible address remains", trigger: "a", pods: []runtime.Object{replacement, unmatched},
			buffered: []string{"ns/v6"}, wantErr: "no active member pod", wantReads: 2},
		{name: "a triggering pod relabelled to another identity no longer decides", trigger: "a",
			pods: []runtime.Object{relabelled("a"), member("b")}, buffered: []string{"ns/b"}, want: "b", wantReads: 2},
		{name: "a triggering pod that lost the label no longer decides", trigger: "a",
			pods: []runtime.Object{egressTestPod("a", "a-uid", "", "id-a"), member("b")}, buffered: []string{"ns/b"}, want: "b", wantReads: 2},
		{name: "a triggering pod being deleted no longer decides", trigger: "deleting", pods: []runtime.Object{deleting, member("b")},
			buffered: []string{"ns/b"}, want: "b", wantReads: 2},
		{name: "a running trigger decides", trigger: "a", pods: []runtime.Object{phased("a", v1.PodRunning)}, want: "a", wantReads: 1},
		{name: "a succeeded trigger no longer decides", trigger: "a", pods: []runtime.Object{phased("a", v1.PodSucceeded), member("b")},
			buffered: []string{"ns/b"}, want: "b", wantReads: 2},
		{name: "a failed trigger no longer decides", trigger: "a", pods: []runtime.Object{phased("a", v1.PodFailed), member("b")},
			buffered: []string{"ns/b"}, want: "b", wantReads: 2},
		{name: "an unknown-phase trigger no longer decides", trigger: "a", pods: []runtime.Object{phased("a", v1.PodUnknown), member("b")},
			buffered: []string{"ns/b"}, want: "b", wantReads: 2},
		{name: "a completed buffered member is skipped", pods: []runtime.Object{phased("a", v1.PodSucceeded), member("b")},
			buffered: []string{"ns/a", "ns/b"}, want: "b", wantReads: 2},
		{name: "completed pods are not active members", trigger: "a", pods: []runtime.Object{phased("a", v1.PodSucceeded)},
			wantErr: "no active member pod", wantReads: 1},
		{name: "buffered pods come before the pods found at start-up", trigger: "gone", pods: []runtime.Object{member("b"), member("a0")},
			buffered: []string{"ns/b"}, known: map[string]string{"ns/a0": identity}, want: "b", wantReads: 2},
		{name: "at start-up, without a triggering pod, the pods are read in name order and the first member decides",
			pods:  []runtime.Object{relabelled("k1"), relabelled("k2"), relabelled("k3"), relabelled("k4"), member("k5"), member("k6")},
			known: map[string]string{"ns/k6": identity, "ns/k3": identity, "ns/k5": identity, "ns/k1": identity, "ns/k4": identity, "ns/k2": identity},
			want:  "k5", wantReads: 5, wantOrder: []string{"k1", "k2", "k3", "k4", "k5"}},
		{name: "a pod both buffered and found at start-up is read once", trigger: "gone",
			pods: []runtime.Object{relabelled("b"), member("c")}, buffered: []string{"ns/b"},
			known: map[string]string{"ns/b": identity, "ns/c": identity}, want: "c", wantReads: 3},
		{name: "pods of another identity are not read", pods: []runtime.Object{member("k1"), relabelled("a0")},
			known: map[string]string{"ns/a0": outboundServiceName("egress-b"), "ns/k1": identity}, want: "k1", wantReads: 1},
		{name: "no member left is an error", trigger: "gone", wantErr: "no active member pod", wantReads: 1},
		{name: "a pod key without a name is never read", pods: []runtime.Object{member("k1")}, buffered: []string{"ns/"},
			known: map[string]string{"": identity, "ns/k1": identity}, want: "k1", wantReads: 1},
		{name: "a pod that cannot be read is an error", trigger: "a", pods: []runtime.Object{member("a")}, unreadable: "a",
			wantErr: "apiserver down", wantReads: 1},
		{name: "a buffered pod that cannot be read is an error, not skipped for a later pod", trigger: "gone",
			pods: []runtime.Object{member("a"), member("b")}, buffered: []string{"ns/a", "ns/b"}, unreadable: "a", wantErr: "apiserver down", wantReads: 2},
		{name: "without a Kubernetes client nothing decides", trigger: "a", noClient: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := fake.NewSimpleClientset(tc.pods...)
			kube.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
				name := action.(k8stesting.GetAction).GetName()
				if name == "" {
					// A real API server refuses an empty name, where the fake would answer NotFound.
					return true, nil, errors.New("resource name may not be empty")
				}
				if name == tc.unreadable {
					return true, nil, errors.New("apiserver down")
				}
				return false, nil, nil
			})
			dt := newTestDiffTracker()
			if !tc.noClient {
				dt.kubeClient = kube
			}
			for _, key := range tc.buffered {
				dt.pendingPods[identity] = append(dt.pendingPods[identity], PendingPodUpdate{PodKey: key})
			}
			node := newNode()
			for key, id := range tc.known {
				node.Pods["10.0.0."+strings.TrimPrefix(key, "ns/")] = Pod{PublicOutboundIdentity: id, OutboundPodKey: key}
			}
			dt.K8sResources.Nodes = map[string]Node{"10.1.0.1": node}

			podNS := ""
			if tc.trigger != "" {
				podNS = "ns"
			}
			got, err := dt.egressMemberPod(context.Background(), identity, podNS, tc.trigger)
			var reads []string
			for _, action := range kube.Actions() {
				if action.GetVerb() == "get" {
					reads = append(reads, action.(k8stesting.GetAction).GetName())
				}
			}
			assert.Len(t, reads, tc.wantReads, "pods read: %v", reads)
			if tc.wantOrder != nil {
				assert.Equal(t, tc.wantOrder, reads, "read order")
			}
			if tc.wantErr != "" {
				assert.ErrorContains(t, err, tc.wantErr)
				return
			}
			assert.NoError(t, err)
			if tc.want == "" {
				assert.Nil(t, got)
			} else if assert.NotNil(t, got) {
				assert.Equal(t, tc.want, got.Name)
			}
		})
	}
}

// TestEgressMemberPod_ReadsTheTriggeringPodWithoutTheLock verifies Pod API reads do not hold dt.mu.
func TestEgressMemberPod_ReadsTheTriggeringPodWithoutTheLock(t *testing.T) {
	dt := newTestDiffTracker()
	dt.kubeClient = fake.NewSimpleClientset(egressTestPod("a", "a-uid", "egress-a", "id-a"))
	dt.mu.Lock()
	defer dt.mu.Unlock()
	result := make(chan *v1.Pod, 1)
	go func() {
		pod, _ := dt.egressMemberPod(context.Background(), outboundServiceName("egress-a"), "ns", "a")
		result <- pod
	}()
	select {
	case pod := <-result:
		if assert.NotNil(t, pod) {
			assert.Equal(t, "a", pod.Name)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the triggering pod was read only once dt.mu was released")
	}
}

func TestEgressMemberPod_ReadsOtherPodsWithoutTheLock(t *testing.T) {
	kube := fake.NewSimpleClientset(egressTestPod("b", "b-uid", "egress-a", "id-b"))
	reading, release := make(chan struct{}), make(chan struct{})
	kube.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.(k8stesting.GetAction).GetName() == "b" {
			close(reading)
			<-release
		}
		return false, nil, nil
	})
	dt := newTestDiffTracker()
	dt.kubeClient = kube
	dt.pendingPods[outboundServiceName("egress-a")] = []PendingPodUpdate{{PodKey: "ns/b"}}
	result := make(chan *v1.Pod, 1)
	go func() {
		pod, _ := dt.egressMemberPod(context.Background(), outboundServiceName("egress-a"), "ns", "gone")
		result <- pod
	}()

	<-reading
	if dt.mu.TryLock() {
		dt.mu.Unlock()
	} else {
		t.Error("dt.mu was held while a buffered pod was read")
	}
	close(release)
	if pod := <-result; assert.NotNil(t, pod) {
		assert.Equal(t, "b", pod.Name)
	}
}

func TestValidateBYONATGatewayResourceGroup(t *testing.T) {
	for _, group := range []string{"customer-rg", "Customer.RG", "r\u00e9seau_1", strings.Repeat("a", 90)} {
		assert.Empty(t, validateBYONATGatewayResourceGroup(group, testConfig()), group)
	}
	for _, group := range []string{"", " ", "RG", "bad/group", `bad\group`, "trailing.", strings.Repeat("a", 91), byoNATGatewayARMID("id")} {
		assert.NotEmpty(t, validateBYONATGatewayResourceGroup(group, testConfig()), group)
	}
}

func TestValidateBYONATGatewayID(t *testing.T) {
	cfg := testConfig()
	netCfg := cfg
	netCfg.NetworkResourceSubscriptionID = "netsub"
	natID := func(sub, rg string) string {
		return "/subscriptions/" + sub + "/resourceGroups/" + rg + "/providers/Microsoft.Network/natGateways/n"
	}
	const notInResourceGroup = "is not the ID of a NAT Gateway in a resource group"
	for _, tc := range []struct {
		id     string
		config Config
		want   string
	}{
		{id: natID("sub", "byo-rg"), config: cfg},
		{id: natID("SUB", "BYO-RG"), config: cfg},
		{id: "/subscriptions/sub/resourceGroups/byo-rg/providers/microsoft.network/NATGATEWAYS/n", config: cfg},
		{id: natID("netsub", "byo-rg"), config: netCfg},
		{id: "n", config: cfg, want: "is not an Azure resource ID"},
		{id: "/subscriptions/sub/resourceGroups/byo-rg/providers/Microsoft.Network/publicIPAddresses/n", config: cfg, want: notInResourceGroup},
		{id: natID("sub", "byo-rg") + "/child/x", config: cfg, want: notInResourceGroup},
		{id: "/subscriptions/sub/providers/Microsoft.Network/natGateways/n", config: cfg, want: notInResourceGroup},
		{id: natID("sub", "byo-rg") + "/providers/Microsoft.Network/natGateways/m", config: cfg, want: notInResourceGroup},
		{id: "/subscriptions/sub/resourceGroups/byo-rg/providers/Microsoft.Resources/deployments/d/providers/Microsoft.Network/natGateways/n", config: cfg,
			want: notInResourceGroup},
		{id: natID("other", "byo-rg"), config: cfg, want: `is not in the cluster's network subscription "sub"`},
		{id: natID("sub", "byo-rg"), config: netCfg, want: `is not in the cluster's network subscription "netsub"`},
		{id: natID("sub", "RG"), config: cfg, want: "is in the cluster resource group"},
	} {
		got := validateBYONATGatewayID(tc.id, tc.config)
		if tc.want == "" {
			assert.Empty(t, got, tc.id)
		} else {
			assert.Contains(t, got, tc.want, tc.id)
		}
	}
}

func TestServiceUpdaterDeleteOutboundService_BYONATGateway(t *testing.T) {
	const egressIdentity = "byo-egress"
	serviceName := outboundServiceName(egressIdentity)
	cfg := testConfig()
	serviceGatewayID := cfg.ServiceGatewayResourceID()
	boom := errors.New("ARM failure")

	for _, tc := range []struct {
		name          string
		linkedTo      string
		natGetErr     error
		servicesErr   error
		unregisterErr error
		linkErr       error
		noETag        bool
		noProperties  bool
		clearErr      error

		referenceCleared bool
		noRegistration   bool
		failedUnownedPIP bool
		sharedWith       string
		wantNATCleared   bool
		wantUnregister   bool
		wantSuccess      bool
		// NRP requires reference-clear before unlink; unregister follows.
		wantWrites []string
	}{
		{name: "unlinks and unregisters without deleting", linkedTo: strings.ToUpper(serviceGatewayID), wantNATCleared: true, wantUnregister: true, wantSuccess: true,
			wantWrites: []string{"clear the reference", "unlink", "unregister"}},
		{name: "failed untagged IPv6 Public IP does not block BYO teardown", linkedTo: serviceGatewayID, failedUnownedPIP: true,
			wantNATCleared: true, wantUnregister: true, wantSuccess: true, wantWrites: []string{"clear the reference", "unlink", "unregister"}},
		{name: "a failed clear of the registration's reference is retried before anything else is written", linkedTo: serviceGatewayID, clearErr: boom,
			wantWrites: []string{"clear the reference"}},
		{name: "a retry after the registration's reference was cleared still unlinks the gateway", linkedTo: serviceGatewayID, referenceCleared: true,
			wantNATCleared: true, wantUnregister: true, wantSuccess: true, wantWrites: []string{"unlink", "unregister"}},
		{name: "gateway linked elsewhere is left alone", linkedTo: "/subscriptions/sub/resourceGroups/x/providers/Microsoft.Network/serviceGateways/other",
			wantUnregister: true, wantSuccess: true},
		{name: "gateway already gone", natGetErr: notFoundError(), wantUnregister: true, wantSuccess: true,
			wantWrites: []string{"unregister"}},
		{name: "gateway used by the default outbound service is left untouched", linkedTo: serviceGatewayID, sharedWith: "default-natgw",
			wantUnregister: true, wantSuccess: true, wantWrites: []string{"unregister"}},
		{name: "unregistered identity leaves the default outbound gateway untouched", linkedTo: serviceGatewayID, noRegistration: true, sharedWith: "default-natgw",
			wantUnregister: true, wantSuccess: true, wantWrites: []string{"unregister"}},
		{name: "unlink failure is retried before unregistering", natGetErr: boom},
		{name: "service reference read failure is retried", linkedTo: serviceGatewayID, servicesErr: boom},
		{name: "access denied while unlinking does not block the delete", natGetErr: &azcore.ResponseError{StatusCode: http.StatusForbidden},
			wantUnregister: true, wantSuccess: true},
		{name: "write access denied while unlinking does not block the delete", linkedTo: serviceGatewayID, linkErr: &azcore.ResponseError{StatusCode: http.StatusForbidden},
			wantNATCleared: true, wantUnregister: true, wantSuccess: true},
		{name: "a resource lock while unlinking does not block the delete", linkedTo: serviceGatewayID, linkErr: &azcore.ResponseError{StatusCode: http.StatusConflict, ErrorCode: "ScopeLocked"},
			wantNATCleared: true, wantUnregister: true, wantSuccess: true},
		{name: "a conflict while unlinking is retried", linkedTo: serviceGatewayID, linkErr: &azcore.ResponseError{StatusCode: http.StatusConflict, ErrorCode: "AnotherOperationInProgress"},
			wantNATCleared: true},
		{name: "a stale unlink is retried without unregistering", linkedTo: serviceGatewayID,
			linkErr: &azcore.ResponseError{StatusCode: http.StatusPreconditionFailed}, wantNATCleared: true},
		{name: "missing ETag prevents an unprotected unlink", linkedTo: serviceGatewayID, noETag: true},
		{name: "missing properties leave link state unknown and retain the record", noProperties: true,
			wantWrites: []string{"clear the reference"}},
		{name: "unregister failure is retried", linkedTo: serviceGatewayID, wantNATCleared: true, unregisterErr: boom, wantUnregister: true},
		{name: "already unregistered", linkedTo: serviceGatewayID, wantNATCleared: true, unregisterErr: notFoundError(), wantUnregister: true, wantSuccess: true},
		{name: "Service Gateway gone: still unlinked and released", linkedTo: serviceGatewayID, servicesErr: notFoundError(), wantNATCleared: true,
			unregisterErr: notFoundError(), wantUnregister: true, wantSuccess: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)

			services := []*armnetwork.ServiceGatewayService{
				{Name: ptr.To(inboundServiceName("11111111-1111-1111-1111-111111111111")), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{ServiceType: ptr.To(armnetwork.ServiceTypeInbound)}},
				{Name: ptr.To(strings.ToUpper(serviceName)), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
					ServiceType: ptr.To(armnetwork.ServiceTypeOutbound), PublicNatGatewayID: ptr.To(byoNATGatewayARMID(egressIdentity))}},
			}
			if tc.referenceCleared {
				services[1].Properties.PublicNatGatewayID = nil
			}
			if tc.noRegistration {
				services = services[:1]
			}
			if tc.sharedWith != "" {
				services = append(services, &armnetwork.ServiceGatewayService{Name: ptr.To(tc.sharedWith), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
					IsDefault: ptr.To(true), PublicNatGatewayID: ptr.To(strings.ToUpper(byoNATGatewayARMID(egressIdentity)))}})
			}
			if tc.servicesErr != nil {
				services = nil
			}
			var natGateway *armnetwork.NatGateway
			if tc.natGetErr == nil {
				natGateway = byoNATGateway(egressIdentity)
				natGateway.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(tc.linkedTo)}
				if tc.noETag {
					natGateway.Etag = nil
				}
				if tc.noProperties {
					natGateway.Properties = nil
				}
			}
			natRead := m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).Return(natGateway, tc.natGetErr).Times(1)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(services, tc.servicesErr).
				Times(wantedCalls(tc.natGetErr == nil)).After(natRead)
			if tc.failedUnownedPIP {
				ips, _, _ := buildOutboundServiceResources(serviceName, baseEgressConfig(true), cfg)
				ips[1].Tags = nil
				ips[1].Properties.ProvisioningState = ptr.To(armnetwork.ProvisioningStateFailed)
				m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, nil).Return(nil, notFoundError())
				m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPName(serviceName), nil).Return(nil, notFoundError())
				m.pip.EXPECT().Get(gomock.Any(), "rg", PublicIPNameV6(serviceName), nil).Return(&ips[1], nil)
			} else {
				m.expectNoManagedOutboundResources(serviceName, wantedCalls(tc.wantSuccess))
			}
			cleared := false
			var writes []string
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).
				DoAndReturn(func(_ context.Context, _, _ string, n armnetwork.NatGateway) (*armnetwork.NatGateway, error) {
					cleared = true
					writes = append(writes, "unlink")
					want := byoNATGateway(egressIdentity)
					want.Properties.ServiceGateway = azcore.NullValue[*armnetwork.SubResource]()
					assert.Equal(t, *want, n, "only the link may change on the owner's NAT Gateway")
					return &n, tc.linkErr
				}).AnyTimes()
			unregistered := false
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).
				DoAndReturn(func(_ context.Context, _, _ string, req armnetwork.ServiceGatewayUpdateServicesRequest) error {
					if !ptr.Deref(req.ServiceRequests[0].IsDelete, false) {
						writes = append(writes, "clear the reference")
						assert.Equal(t, armnetwork.ServiceGatewayUpdateServicesRequest{
							Action: ptr.To(armnetwork.ServiceUpdateActionPartialUpdate),
							ServiceRequests: []*armnetwork.ServiceGatewayServiceRequest{{IsDelete: ptr.To(false), Service: &armnetwork.ServiceGatewayService{
								Name: ptr.To(strings.ToUpper(serviceName)), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
									ServiceType: ptr.To(armnetwork.ServiceTypeOutbound), PublicNatGatewayID: azcore.NullValue[*string]()}}}},
						}, req)
						return tc.clearErr
					}
					writes = append(writes, "unregister")
					unregistered = true
					assert.Len(t, req.ServiceRequests, 1)
					assert.Equal(t, serviceName, derefString(req.ServiceRequests[0].Service.Name))
					return tc.unregisterErr
				}).AnyTimes()

			dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
			dt.config = testConfig()
			if tc.noRegistration {
				dt.NRPResources.NATGateways.Delete(serviceName)
			}
			dt.setBYONATGatewayID(serviceName, byoNATGatewayARMID(egressIdentity))
			got := &outboundCompletion{}
			updater := outboundUpdater(dt, got)
			updater.onComplete = func(identity string, success bool, err error) {
				assert.Equal(t, byoNATGatewayARMID(egressIdentity), dt.byoNATGatewayID(identity),
					"the worker must leave binding retirement to the engine")
				got.record(success, err)
				dt.OnServiceCreationComplete(identity, success, err)
			}
			updater.deleteOutboundService(serviceName, "corr")

			_, success, err := got.result()
			assert.Equal(t, tc.wantSuccess, success, "completion error: %v", err)
			assert.Equal(t, tc.wantNATCleared, cleared, "NAT Gateway link cleared")
			assert.Equal(t, tc.wantUnregister, unregistered, "unregistered")
			if tc.wantWrites != nil {
				assert.Equal(t, tc.wantWrites, writes)
			}
			if tc.sharedWith != "" {
				otherService := services[len(services)-1]
				assert.Equal(t, tc.sharedWith, derefString(otherService.Name))
				assert.Equal(t, strings.ToUpper(byoNATGatewayARMID(egressIdentity)), derefString(otherService.Properties.PublicNatGatewayID))
			}
			assert.Equal(t, !tc.wantSuccess, dt.NRPResources.NATGateways.Has(serviceName))
			if tc.wantSuccess {
				assert.Empty(t, dt.byoNATGatewayID(serviceName))
			} else {
				assert.Equal(t, byoNATGatewayARMID(egressIdentity), dt.byoNATGatewayID(serviceName), "a failed delete must keep the BYO gateway so the retry unlinks it")
			}
		})
	}
}

func TestServiceUpdaterDeleteOutboundService_BYOBindingSurvivesLateFinalizers(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		late, dual, noIP, revive bool
	}{
		{name: "ordinary completion"},
		{name: "late single-stack pod", late: true},
		{name: "late dual-stack pod", late: true, dual: true},
		{name: "late pod without IPs", late: true, noIP: true},
		{name: "fresh creation after deletion", revive: true},
		{name: "late finalizer before fresh creation", late: true, dual: true, revive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			raw := "byo-late"
			config := testConfig()
			identity, natGatewayID := outboundServiceName(raw), byoNATGatewayARMID(raw)
			deleting := metav1.Now()
			old := egressTestPod("old", "old-uid", raw, byoNATGatewayRG)
			old.Finalizers = []string{ServiceGatewayPodCleanupFinalizer}
			old.DeletionTimestamp = &deleting
			late := egressTestPod("late", "late-uid", raw, byoNATGatewayRG)
			late.Finalizers = []string{ServiceGatewayPodCleanupFinalizer}
			late.DeletionTimestamp = &deleting
			late.Status.HostIP, late.Status.PodIP = "10.0.0.1", "10.244.0.9"
			late.Status.HostIPs = []v1.HostIP{{IP: late.Status.HostIP}}
			late.Status.PodIPs = []v1.PodIP{{IP: late.Status.PodIP}}
			if tc.dual {
				late.Status.HostIPs = append(late.Status.HostIPs, v1.HostIP{IP: "fd00::1"})
				late.Status.PodIPs = append(late.Status.PodIPs, v1.PodIP{IP: "fd01::9"})
			}
			if tc.noIP {
				late.Status.HostIP, late.Status.PodIP = "", ""
				late.Status.HostIPs, late.Status.PodIPs = nil, nil
			}
			kube := fake.NewSimpleClientset(old, late)
			ctrl := gomock.NewController(t)
			m := newOutboundMocks(ctrl)
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(nil, nil).AnyTimes()
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).AnyTimes()
			nat := byoNATGateway(raw)
			nat.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(config.ServiceGatewayResourceID())}
			m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, raw, nil).Return(nat, nil).Times(1 + wantedCalls(tc.late))
			m.nat.EXPECT().CreateOrUpdate(gomock.Any(), byoNATGatewayRG, raw, gomock.Any()).Return(nat, nil).AnyTimes()
			managedReads := 0
			m.nat.EXPECT().Get(gomock.Any(), "rg", identity, nil).
				DoAndReturn(func(context.Context, string, string, *string) (*armnetwork.NatGateway, error) {
					managedReads++
					return &armnetwork.NatGateway{Name: ptr.To(identity)}, nil
				}).AnyTimes()

			dt := newOutboundDiffTracker(identity, m, kube)
			dt.setBYONATGatewayID(identity, natGatewayID)
			dt.pendingPodDeletions["ns/old"] = &PendingPodDeletion{
				Namespace: "ns", Name: "old", UID: string(old.UID), ServiceName: identity, IsLastPod: true,
			}
			injected := false
			kube.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
				if injected || action.(k8stesting.GetAction).GetName() != "old" {
					return false, nil, nil
				}
				injected = true
				if tc.late {
					var result DeletePodResult
					if tc.noIP {
						result = dt.DeletePodWithoutAddresses(identity, "ns", "late", string(late.UID))
					} else {
						for _, address := range PodEgressAddresses(late) {
							location, ok := NodeLocationForAddress(PodNodeLocationsByFamily(late), address)
							assert.True(t, ok)
							dt.AddPodWithUID(identity, "ns/late", string(late.UID), location, address)
						}
						result = dt.DeletePod(identity, late.Status.HostIP, PodEgressAddresses(late), "ns", "late", string(late.UID))
					}
					assert.True(t, result.IsLastPod)
					assert.True(t, result.Enqueued)
				}
				if tc.revive {
					dt.AddPodWithUID(identity, "ns/replacement", "replacement-uid", "10.0.0.1", "10.244.0.10")
				}
				return false, nil, nil
			})
			updater := outboundUpdater(dt, &outboundCompletion{})
			updater.onComplete = dt.OnServiceCreationComplete
			updater.deleteOutboundService(identity, "first-delete")
			assert.True(t, injected, "the interleaving must run after the worker's finalizer snapshot")
			if tc.late {
				assert.Equal(t, natGatewayID, dt.byoNATGatewayID(identity))
				assert.Contains(t, dt.pendingPodDeletions, "ns/late")
				assert.Equal(t, StateDeletionInProgress, dt.pendingServiceOps[identity].State)
				updater.deleteOutboundService(identity, "late-finalizer-retry")
				pod, err := kube.CoreV1().Pods("ns").Get(ctx, "late", metav1.GetOptions{})
				assert.NoError(t, err)
				assert.NotContains(t, pod.Finalizers, ServiceGatewayPodCleanupFinalizer)
			}
			assert.Equal(t, 1+wantedCalls(tc.late), managedReads, "each BYO cleanup must preserve the foreign node-RG gateway")
			assert.Empty(t, dt.pendingPodDeletions)
			assert.Empty(t, dt.byoNATGatewayID(identity))
			if tc.revive {
				assert.Equal(t, StateNotStarted, dt.pendingServiceOps[identity].State)
				assert.Len(t, dt.pendingPods[identity], 1)
			} else {
				assert.NotContains(t, dt.pendingServiceOps, identity)
			}
		})
	}
}

// TestServiceUpdaterDeleteOutboundService_BYONATGatewayKeptUntilFinalizersReleased checks
// that a finalizer retry retains the selected BYO gateway.
func TestServiceUpdaterDeleteOutboundService_BYONATGatewayKeptUntilFinalizersReleased(t *testing.T) {
	const (
		egressIdentity = "byo-finalizer"
		podNS          = "default"
		podName        = "egress-last-pod"
	)
	serviceName := outboundServiceName(egressIdentity)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	m := newOutboundMocks(ctrl)
	m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, egressIdentity, nil).Return(nil, notFoundError()).Times(1)
	m.expectNoManagedOutboundResources(serviceName, 1)
	m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)

	kube := fake.NewSimpleClientset(&v1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: podName, Namespace: podNS, UID: "pod-uid", Finalizers: []string{ServiceGatewayPodCleanupFinalizer},
	}})
	kube.PrependReactor("update", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver down")
	})
	dt := newOutboundDiffTracker(serviceName, m, kube)
	dt.config = testConfig()
	dt.setBYONATGatewayID(serviceName, byoNATGatewayARMID(egressIdentity))
	dt.pendingPodDeletions[podNS+"/"+podName] = &PendingPodDeletion{
		Namespace: podNS, Name: podName, UID: "pod-uid", ServiceName: serviceName, Addresses: []string{"10.244.0.5"}, IsLastPod: true,
	}
	got := &outboundCompletion{}
	outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")

	_, success, _ := got.result()
	assert.False(t, success, "a failed finalizer release must be retried")
	assert.Equal(t, byoNATGatewayARMID(egressIdentity), dt.byoNATGatewayID(serviceName), "the retry must still take the unlink-only path")
}

func TestServiceUpdaterDeleteOutboundService_KeepsNATGatewayNotOwnedByIdentity(t *testing.T) {
	serviceName := outboundServiceName("custom-default")
	usedByDefault := []*armnetwork.ServiceGatewayService{{
		Name: ptr.To("default-natgw"),
		Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
			IsDefault: ptr.To(true), PublicNatGatewayID: ptr.To("/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/natGateways/" + serviceName)},
	}}
	ownAddressesOnly := &armnetwork.NatGateway{Name: ptr.To(serviceName), Properties: &armnetwork.NatGatewayPropertiesFormat{PublicIPAddresses: []*armnetwork.SubResource{
		{ID: ptr.To("/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/publicIPAddresses/" + PublicIPName(serviceName))}}}}
	tagged := &armnetwork.NatGateway{Name: ptr.To(serviceName), Tags: managedResourceTags(), Properties: &armnetwork.NatGatewayPropertiesFormat{}}
	_, linkedElsewhere, _ := buildOutboundServiceResources(serviceName, egressConfig{IdleTimeoutMinutes: 4, IPv4Count: 2, IPv6Count: 2}, testConfig())
	linkedElsewhere.Properties.ServiceGateway.ID = ptr.To("/subscriptions/sub/resourceGroups/other/providers/Microsoft.Network/serviceGateways/sgw")
	// An RP-prelinked gateway is not controller-owned.
	foreign := &armnetwork.NatGateway{Name: ptr.To(serviceName), Properties: &armnetwork.NatGatewayPropertiesFormat{
		ServiceGateway: &armnetwork.SubResource{ID: ptr.To("/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/serviceGateways/sgw")}}}
	userModified := &armnetwork.NatGateway{Name: ptr.To(serviceName), Properties: &armnetwork.NatGatewayPropertiesFormat{
		PublicIPAddresses: ownAddressesOnly.Properties.PublicIPAddresses,
		PublicIPPrefixes:  []*armnetwork.SubResource{{ID: ptr.To("/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/publicIPPrefixes/user")}}}}

	for _, tc := range []struct {
		name        string
		services    []*armnetwork.ServiceGatewayService
		servicesErr error
		gateway     *armnetwork.NatGateway
		unmanaged   bool
		rejected    bool
		reserved    bool
		wantRetry   bool
	}{
		{name: "untagged with only its own <name>-pip, as created before tagging", gateway: ownAddressesOnly},
		{name: "tagged as ours but used by the default outbound service", services: usedByDefault, gateway: tagged},
		{name: "tagged as ours but linked to another Service Gateway", gateway: &linkedElsewhere,
			services: []*armnetwork.ServiceGatewayService{egressRegistration(serviceName, *linkedElsewhere.ID)}},
		{name: "missing properties leave the managed link unknown", wantRetry: true,
			gateway: &armnetwork.NatGateway{Name: ptr.To(serviceName), Tags: managedResourceTags()}},
		{name: "missing ID leaves the managed link unknown", wantRetry: true,
			gateway: &armnetwork.NatGateway{Name: ptr.To(serviceName), Tags: managedResourceTags(),
				Properties: &armnetwork.NatGatewayPropertiesFormat{ServiceGateway: &armnetwork.SubResource{}}}},
		{name: "tagged as ours but its users unreadable: retried, nothing deleted", gateway: tagged, servicesErr: errors.New("NRP unavailable"), wantRetry: true},
		{name: "created after start-up by someone else", gateway: foreign},
		{name: "recorded at start-up as not ours, creation rejected: live ownership keeps the gateway", unmanaged: true, rejected: true, gateway: userModified},
		{name: "recorded at start-up as not ours but registered: only its registration is removed", unmanaged: true, gateway: userModified},
		{name: "RP-owned service identity is never cleaned up", reserved: true, rejected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)
			unregistered := 0
			if !tc.reserved {
				m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(tc.gateway, nil).AnyTimes()
				m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(tc.services, tc.servicesErr).AnyTimes()
				m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).
					DoAndReturn(func(_ context.Context, _, _ string, req armnetwork.ServiceGatewayUpdateServicesRequest) error {
						unregistered++
						assert.True(t, ptr.Deref(req.ServiceRequests[0].IsDelete, false), "only the identity's own registration may be removed")
						return nil
					}).AnyTimes()
			}
			dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
			if tc.unmanaged {
				dt.NRPResources.UnmanagedNATGateways = utilsets.NewString(serviceName)
			}
			if tc.reserved {
				dt.NRPResources.ReservedOutboundServices = utilsets.NewString(serviceName)
			}
			if tc.rejected {
				dt.NRPResources.NATGateways.Delete(serviceName)
			}
			got := &outboundCompletion{}
			outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")

			_, success, err := got.result()
			assert.Equal(t, !tc.wantRetry, success, "%v", err)
			assert.Equal(t, tc.wantRetry, dt.NRPResources.NATGateways.Has(serviceName))
			wantUnregistered := 1
			if tc.reserved || tc.wantRetry {
				wantUnregistered = 0
			}
			assert.Equal(t, wantUnregistered, unregistered, "the identity's own registration must still be removed")
			assert.Equal(t, egressIPSlots{}, dt.egressIPCandidates(serviceName), "a protected gateway must not supply cleanup candidates")
		})
	}
}

func TestServiceUpdaterDeleteOutboundService_DeletesItsOwnNATGateway(t *testing.T) {
	serviceName := outboundServiceName("managed-egress")
	own := &armnetwork.NatGateway{Name: ptr.To(serviceName), Tags: managedResourceTags(), Properties: &armnetwork.NatGatewayPropertiesFormat{}}
	for _, tc := range []struct {
		name          string
		services      []*armnetwork.ServiceGatewayService
		servicesErr   error
		wantDeleted   bool
		wantSuccess   bool
		staleSnapshot bool
	}{
		{name: "nothing registered any more: deleted", wantDeleted: true, wantSuccess: true},
		{name: "a stale unmanaged snapshot cannot veto live ownership", staleSnapshot: true, wantDeleted: true, wantSuccess: true},
		{name: "its own registration still names it: deleted", services: []*armnetwork.ServiceGatewayService{{Name: ptr.To(serviceName),
			Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
				PublicNatGatewayID: ptr.To("/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/natGateways/" + serviceName)}}},
			wantDeleted: true, wantSuccess: true},
		{name: "its users cannot be read: retried, nothing deleted", servicesErr: errors.New("NRP unavailable")},
		{name: "the Service Gateway is gone: deleted", servicesErr: &azcore.ResponseError{StatusCode: http.StatusNotFound}, wantDeleted: true, wantSuccess: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)
			m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(own, nil).AnyTimes()
			m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(tc.services, tc.servicesErr).AnyTimes()
			m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).AnyTimes()
			if tc.wantDeleted {
				m.nat.EXPECT().Delete(gomock.Any(), "rg", serviceName).Return(nil).Times(1)
				m.expectOwnedPublicIPs(serviceName, 1)
				m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPName(serviceName)).Return(nil).Times(1)
				m.pip.EXPECT().Delete(gomock.Any(), "rg", PublicIPNameV6(serviceName)).Return(nil).Times(1)
			}

			dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
			if tc.staleSnapshot {
				dt.NRPResources.UnmanagedNATGateways = utilsets.NewString(serviceName)
				dt.NRPResources.NATGateways.Delete(serviceName)
			}
			got := &outboundCompletion{}
			outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")

			_, success, err := got.result()
			assert.Equal(t, tc.wantSuccess, success, "%v", err)
		})
	}
}

func TestServiceUpdaterCreateOutboundService_RejectsClusterNATGatewayNotOurs(t *testing.T) {
	const rawLabel = "custom-default"
	serviceName := outboundServiceName(rawLabel)
	ownAddresses := &armnetwork.NatGatewayPropertiesFormat{PublicIPAddresses: []*armnetwork.SubResource{
		{ID: ptr.To("/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/publicIPAddresses/" + PublicIPName(serviceName))}}}
	usedByDefault := []*armnetwork.ServiceGatewayService{{Name: ptr.To("default-natgw"), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
		IsDefault: ptr.To(true), PublicNatGatewayID: ptr.To("/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/natGateways/" + serviceName)}}}
	for _, tc := range []struct {
		name     string
		gateway  *armnetwork.NatGateway
		services []*armnetwork.ServiceGatewayService
	}{
		{name: "untagged with only its own address, as created before tagging", gateway: &armnetwork.NatGateway{Name: ptr.To(serviceName), Properties: ownAddresses}},
		{name: "tagged as ours but used by the default outbound service", services: usedByDefault,
			gateway: &armnetwork.NatGateway{Name: ptr.To(serviceName), Tags: managedResourceTags(), Properties: ownAddresses}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			m := newOutboundMocks(ctrl)
			m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(tc.gateway, nil)
			if tc.services != nil {
				m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(tc.services, nil)
			}
			dt := newTestDiffTracker()
			dt.config = testConfig()
			dt.networkClientFactory = m.factory
			dt.kubeClient = fake.NewSimpleClientset(byoPod(rawLabel, ""))
			startBaseEgressCreate(dt, serviceName)
			rec := &captureRecorder{FakeRecorder: *record.NewFakeRecorder(10)}
			dt.eventRecorder = rec
			got := &outboundCompletion{}
			outboundUpdater(dt, got).createOutboundService(serviceName, &OutboundConfig{}, "corr", "ns", "pod")

			_, success, err := got.result()
			assert.False(t, success)
			assert.ErrorIs(t, err, errNATGatewayNotOwned)
			events := drainEvents(&rec.FakeRecorder)
			if assert.Len(t, events, 1) {
				assert.Contains(t, events[0], egressNATGatewayRejectedReason)
			}
		})
	}
}

// TestDeleteBYOOutboundService_CountsSwallowedUnlinkFailure checks that leftover links
// from non-retried permission/lock refusals are counted.
func TestDeleteBYOOutboundService_CountsSwallowedUnlinkFailure(t *testing.T) {
	const egressIdentity = "byo-metric"
	serviceName := outboundServiceName(egressIdentity)
	run := func(t *testing.T, readErr error, completesUnlink bool) float64 {
		t.Helper()
		RegisterMetrics()
		deleteSubstepFailuresTotal.Reset()
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		m := newOutboundMocks(ctrl)
		m.expectNoManagedOutboundResources(serviceName, wantedCalls(completesUnlink))
		m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).Return(nil, readErr)
		m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).AnyTimes()

		dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
		dt.config = testConfig()
		dt.setBYONATGatewayID(serviceName, byoNATGatewayARMID(egressIdentity))
		NewServiceUpdater(context.Background(), dt, func(string, bool, error) {}, dt.serviceUpdaterTrigger).deleteOutboundService(serviceName, "corr")

		got, err := testutil.GetCounterMetricValue(deleteSubstepFailuresTotal.WithLabelValues(deleteStepDisassociateNAT))
		assert.NoError(t, err)
		return got
	}

	assert.Equal(t, float64(1), run(t, &azcore.ResponseError{StatusCode: http.StatusForbidden}, true), "a left-behind link must be counted")
	assert.Zero(t, run(t, errors.New("transient"), false), "control: a retried unlink failure is not a left-behind link")
	assert.Zero(t, run(t, notFoundError(), true), "control: an already-gone gateway counts nothing")
}

type captureRecorder struct {
	record.FakeRecorder
	objects []runtime.Object
}

func (r *captureRecorder) Event(object runtime.Object, eventType, reason, message string) {
	r.objects = append(r.objects, object)
	r.FakeRecorder.Event(object, eventType, reason, message)
}

// TestOutboundServiceWithSeparateNetworkSubscription verifies other-user checks use
// the network subscription, not the cluster subscription.
func TestOutboundServiceWithSeparateNetworkSubscription(t *testing.T) {
	const egressIdentity = "custom-default"
	serviceName := outboundServiceName(egressIdentity)
	defaultUsing := func(natGatewayID string) []*armnetwork.ServiceGatewayService {
		return []*armnetwork.ServiceGatewayService{{Name: ptr.To("default-natgw"), Properties: &armnetwork.ServiceGatewayServicePropertiesFormat{
			IsDefault: ptr.To(true), PublicNatGatewayID: ptr.To(natGatewayID)}}}
	}
	netConfig := func(c Config) Config {
		c.NetworkResourceSubscriptionID = "netsub"
		return c
	}

	t.Run("managed delete keeps a gateway the default uses", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		m := newOutboundMocks(ctrl)
		m.nat.EXPECT().Get(gomock.Any(), "rg", serviceName, gomock.Any()).Return(&armnetwork.NatGateway{Name: ptr.To(serviceName), Tags: managedResourceTags()}, nil).AnyTimes()
		m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").
			Return(defaultUsing("/subscriptions/netsub/resourceGroups/rg/providers/Microsoft.Network/natGateways/"+serviceName), nil).AnyTimes()
		m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).AnyTimes()
		dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
		dt.config = netConfig(dt.config)
		got := &outboundCompletion{}
		outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")
		_, success, err := got.result()
		assert.True(t, success, "%v", err)
	})

	t.Run("BYO unlink keeps a gateway the default uses", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		m := newOutboundMocks(ctrl)
		m.expectNoManagedOutboundResources(serviceName, 1)
		byoID := "/subscriptions/netsub/resourceGroups/" + byoNATGatewayRG + "/providers/Microsoft.Network/natGateways/" + egressIdentity
		cfg := netConfig(testConfig())
		gateway := byoNATGateway(egressIdentity)
		gateway.ID = ptr.To(byoID)
		gateway.Properties.ServiceGateway = &armnetwork.SubResource{ID: ptr.To(cfg.ServiceGatewayResourceID())}
		m.nat.EXPECT().Get(gomock.Any(), byoNATGatewayRG, egressIdentity, gomock.Any()).Return(gateway, nil).Times(1)
		m.sgw.EXPECT().GetServices(gomock.Any(), "rg", "sgw").Return(defaultUsing(byoID), nil).Times(1)
		m.sgw.EXPECT().UpdateServices(gomock.Any(), "rg", "sgw", gomock.Any()).Return(nil).Times(1)
		dt := newOutboundDiffTracker(serviceName, m, fake.NewSimpleClientset())
		dt.config = cfg
		dt.setBYONATGatewayID(serviceName, byoID)
		got := &outboundCompletion{}
		outboundUpdater(dt, got).deleteOutboundService(serviceName, "corr")
		_, success, err := got.result()
		assert.True(t, success, "%v", err)
	})
}
