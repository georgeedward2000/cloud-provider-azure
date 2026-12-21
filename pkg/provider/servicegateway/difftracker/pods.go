/*
Copyright 2026 The Kubernetes Authors.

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
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"net/netip"
	"slices"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
)

// ResyncPeriod returns a function that generates a randomized resync duration
// to prevent controllers from syncing in lock-step and overloading the API server.
func ResyncPeriod(base time.Duration) func() time.Duration {
	return func() time.Duration {
		n, _ := rand.Int(rand.Reader, big.NewInt(1000))
		factor := float64(n.Int64())/1000.0 + 1.0
		return time.Duration(float64(base.Nanoseconds()) * factor)
	}
}

// setUpPodInformerForEgress creates an informer for Pods with egress labels.
// It uses label selectors to filter pods efficiently at the API server level,
// reducing memory and CPU overhead by only watching relevant pods.
// podFromDeleteObj decodes the object an informer DeleteFunc receives into a Pod.
//
// A delete event carries either the Pod itself or, when the watch missed the deletion, a
// DeletedFinalStateUnknown tombstone wrapping it. Dropping the tombstone case would silently
// ignore the deletion of an egress pod and strand its cleanup finalizer forever, so the decode is
// kept as a named function that can be exercised directly.
func podFromDeleteObj(obj interface{}) (*v1.Pod, bool) {
	switch v := obj.(type) {
	case *v1.Pod:
		return v, true
	case cache.DeletedFinalStateUnknown:
		pod, ok := v.Obj.(*v1.Pod)
		if !ok {
			klog.Errorf("Cannot convert to *v1.Pod: %T", v.Obj)
			return nil, false
		}
		klog.V(2).Infof("DeleteFunc: processing DeletedFinalStateUnknown for pod %s/%s",
			pod.Namespace, pod.Name)
		return pod, true
	default:
		klog.Errorf("Cannot convert to *v1.Pod: %T", v)
		return nil, false
	}
}

func (dt *DiffTracker) SetUpPodInformer(stopCh <-chan struct{}) error {
	klog.V(2).Infof("setUpPodInformerForEgress: Setting up pod informer with label selector: %s", consts.PodLabelServiceEgressGateway)

	// Create a separate informer factory with label selector to filter pods at the API server
	//
	// Resync is a safety net, not a correctness dependency: the watch should deliver every pod
	// event, and a resync only re-delivers current state as synthetic updates. It is kept short
	// deliberately so that recovery path is exercised routinely rather than a handful of times a
	// day, which is when a latent bug in it would otherwise surface. ResyncPeriod randomizes
	// x1.0-2.0 to avoid lock-step across controllers, so this is an effective 1-2h.
	podInformerFactory := informers.NewSharedInformerFactoryWithOptions(
		dt.kubeClient,
		ResyncPeriod(time.Hour)(),
		informers.WithTweakListOptions(func(options *metav1.ListOptions) {
			// Only watch pods with the egress gateway label
			options.LabelSelector = consts.PodLabelServiceEgressGateway
		}),
	)

	podInformer := podInformerFactory.Core().V1().Pods().Informer()
	// Initial ADDs can be older than the handler's finalizer GET. Only a successful
	// registration confirms a startup owner, not the presence of its key in the cache.
	unconfirmed := dt.startupEgressOwners()
	handler, err := podInformer.AddEventHandler(
		cache.ResourceEventHandlerDetailedFuncs{
			AddFunc: func(obj interface{}, initial bool) {
				pod := obj.(*v1.Pod)
				if dt.podInformerAddPod(pod) && initial {
					delete(unconfirmed, egressPodOwner{pod.Namespace + "/" + pod.Name, string(pod.UID)})
				}
			},
			UpdateFunc: func(oldObj, newObj interface{}) {
				oldPod := oldObj.(*v1.Pod)
				newPod := newObj.(*v1.Pod)
				dt.reconcileEgressPodUpdate(oldPod, newPod)
			},
			DeleteFunc: func(obj interface{}) {
				// Deletion is normally handled via UpdateFunc (2-phase deletion sets DeletionTimestamp
				// before the finalizer is removed). This is a defensive backup for
				// DeletedFinalStateUnknown and pods created during CCM downtime.
				pod, ok := podFromDeleteObj(obj)
				if !ok {
					return
				}
				// Idempotent - safe even if already processed in UpdateFunc.
				dt.podInformerRemovePod(pod)
			},
		})
	if err != nil {
		return fmt.Errorf("setUpPodInformerForEgress: add event handlers: %w", err)
	}

	// Start the informer factory
	klog.V(2).Infof("setUpPodInformerForEgress: Starting pod informer factory")
	podInformerFactory.Start(stopCh)
	if !cache.WaitForCacheSync(stopCh, handler.HasSynced) {
		return fmt.Errorf("setUpPodInformerForEgress: cache sync stopped before completion")
	}
	klog.V(2).Infof("setUpPodInformerForEgress: Pod informer successfully initialized and synced")
	// A label removed between the startup sweep and the informer's initial list produces no event.
	ctx := wait.ContextForChannel(stopCh)
	recoverUnlabelledPodFinalizers(ctx, dt)
	for owner := range unconfirmed {
		dt.recheckEgressOwner(ctx, owner, nil)
	}
	unconfirmed = nil
	dt.mu.Lock()
	if dt.awaitingPodReplay && ctx.Err() == nil {
		dt.awaitingPodReplay = false
		dt.triggerLocationsUpdater()
	}
	dt.mu.Unlock()
	return ctx.Err()
}

type egressPodOwner struct {
	key string
	uid string
}

type egressObservation struct {
	owner   egressPodOwner
	serving string
}

// A registration can prevent a new conflicting route but never creates membership.
// Its holds follow the Pod guard or the matching UID's pending record, not copies of that record.
type egressHold struct {
	slot             egressAddress
	service, serving string
	blocked          bool
}

func holdsMatch(holds []egressHold, service string, previous map[egressAddress]egressObservation) bool {
	if len(holds) != len(previous) {
		return false
	}
	for _, h := range holds {
		if _, ok := previous[h.slot]; !ok || h.service != service {
			return false
		}
	}
	return true
}

func (dt *DiffTracker) holdEgressSlotsLocked(service string, previous map[egressAddress]egressObservation) []egressHold {
	if dt.egressHolds == nil {
		dt.egressHolds = make(map[egressAddress][]*egressHold)
	}
	holds := make([]egressHold, len(previous))
	i := 0
	for slot, observed := range previous {
		holds[i] = egressHold{slot: slot, service: service, serving: observed.serving}
		dt.egressHolds[slot] = append(dt.egressHolds[slot], &holds[i])
		i++
	}
	return holds
}

func (dt *DiffTracker) releaseEgressHoldsLocked(holds []egressHold) {
	for i := range holds {
		h := &holds[i]
		claims := dt.egressHolds[h.slot]
		idx := slices.Index(claims, h)
		if idx < 0 {
			continue
		}
		if len(claims) == 1 {
			delete(dt.egressHolds, h.slot)
		} else {
			dt.egressHolds[h.slot] = slices.Delete(claims, idx, idx+1)
		}
		if h.blocked {
			dt.triggerLocationsUpdater()
		}
	}
}

func (dt *DiffTracker) egressHeldLocked(slot egressAddress, service string, registered bool) bool {
	for _, h := range dt.egressHolds[slot] {
		if h.service != service && (!registered || h.serving != service) {
			h.blocked = true
			return true
		}
	}
	return false
}

func (dt *DiffTracker) observeEgressLocked(slot egressAddress) egressObservation {
	tracked := dt.K8sResources.Nodes[slot.location].Pods[slot.address]
	observed := egressObservation{owner: egressPodOwner{tracked.OutboundPodKey, tracked.OutboundPodUID}}
	if shared := dt.K8sResources.sharedEgress[slot]; shared != nil && shared.uniqueService() == "" {
		observed.serving = shared.serving
	} else if tracked.PublicOutboundIdentity != "" && !dt.NRPResources.unboundNATGateways.Has(tracked.PublicOutboundIdentity) &&
		dt.NRPResources.Locations[slot.location].Addresses[slot.address].Services.Has(tracked.PublicOutboundIdentity) {
		observed.serving = tracked.PublicOutboundIdentity
	}
	if observed.serving != "" && dt.egressHeldLocked(slot, observed.serving, true) {
		observed.serving = ""
	}
	return observed
}

func (dt *DiffTracker) observeRegistrationLocked(pod *v1.Pod, addresses []string, previous map[egressAddress]egressObservation) {
	hosts := PodNodeLocationsByFamily(pod)
	for _, address := range addresses {
		if location, ok := NodeLocationForAddress(hosts, address); ok {
			slot := egressAddress{location, address}
			previous[slot] = dt.observeEgressLocked(slot)
		}
	}
}

type bufferedClaim struct {
	owner   egressPodOwner
	service string
	slot    egressAddress
}

func (dt *DiffTracker) recheckEgressOwner(ctx context.Context, owner egressPodOwner, replacement *v1.Pod) {
	namespace, name, _ := strings.Cut(owner.key, "/")
	if namespace == "" || name == "" || owner.uid == "" || ctx.Err() != nil {
		return
	}
	dt.resolvePodOwnership(ctx, &v1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: namespace, Name: name, UID: types.UID(owner.uid),
	}}, replacement, false)
}

func (dt *DiffTracker) startupEgressOwners() map[egressPodOwner]bool {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	owners := make(map[egressPodOwner]bool)
	for _, node := range dt.K8sResources.Nodes {
		for _, pod := range node.Pods {
			if pod.PublicOutboundIdentity != "" && pod.OutboundPodUID != "" {
				owners[egressPodOwner{pod.OutboundPodKey, pod.OutboundPodUID}] = true
			}
		}
	}
	for _, pending := range dt.pendingPods {
		for _, pod := range pending {
			owners[egressPodOwner{pod.PodKey, pod.PodUID}] = true
		}
	}
	for _, shared := range dt.K8sResources.sharedEgress {
		for owner := range shared.owners {
			owners[owner] = true
		}
	}
	return owners
}

// reconcileEgressPodUpdate drains departing identities before registration. Same-service moves
// retain the gateway; identity changes retain old cleanup work without stripping the live Pod.
func (dt *DiffTracker) reconcileEgressPodUpdate(oldPod, newPod *v1.Pod) {
	if oldPod.UID != newPod.UID || oldPod.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup] != newPod.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup] ||
		oldPod.Labels[consts.PodLabelServiceEgressGateway] != newPod.Labels[consts.PodLabelServiceEgressGateway] || !hasPodFinalizer(newPod) {
		dt.forgetStartupBYOOwner(oldPod)
	}
	// A relist can coalesce deletion and recreation. Resolve the key once: register
	// its current UID under the same guard before draining the previous owner.
	if oldPod.UID != "" && newPod.UID != "" && oldPod.UID != newPod.UID {
		dt.recheckEgressOwner(context.Background(), egressPodOwner{oldPod.Namespace + "/" + oldPod.Name, string(oldPod.UID)}, newPod)
		return
	}
	needsRemove, needsAdd, releaseUnlabelledFinalizer, reason := egressPodUpdateActions(oldPod, newPod)
	if !needsRemove && !needsAdd && !releaseUnlabelledFinalizer {
		klog.V(4).Infof("setUpPodInformerForEgress: Pod %s/%s update has no relevant changes, skipping",
			newPod.Namespace, newPod.Name)
		return
	}

	klog.V(2).Infof("setUpPodInformerForEgress: Pod %s/%s update: %s", newPod.Namespace, newPod.Name, reason)
	if releaseUnlabelledFinalizer {
		dt.releaseUnlabelledPodFinalizer(context.Background(), newPod, false)
		return
	}
	if needsRemove && needsAdd {
		ctx := context.Background()
		key := newPod.Namespace + "/" + newPod.Name
		unlock, err := dt.lockPodForRegistration(ctx, key, newPod)
		if err != nil {
			return
		}
		defer unlock()
		if oldPod.UID != "" && oldPod.UID == newPod.UID {
			if entry := dt.holdEgressMove(oldPod, newPod, key); entry != nil {
				if dt.registerEgressPodGuarded(ctx, newPod, entry, false) == nil {
					dt.triggerLocationsUpdater()
				}
				return
			}
		}
		dt.podInformerDrainForReplaceGuarded(oldPod, newPod)
		dt.podInformerRegisterPodGuarded(ctx, newPod)
		return
	}
	if needsRemove {
		dt.podInformerRemovePod(oldPod)
	}
	if needsAdd {
		dt.podInformerAddPod(newPod)
	}
}

// Keep a shared claim visible until guarded registration can replace it under mu.
func (dt *DiffTracker) relabelsSharedEgressLocked(pod *v1.Pod, key string) bool {
	if len(dt.K8sResources.sharedEgress) == 0 || pod.UID == "" {
		return false
	}
	service := podEgressGatewayName(pod)
	hosts := PodNodeLocationsByFamily(pod)
	owner := egressPodOwner{key, string(pod.UID)}
	for _, address := range PodEgressAddresses(pod) {
		host, ok := NodeLocationForAddress(hosts, address)
		if shared := dt.K8sResources.sharedEgress[egressAddress{host, address}]; ok && shared != nil {
			if existing := shared.owners[owner]; existing != "" && existing != service {
				return true
			}
		}
	}
	return false
}

// Keep creation and its backoff while a same-UID move is confirmed. A concurrent
// create may promote the old buffer, but resolution prevents its publication.
func (dt *DiffTracker) holdEgressMove(pod, next *v1.Pod, key string) *pendingPodToProcess {
	service, uid := podEgressGatewayName(pod), string(pod.UID)
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if service == podEgressGatewayName(next) {
		if !slices.ContainsFunc(dt.pendingPods[service], func(p PendingPodUpdate) bool {
			return p.PodKey == key && p.PodUID == uid
		}) {
			return nil
		}
	} else if !dt.relabelsSharedEgressLocked(next, key) || !dt.podWantsEgressLocked(next) {
		return nil
	}
	dt.deferEgressOwnerLocked(service, egressPodOwner{key, uid}, PodEgressAddresses(pod)...)
	return &pendingPodToProcess{Key: key, Record: dt.pendingPodDeletions[key]}
}

// egressPodUpdateActions decides whether an updated egress pod must be removed from its old gateway
// and/or (re-)added to its current one. Change-detection uses the full PodIPs set and the per-family
// node locations, so a dual-stack address or secondary-family location change is reconciled.
// DeletionTimestamp being set, or the Phase leaving Running/Pending, makes the pod invalid (removal).
func egressPodUpdateActions(oldPod, newPod *v1.Pod) (needsRemove, needsAdd, releaseUnlabelledFinalizer bool, reason string) {
	var prevEgressGatewayName, currEgressGatewayName string
	if oldPod.Labels != nil {
		prevEgressGatewayName = strings.ToLower(oldPod.Labels[consts.PodLabelServiceEgressGateway])
	}
	if newPod.Labels != nil {
		currEgressGatewayName = strings.ToLower(newPod.Labels[consts.PodLabelServiceEgressGateway])
	}

	oldIPs := PodEgressAddresses(oldPod)
	newIPs := PodEgressAddresses(newPod)
	labelChanged := prevEgressGatewayName != currEgressGatewayName
	oldHadIPs := oldPod.Status.HostIP != "" && len(oldIPs) > 0
	newHasIPs := newPod.Status.HostIP != "" && len(newIPs) > 0
	// Re-register when the addresses OR the per-family node locations change: a secondary-family host
	// IP change (Status.HostIPs) while the primary HostIP is unchanged still moves that family's
	// address to a new location and must be re-synced, so compare the family->location map, not just
	// the primary HostIP.
	ipsChanged := !slices.Equal(oldIPs, newIPs) ||
		!maps.Equal(PodNodeLocationsByFamily(oldPod), PodNodeLocationsByFamily(newPod))

	oldWasValid := oldPod.DeletionTimestamp == nil &&
		(oldPod.Status.Phase == v1.PodRunning || oldPod.Status.Phase == v1.PodPending)
	newIsValid := newPod.DeletionTimestamp == nil &&
		(newPod.Status.Phase == v1.PodRunning || newPod.Status.Phase == v1.PodPending)

	switch {
	case currEgressGatewayName == "" && hasPodFinalizer(newPod):
		// Checked before a label change so a pod emptied mid relabel chain drains every egress still
		// holding its addresses, not only the previous label.
		releaseUnlabelledFinalizer = true
		reason = "pod has empty egress label and cleanup finalizer"
	case !newIsValid && hasPodFinalizer(newPod):
		needsRemove = true
		reason = "inactive pod retains cleanup finalizer"
	case labelChanged:
		// Remove from the old gateway (if it had IPs), add to the new one (if valid and has IPs).
		needsRemove = prevEgressGatewayName != "" && oldHadIPs
		needsAdd = currEgressGatewayName != "" && newHasIPs && newIsValid
		reason = fmt.Sprintf("label changed from %s to %s", prevEgressGatewayName, currEgressGatewayName)
	case currEgressGatewayName == "":
		// Not an egress pod and the label did not change; nothing to do.
	case oldWasValid && !newIsValid && oldHadIPs:
		needsRemove = true
		reason = fmt.Sprintf("pod became invalid (Phase: %s, DeletionTimestamp: %v)",
			newPod.Status.Phase, newPod.DeletionTimestamp != nil)
	case !oldHadIPs && newHasIPs && newIsValid:
		needsAdd = true
		reason = "completed IP initialization"
	case oldHadIPs && !newHasIPs:
		needsRemove = true
		reason = "lost IPs"
	case !oldWasValid && newIsValid && oldHadIPs && newHasIPs && !ipsChanged:
		// Pod regained validity (e.g. recovered from a transient node-NotReady Unknown phase) with the
		// same addresses; it was removed when it went invalid, so re-add the current set.
		needsAdd = true
		reason = "pod regained validity"
	case oldHadIPs && newHasIPs && ipsChanged && newIsValid:
		// Pod moved, or gained/lost/swapped an IP family - re-register the full address set.
		needsRemove = true
		needsAdd = true
		reason = fmt.Sprintf("IPs changed (HostIP: %s→%s, PodIPs: %v→%v)",
			oldPod.Status.HostIP, newPod.Status.HostIP, oldIPs, newIPs)
	case oldHadIPs && newHasIPs && !newIsValid:
		needsRemove = true
		reason = fmt.Sprintf("pod became invalid while having IPs (Phase: %s, DeletionTimestamp: %v)",
			newPod.Status.Phase, newPod.DeletionTimestamp != nil)
	}
	return needsRemove, needsAdd, releaseUnlabelledFinalizer, reason
}

// podInformerAddPod handles pod addition events for egress.
// It validates the pod has the required egress label and IPs, then calls Engine.AddPod().
// The Engine handles all states:
// - Service doesn't exist → Engine creates NAT Gateway and buffers pod
// - Service being created → Engine buffers pod
// - Service ready → Engine adds pod immediately
func (dt *DiffTracker) podInformerAddPod(pod *v1.Pod) bool {
	// Validate pod has egress label (should always be true due to label selector, but check anyway)
	if pod.Labels == nil || pod.Labels[consts.PodLabelServiceEgressGateway] == "" {
		if hasPodFinalizer(pod) {
			klog.V(2).Infof("podInformerAddPod: Pod %s/%s has no egress label but carries the cleanup finalizer; releasing it",
				pod.Namespace, pod.Name)
			dt.releaseUnlabelledPodFinalizer(context.Background(), pod, false)
			return false
		}
		klog.V(4).Infof("podInformerAddPod: Pod %s/%s has no egress label, skipping", pod.Namespace, pod.Name)
		return false
	}

	// A pod already marked for deletion (informer sync, or a delete delivered as an ADD) routes to
	// the delete handler.
	if pod.DeletionTimestamp != nil {
		klog.V(2).Infof("podInformerAddPod: Pod %s/%s is being deleted (DeletionTimestamp set), routing to delete handler",
			pod.Namespace, pod.Name)
		dt.podInformerRemovePod(pod)
		return false
	}

	ctx := context.Background()
	unlock, err := dt.lockPodForRegistration(ctx, pod.Namespace+"/"+pod.Name, pod)
	if err != nil {
		return false
	}
	defer unlock()
	return dt.registerEgressPodGuarded(ctx, pod, nil, false) != nil
}

func (dt *DiffTracker) podInformerRegisterPodGuarded(ctx context.Context, pod *v1.Pod) *v1.Pod {
	return dt.registerEgressPodGuarded(ctx, pod, nil, true)
}

func (dt *DiffTracker) registerEgressPodGuarded(ctx context.Context, pod *v1.Pod, resolving *pendingPodToProcess, allowFallback bool) *v1.Pod {
	// Only process pods in Running or Pending phase
	if pod.Status.Phase != v1.PodRunning && pod.Status.Phase != v1.PodPending {
		klog.V(4).Infof("podInformerAddPod: Pod %s/%s is in phase %s (not Running/Pending), skipping",
			pod.Namespace, pod.Name, pod.Status.Phase)
		return nil
	}

	podIPs := dt.podRegistrationAddresses(pod)
	if len(podIPs) == 0 {
		return nil
	}

	egressLabel := strings.ToLower(pod.Labels[consts.PodLabelServiceEgressGateway])
	if !egressIdentityRegex.MatchString(egressLabel) {
		// The label is encoded into the NAT Gateway name/ARM resource ID; an invalid value
		// would produce malformed ARM requests (endless retries).
		klog.Warningf("podInformerAddPod: pod %s/%s has an unusable egress gateway label %q; skipping egress registration",
			pod.Namespace, pod.Name, egressLabel)
		dt.recordEvent(pod, v1.EventTypeWarning, "ServiceGatewayInvalidEgressLabel",
			fmt.Sprintf("Invalid egress gateway label %q: must be a valid Azure resource name (alphanumerics, '-', '_', '.'; start alphanumeric; 1-%d chars)", egressLabel, maxEgressIdentityLength))
		return nil
	}
	egressName := outboundServiceName(egressLabel)
	if IsReservedEgressIdentity(egressLabel) || dt.isReservedOutboundService(egressName) {
		dt.recordEvent(pod, v1.EventTypeWarning, "ServiceGatewayReservedEgressLabel",
			fmt.Sprintf("Egress label %q is reserved for a default service; choose a different value", egressLabel))
		return nil
	}
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)

	klog.V(2).Infof("podInformerAddPod: Pod %s added with egress %s (HostIP=%s, PodIPs=%v)",
		podKey, egressName, pod.Status.HostIP, podIPs)

	owner := egressPodOwner{podKey, string(pod.UID)}
	previous := make(map[egressAddress]egressObservation, len(podIPs))
	var last *v1.Pod
	var bufferedRevision uint64
	// A fresh status can precede the informer. Keep the first observation of
	// unchanged addresses, even if an older write is acknowledged during a GET.
	observe := func(current *v1.Pod) {
		if last != nil && current.Status.HostIP == last.Status.HostIP && current.Status.PodIP == last.Status.PodIP &&
			slices.Equal(current.Status.HostIPs, last.Status.HostIPs) && slices.Equal(current.Status.PodIPs, last.Status.PodIPs) {
			return
		}
		dt.mu.Lock()
		defer dt.mu.Unlock()
		if last == nil {
			bufferedRevision = dt.bufferedPodRevision
			dt.observeRegistrationLocked(current, podIPs, previous)
		} else {
			next := make(map[egressAddress]egressObservation)
			dt.observeRegistrationLocked(current, PodEgressAddresses(current), next)
			for slot := range next {
				if prior, ok := previous[slot]; ok {
					next[slot] = prior
				}
			}
			previous = next
		}
		last = current
		if resolving != nil {
			dt.holdRegistrationLocked(resolving, current, egressName, previous)
			return
		}
		guard := dt.podFinalizerGuards[podKey]
		if holdsMatch(guard.holds, egressName, previous) {
			return
		}
		prior := guard.holds
		dt.releaseEgressHoldsLocked(prior)
		guard.holds = dt.holdEgressSlotsLocked(egressName, previous)
		// Guard release only sees the refreshed holds, not the service we stopped holding.
		if len(prior) != 0 && (len(guard.holds) == 0 || prior[0].service != egressName) {
			dt.resumePendingDeletionLocked(prior[0].service)
			dt.releaseUnclaimedBYOLinkLocked(prior[0].service)
		}
	}
	observe(pod)

	deferRegistration := func() {
		if resolving == nil && dt.deferEgressOwnerLocked(egressName, owner, podIPs...) {
			// A stale owner's recheck is not an ADD and must not supersede this intent.
			record := dt.pendingPodDeletions[podKey].forUID(owner.uid)
			guard := dt.podFinalizerGuards[podKey]
			dt.setPendingRegistrationLocked(record, egressName, guard.holds)
			guard.holds = nil
			dt.triggerLocationsUpdater()
		}
	}
	// A failed finalizer write can still return a confirmed owner. A failed GET
	// cannot confirm a new UID, so retain the ADD for guarded resolution.
	current, err := dt.addPodFinalizerGuarded(ctx, pod, observe)
	if errors.Is(err, ErrPodGoneOrReplaced) {
		if current != nil {
			dt.holdSupersedingEgress(current, podKey)
		}
		return nil
	}
	if ctx.Err() != nil {
		return nil
	}
	if current == nil && !allowFallback {
		dt.mu.Lock()
		deferRegistration()
		dt.mu.Unlock()
		return nil
	}
	if err != nil {
		klog.Warningf("podInformerAddPod: registering egress pod %s WITHOUT cleanup finalizer after retries: %v", podKey, err)
		RecordPodFinalizerAddFailed()
		dt.recordEvent(pod, v1.EventTypeWarning, "ServiceGatewayFinalizerAddFailed",
			fmt.Sprintf("Failed to add ServiceGateway cleanup finalizer after retries; egress pod registered without NRP-drain protection: %v", err))
	}
	if current != nil {
		// observe keeps last at the event object while its address status is unchanged.
		if last != pod {
			podIPs = dt.podRegistrationAddresses(current)
		}
		pod = current
		if len(podIPs) == 0 {
			return nil
		}
	}

	// Register each pod IP under its same-family node location (see PodNodeLocationsByFamily).
	hostByFamily := PodNodeLocationsByFamily(pod)
	locations := make(map[string]string, len(podIPs))
	for _, podIP := range podIPs {
		location, ok := NodeLocationForAddress(hostByFamily, podIP)
		if !ok {
			klog.Warningf("podInformerAddPod: pod %s/%s has no same-family node IP for PodIP %q (HostIPs=%v); skipping that address",
				pod.Namespace, pod.Name, podIP, pod.Status.HostIPs)
			dt.recordEvent(pod, v1.EventTypeWarning, "ServiceGatewayNoNodeLocation",
				fmt.Sprintf("No same-family node IP for pod address %q; the node must expose that IP family in status.hostIPs", podIP))
			continue
		}
		locations[podIP] = location
	}
	if len(locations) == 0 {
		return nil
	}

	dt.mu.Lock()
	defer dt.mu.Unlock()
	if ctx.Err() != nil {
		return nil
	}
	if (current == nil || bufferedRevision != dt.bufferedPodRevision) && dt.hasCompetingBufferLocked(owner, locations) {
		deferRegistration()
		return nil
	}
	for address, location := range locations {
		tracked := dt.K8sResources.Nodes[location].Pods[address]
		other := egressPodOwner{tracked.OutboundPodKey, tracked.OutboundPodUID}
		if tracked.PublicOutboundIdentity != "" && other != owner && (current == nil || previous[egressAddress{location, address}].owner != other) {
			deferRegistration()
			return nil
		}
	}
	if resolving != nil {
		if dt.pendingPodDeletions[podKey] != resolving.Record {
			return nil
		}
		if resolving.Record.UID != owner.uid || len(resolving.Record.OtherUIDs) != 0 {
			// Registration can cancel this UID's cleanup. Return the exact remaining
			// group, still under mu, for the caller to drain the departed UIDs.
			defer func() { resolving.Record = dt.pendingPodDeletions[podKey] }()
		} else {
			resolved := *resolving.Record
			resolved.ResolutionPending = false
			resolved.collisionSlots = nil
			resolved.pendingRegistration = ""
			dt.releaseEgressHoldsLocked(resolved.registrationStart)
			resolved.registrationStart = nil
			resolved.ResolutionServices, resolved.ResolutionAddresses = nil, nil
			resolving.Record = &resolved
			dt.pendingPodDeletions[podKey] = resolving.Record
		}
	}
	var drains []unlabelledPodReleasePlan
	var competing []bufferedClaim
	if current != nil {
		drains = dt.podClaimDrainsLocked(pod, egressName, locations, &competing)
	}
	for _, drain := range drains {
		if !strings.EqualFold(drain.serviceName, egressName) {
			dt.deletePodLocked(drain.serviceName, drain.location, drain.addresses, pod.Namespace, pod.Name, string(pod.UID), false, true)
		}
	}
	if current != nil {
		dt.reconcileSharedEgressLocked(owner, egressName, locations, previous, competing)
	}
	for _, podIP := range podIPs {
		if location, ok := locations[podIP]; ok {
			dt.addPodLocked(egressName, podKey, string(pod.UID), location, podIP)
		}
	}
	for _, drain := range drains {
		if strings.EqualFold(drain.serviceName, egressName) {
			dt.deletePodLocked(drain.serviceName, drain.location, drain.addresses, "", "", string(pod.UID), true, true)
		}
	}
	if current != nil && resolving == nil {
		dt.finishPendingRegistrationLocked(podKey, current)
	}
	return current
}

// A stale ADD cannot register its successor. Hold the observed addresses until
// a guarded recheck, even if a competing ADD has not yet completed its GET.
func (dt *DiffTracker) holdSupersedingEgress(pod *v1.Pod, key string) {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if pod.UID == "" {
		return
	}
	active := dt.podWantsEgressLocked(pod) && hasEgressLocation(pod)
	if !active && !hasPodFinalizer(pod) {
		return
	}
	uid := string(pod.UID)
	dt.mergePodDeletionLocked(key, &PendingPodDeletion{
		Namespace: pod.Namespace, Name: pod.Name, UID: uid, ResolutionPending: true,
	})
	if active {
		service := podEgressGatewayName(pod)
		previous := make(map[egressAddress]egressObservation)
		dt.observeRegistrationLocked(pod, PodEgressAddresses(pod), previous)
		dt.setPendingRegistrationLocked(dt.pendingPodDeletions[key].forUID(uid), service, dt.holdEgressSlotsLocked(service, previous))
	}
	dt.triggerLocationsUpdater()
}

func (dt *DiffTracker) hasCompetingBufferLocked(owner egressPodOwner, locations map[string]string) bool {
	for _, buffered := range dt.pendingPods {
		for _, pod := range buffered {
			if locations[pod.Address] == pod.Location && pod.Location != "" &&
				(pod.PodKey != owner.key || pod.PodUID != owner.uid) {
				return true
			}
		}
	}
	return false
}

// A fresh GET can publish a status that the informer never observes. Collect the old
// tuples before updating any shared claim, including on startup replay.
func (dt *DiffTracker) podClaimDrainsLocked(pod *v1.Pod, serviceName string, locations map[string]string, competing *[]bufferedClaim) []unlabelledPodReleasePlan {
	uid := string(pod.UID)
	if uid == "" {
		return nil
	}
	key := pod.Namespace + "/" + pod.Name
	var drains []unlabelledPodReleasePlan
	remember := func(identity, location, address string) {
		if !dt.isOutboundIdentityLocked(identity) ||
			strings.EqualFold(identity, serviceName) && locations[address] == location {
			return
		}
		drains = append(drains, unlabelledPodReleasePlan{
			serviceName: identity, location: location, addresses: []string{address},
		})
	}
	for location, node := range dt.K8sResources.Nodes {
		for address, tracked := range node.Pods {
			if tracked.OutboundPodUID == uid && (tracked.OutboundPodKey == "" || tracked.OutboundPodKey == key) {
				remember(tracked.PublicOutboundIdentity, location, address)
			}
		}
	}
	owner := egressPodOwner{key, uid}
	for slot, shared := range dt.K8sResources.sharedEgress {
		if name := shared.owners[owner]; name != "" {
			remember(name, slot.location, slot.address)
		}
	}
	var unchanged map[string]bool
	for identity, buffered := range dt.pendingPods {
		for _, tracked := range buffered {
			if tracked.PodUID == uid && (tracked.PodKey == "" || tracked.PodKey == key) {
				remember(identity, tracked.Location, tracked.Address)
				continue
			}
			if competing == nil || tracked.Location == "" || locations[tracked.Address] != tracked.Location {
				continue
			}
			// An unchanged buffer must not requeue another owner of the same address.
			if unchanged == nil {
				unchanged = make(map[string]bool)
				for _, own := range dt.pendingPods[serviceName] {
					if own.PodKey == key && own.PodUID == uid && locations[own.Address] == own.Location {
						unchanged[own.Address] = true
					}
				}
			}
			if !unchanged[tracked.Address] {
				*competing = append(*competing, bufferedClaim{
					owner: egressPodOwner{tracked.PodKey, tracked.PodUID}, service: identity,
					slot: egressAddress{tracked.Location, tracked.Address},
				})
			}
		}
	}
	return drains
}

func (dt *DiffTracker) reconcileSharedEgressLocked(owner egressPodOwner, serviceName string, locations map[string]string, previous map[egressAddress]egressObservation, competing []bufferedClaim) {
	if owner.uid == "" {
		return
	}
	for address, location := range locations {
		prior := dt.K8sResources.Nodes[location].Pods[address]
		if prior.PublicOutboundIdentity != "" {
			slot := egressAddress{location, address}
			dt.shareEgressLocked(slot, egressPodOwner{prior.OutboundPodKey, prior.OutboundPodUID}, prior.PublicOutboundIdentity, owner, serviceName, previous[slot].serving)
		}
	}
	for _, prior := range competing {
		if prior.owner.key == owner.key {
			dt.holdEgressOwnerLocked(prior.service, prior.owner.key, prior.owner.uid, prior.slot)
		} else {
			dt.shareEgressLocked(prior.slot, prior.owner, prior.service, owner, serviceName, previous[prior.slot].serving)
		}
	}
}

func hasEgressLocation(pod *v1.Pod) bool {
	if _, err := netip.ParseAddr(pod.Status.HostIP); err != nil {
		return false
	}
	hosts := PodNodeLocationsByFamily(pod)
	for _, address := range PodEgressAddresses(pod) {
		if _, ok := NodeLocationForAddress(hosts, address); ok {
			return true
		}
	}
	return false
}

func (dt *DiffTracker) podRegistrationAddresses(pod *v1.Pod) []string {
	ips := PodEgressAddresses(pod)
	if pod.Status.HostIP == "" || len(ips) == 0 {
		return nil
	}
	if _, err := netip.ParseAddr(pod.Status.HostIP); err != nil {
		klog.Warningf("podInformerAddPod: pod %s/%s has a malformed HostIP %q; skipping egress registration",
			pod.Namespace, pod.Name, pod.Status.HostIP)
		dt.recordEvent(pod, v1.EventTypeWarning, "ServiceGatewayInvalidPodIP",
			fmt.Sprintf("Malformed HostIP %q on the pod status", pod.Status.HostIP))
		return nil
	}
	addresses := ips[:0]
	for _, address := range ips {
		if _, err := netip.ParseAddr(address); err != nil {
			klog.Warningf("podInformerAddPod: pod %s/%s has a malformed PodIP %q; skipping that address",
				pod.Namespace, pod.Name, address)
			dt.recordEvent(pod, v1.EventTypeWarning, "ServiceGatewayInvalidPodIP",
				fmt.Sprintf("Malformed PodIP %q on the pod status", address))
			continue
		}
		addresses = append(addresses, address)
	}
	return addresses
}

// podInformerRemovePod handles egress pod deletion. Engine.DeletePod drain-gates the finalizer: for
// a tracked pod it is removed only after every address drains from NRP (CheckPendingPodDeletions, or
// RemoveLastPodFinalizers after NAT Gateway deletion for the last pod). Missing labels or IPs
// do not prove cleanup is complete; known associations are recovered before release.
func (dt *DiffTracker) podInformerRemovePod(pod *v1.Pod) {
	dt.forgetStartupBYOOwner(pod)
	// Validate pod has egress label
	if pod.Labels == nil || pod.Labels[consts.PodLabelServiceEgressGateway] == "" {
		if hasFinalizer(pod.Finalizers, ServiceGatewayPodCleanupFinalizer) {
			klog.V(2).Infof("podInformerRemovePod: Pod %s/%s has no egress label but carries the cleanup finalizer; releasing it",
				pod.Namespace, pod.Name)
			dt.releaseUnlabelledPodFinalizer(context.Background(), pod, false)
			return
		}
		klog.V(4).Infof("podInformerRemovePod: Pod %s/%s has no egress label, skipping", pod.Namespace, pod.Name)
		return
	}

	// A live pod whose egress label key was removed leaves the label-filtered watch through a delete
	// event carrying its previous, still-labelled object. Drain every egress that may still hold it.
	if pod.DeletionTimestamp == nil && (pod.Status.Phase == v1.PodRunning || pod.Status.Phase == v1.PodPending) {
		live, err := dt.getPodByNamespaceName(context.Background(), pod.Namespace, pod.Name)
		if err != nil && !apierrors.IsNotFound(err) {
			dt.enqueuePodResolution(context.Background(), pod)
			return
		}
		if err == nil &&
			live.UID == pod.UID && hasPodFinalizer(live) && podEgressGatewayName(live) == "" {
			klog.V(2).Infof("podInformerRemovePod: Pod %s/%s lost its egress label; releasing its cleanup finalizer after draining",
				pod.Namespace, pod.Name)
			dt.releaseUnlabelledPodFinalizer(context.Background(), live, false)
			return
		}
	}

	egressName := outboundServiceName(pod.Labels[consts.PodLabelServiceEgressGateway])
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	podIPs := PodEgressAddresses(pod)

	// No new IPs to drain. But if an earlier event already drain-gated this pod (the kubelet can
	// clear a terminating pod's PodIPs after we registered its address, so the delete event carries
	// none), the finalizer must stay until CheckPendingPodDeletions strips it once NRP confirms the
	// drain. Only strip inline when the engine has no pending drain - a genuinely untracked or
	// never-registered pod - to avoid stranding it.
	if pod.Status.HostIP == "" || len(podIPs) == 0 {
		result := dt.DeletePodWithoutAddresses(egressName, pod.Namespace, pod.Name, string(pod.UID))
		klog.V(2).Infof("podInformerRemovePod: Pod %s has no IPs; finalizer decision=%s (lastPod=%t, enqueued=%t)",
			podKey, result.FinalizerDecision, result.IsLastPod, result.Enqueued)
		if result.FinalizerDecision == PodFinalizerDecisionReleaseNoDrain {
			if err := dt.RemovePodFinalizerByPod(context.Background(), pod); err != nil {
				// The engine proved there is no drain, so queue a finalizer-only record: nothing
				// else re-drives this pod, because the informer only reacts to a state change and a
				// resync delivers an unchanged object.
				RecordPodFinalizerRemoveFailed()
				klog.Errorf("podInformerRemovePod: pod %s could not have its cleanup finalizer removed, queued for retry: %v", podKey, err)
				dt.enqueuePodFinalizerRetry(pod, egressName)
			}
		}
		return
	}

	klog.V(2).Infof("podInformerRemovePod: Pod %s removed from egress %s (HostIP=%s, PodIPs=%v)",
		podKey, egressName, pod.Status.HostIP, podIPs)

	// Atomically remove every address (a dual-stack pod has one per family); the single finalizer is
	// stripped only after all have drained from NRP, never inline.
	result := dt.DeletePod(egressName, pod.Status.HostIP, podIPs, pod.Namespace, pod.Name, string(pod.UID))

	klog.V(2).Infof("podInformerRemovePod: Pod %s finalizer decision=%s (lastPod=%t, enqueued=%t)",
		podKey, result.FinalizerDecision, result.IsLastPod, result.Enqueued)

	// Remove only after the engine explicitly proves that neither local nor NRP state needs a drain.
	// Do not infer release from !IsLastPod && !Enqueued: a local-state miss can still have an NRP
	// mapping, in which case DeletePod reconstructs pending drain tracking and holds the finalizer.
	if result.FinalizerDecision == PodFinalizerDecisionReleaseNoDrain {
		klog.V(2).Infof("podInformerRemovePod: Pod %s has no local or NRP drain; removing finalizer directly", podKey)
		if err := dt.RemovePodFinalizerByPod(context.Background(), pod); err != nil {
			RecordPodFinalizerRemoveFailed()
			klog.Errorf("podInformerRemovePod: pod %s could not have its cleanup finalizer removed, queued for retry: %v", podKey, err)
			dt.enqueuePodFinalizerRetry(pod, egressName)
		}
	}
}

// podInformerDrainForReplace drains only departing addresses. Identity changes retain the old
// service's cleanup conditions; fresh intent checks keep the finalizer on a still-live egress Pod.
func (dt *DiffTracker) podInformerDrainForReplace(oldPod, newPod *v1.Pod) {
	unlock, err := dt.lockPodFinalizer(context.Background(), oldPod.Namespace+"/"+oldPod.Name)
	if err != nil {
		return
	}
	defer unlock()
	dt.podInformerDrainForReplaceGuarded(oldPod, newPod)
}

func (dt *DiffTracker) podInformerDrainForReplaceGuarded(oldPod, newPod *v1.Pod) {
	if oldPod.Labels == nil || oldPod.Labels[consts.PodLabelServiceEgressGateway] == "" {
		return
	}

	oldEgress := outboundServiceName(oldPod.Labels[consts.PodLabelServiceEgressGateway])
	podKey := fmt.Sprintf("%s/%s", oldPod.Namespace, oldPod.Name)
	oldAddrs := PodEgressAddresses(oldPod)
	if oldPod.Status.HostIP == "" || len(oldAddrs) == 0 {
		return
	}

	var newEgress string
	if newPod.Labels != nil {
		newEgress = outboundServiceName(newPod.Labels[consts.PodLabelServiceEgressGateway])
	}

	// Drain each old address that will not stay at its current family node location (removed or
	// moved); keep the ones that stay put so a sole pod's ref-count does not dip to zero. A different
	// egress service drains the full old set.
	oldLocs := PodNodeLocationsByFamily(oldPod)
	var toDrain []string
	if oldEgress != newEgress {
		toDrain = oldAddrs
	} else {
		newLocs := PodNodeLocationsByFamily(newPod)
		newAddrs := PodEgressAddresses(newPod)
		for _, addr := range oldAddrs {
			oldLoc, _ := NodeLocationForAddress(oldLocs, addr)
			newLoc, _ := NodeLocationForAddress(newLocs, addr)
			if !slices.Contains(newAddrs, addr) || oldLoc != newLoc {
				toDrain = append(toDrain, addr)
			}
		}
	}
	if len(toDrain) == 0 {
		return
	}

	klog.V(2).Infof("podInformerDrainForReplace: draining egress %s addresses %v for live re-registration of pod %s (HostIP=%s)",
		oldEgress, toDrain, podKey, oldPod.Status.HostIP)

	namespace, name := oldPod.Namespace, oldPod.Name
	preserveService := oldEgress == newEgress
	if preserveService {
		namespace, name = "", ""
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	for _, address := range toDrain {
		location, exact := NodeLocationForAddress(oldLocs, address)
		if !exact {
			location = oldPod.Status.HostIP
		}
		dt.deletePodLocked(oldEgress, location, []string{address}, namespace, name, string(oldPod.UID), preserveService, exact)
	}
}
