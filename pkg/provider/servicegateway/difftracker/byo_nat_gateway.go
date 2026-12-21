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
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v12"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
)

const (
	egressNATGatewayLinkedReason   = "ServiceGatewayEgressNATGatewayLinked"
	egressNATGatewayRejectedReason = "ServiceGatewayEgressNATGatewayRejected"
)

const natGatewayResourceType = "Microsoft.Network/natGateways"

var byoResourceGroupNameRE = regexp.MustCompile(consts.ResourceGroupNamePattern)

// egressRejectedError marks admission rejections that retry without blocking initial sync between attempts.
type egressRejectedError struct{ error }

var errNoEgressMember = errors.New("no active member pod")

func (e egressRejectedError) Unwrap() error { return e.error }

func isEgressRejected(err error) bool {
	var rejected egressRejectedError
	return errors.As(err, &rejected)
}

// resolveBYONATGateway selects a gateway; nil on success means managed egress.
// The returned pod identifies the event recipient.
func (s *ServiceUpdater) resolveBYONATGateway(ctx context.Context, identity, podNS, podName string) (*armnetwork.NatGateway, *v1.Pod, error) {
	dt := s.diffTracker
	pod, err := dt.egressMemberPod(ctx, identity, podNS, podName, dt.hasUnboundNAT(identity))
	if err != nil {
		return nil, nil, err
	}
	if pod != nil {
		pod, err = dt.reconcileSelectedEgressPod(ctx, identity, pod)
		if err != nil {
			return nil, nil, err
		}
	}
	reject := func(err error) (*armnetwork.NatGateway, *v1.Pod, error) {
		dt.recordEgressEvent(pod, v1.EventTypeWarning, egressNATGatewayRejectedReason,
			fmt.Sprintf("Egress identity %q cannot be used: %v.", identity, err))
		return nil, pod, egressRejectedError{fmt.Errorf("egress identity %q: %w", identity, err)}
	}
	readFailed := func(natGatewayID string, err error) (*armnetwork.NatGateway, *v1.Pod, error) {
		if httpStatus, _ := extractAzureErrorInfo(err); httpStatus == http.StatusForbidden {
			return reject(fmt.Errorf("access denied when reading NAT Gateway %q; grant the cluster identity read and write access to it", natGatewayID))
		}
		return nil, pod, err
	}
	if dt.isReservedOutboundService(identity) {
		return reject(errNATGatewayNotOwned)
	}
	linked, err := dt.recoverPendingBYOLink(ctx, identity, false)
	if err != nil {
		if isAccessDeniedOrLocked(err) {
			return reject(err)
		}
		return nil, pod, err
	}
	if linked != "" {
		// Keep a possibly linked gateway selected until cleanup, regardless of annotation edits.
		natGateway, exists, err := dt.getNatGatewayByID(ctx, linked)
		if err != nil {
			return readFailed(linked, err)
		}
		if exists {
			return natGateway, pod, nil
		}
		dt.setBYONATGatewayID(identity, "")
	}

	resourceGroup, explicitBYO := "", false
	if pod != nil {
		resourceGroup, explicitBYO = pod.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup]
		resourceGroup = strings.TrimSpace(resourceGroup)
	}
	if !explicitBYO {
		exists, canManage, err := dt.clusterNATGatewayState(ctx, identity)
		// An owned gateway can predate this attempt. Deletion rechecks its tag and other users.
		if exists && (canManage || err != nil) {
			dt.mu.Lock()
			if op := dt.pendingServiceOps[identity]; op != nil && !op.Config.IsInbound {
				op.outboundProgress = outboundCleanupRequired
			}
			dt.mu.Unlock()
		}
		if err != nil {
			return nil, pod, err
		}
		if !canManage {
			return reject(errNATGatewayNotOwned)
		}
		return nil, pod, nil
	}
	if problem := validateBYONATGatewayResourceGroup(resourceGroup, dt.config); problem != "" {
		return reject(errors.New(problem))
	}
	gatewayName, kind, ok := serviceIdentity(identity)
	if !ok || kind != Outbound {
		return reject(fmt.Errorf("invalid outbound ServiceGateway name %q", identity))
	}
	natGatewayID := fmt.Sprintf(consts.NatGatewayIDTemplate, dt.config.networkResourceSubscriptionID(), resourceGroup, gatewayName)
	natGateway, exists, err := dt.getNatGatewayByID(ctx, natGatewayID)
	if err != nil {
		return readFailed(natGatewayID, err)
	}
	if !exists {
		return reject(fmt.Errorf("NAT Gateway %q not found in resource group %q", gatewayName, resourceGroup))
	}
	return natGateway, pod, nil
}

func (dt *DiffTracker) hasUnboundNAT(identity string) bool {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	return dt.NRPResources.unboundNATGateways.Has(identity)
}

// A terminal operation need not have succeeded. The backlink itself must also be absent.
func settledBYODetach(gateway *armnetwork.NatGateway) bool {
	p := gateway.Properties
	if p == nil || p.ProvisioningState == nil || p.ServiceGateway != nil && !azcore.IsNullValue(p.ServiceGateway) {
		return false
	}
	state := string(*p.ProvisioningState)
	return strings.EqualFold(state, string(armnetwork.ProvisioningStateSucceeded)) ||
		strings.EqualFold(state, string(armnetwork.ProvisioningStateFailed)) ||
		strings.EqualFold(state, string(armnetwork.ProvisioningStateCanceled)) || strings.EqualFold(state, "Cancelled")
}

// A repair can outlive the member or its addresses during ARM calls.
func (dt *DiffTracker) confirmRepairMember(ctx context.Context, identity, id string, selected *v1.Pod, linked bool) error {
	if selected == nil {
		return ErrPodGoneOrReplaced
	}
	key := selected.Namespace + "/" + selected.Name
	unlock, err := dt.lockPodFinalizer(ctx, key)
	if err != nil {
		return err
	}
	defer unlock()
	current, err := dt.readEgressMember(ctx, identity, selected.Namespace, selected.Name)
	if err != nil {
		return err
	}
	if current == nil || current.UID != selected.UID || !hasEgressLocation(current) ||
		!slices.Equal(PodEgressAddresses(current), PodEgressAddresses(selected)) ||
		!maps.Equal(PodNodeLocationsByFamily(current), PodNodeLocationsByFamily(selected)) {
		return ErrPodGoneOrReplaced
	}
	if linked {
		return nil
	}
	if id == "" {
		if _, explicit := current.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup]; explicit {
			return ErrPodGoneOrReplaced
		}
	} else if !hasPodFinalizer(current) || !strings.EqualFold(dt.declaredBYOLink(current, identity), id) {
		return ErrPodGoneOrReplaced
	}
	return nil
}

// A different member may drive the retry. Withhold this UID's addresses until rechecked.
func (dt *DiffTracker) deferRepairMember(identity string, selected *v1.Pod) {
	if selected == nil {
		return
	}
	owner := egressPodOwner{selected.Namespace + "/" + selected.Name, string(selected.UID)}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if dt.deferEgressOwnerLocked(identity, owner, PodEgressAddresses(selected)...) {
		dt.triggerLocationsUpdater()
	}
}

// egressMemberPod reads from the API because selection also runs before informer startup.
// Prefer the trigger, then buffered arrival order, then sorted startup members.
func (dt *DiffTracker) egressMemberPod(ctx context.Context, identity, podNS, podName string, requireLocation bool) (*v1.Pod, error) {
	if dt.kubeClient == nil {
		return nil, nil
	}
	// A Pod can lose its last address after the worker snapshots the owners.
	eligible := func(pod *v1.Pod) bool {
		return pod != nil && (!requireLocation || hasEgressLocation(pod))
	}
	trigger := podNS + "/" + podName
	if podName != "" {
		if pod, err := dt.readEgressMember(ctx, identity, podNS, podName); err != nil || eligible(pod) {
			return pod, err
		}
	}
	owners := dt.egressPodOwners(identity)
	seen := make(map[string]bool, len(owners))
	seen[trigger] = true
	for _, owner := range owners {
		namespace, name, _ := strings.Cut(owner.key, "/")
		if name == "" || seen[owner.key] {
			continue
		}
		pod, err := dt.readEgressMember(ctx, identity, namespace, name)
		if err != nil {
			return nil, err
		}
		if eligible(pod) {
			// A survivor can create the gateway, but cannot validate the skipped owners.
			dt.mu.Lock()
			for _, skipped := range owners {
				if seen[skipped.key] && dt.deferEgressOwnerLocked(identity, skipped) {
					dt.triggerLocationsUpdater()
				}
			}
			dt.mu.Unlock()
			return pod, nil
		}
		seen[owner.key] = true
	}
	// Only a complete, successful lookup can establish absence. Recheck the observed
	// UIDs under their pod guards, not new members that arrived during the reads.
	for _, owner := range owners {
		dt.recheckEgressOwner(ctx, owner, nil)
	}
	return nil, fmt.Errorf("%w: %q", errNoEgressMember, identity)
}

// The selection GET can see a replacement or an address change ahead of the informer.
func (dt *DiffTracker) reconcileSelectedEgressPod(ctx context.Context, identity string, pod *v1.Pod) (*v1.Pod, error) {
	key := pod.Namespace + "/" + pod.Name
	addresses, hosts := PodEgressAddresses(pod), PodNodeLocationsByFamily(pod)
	missing := make(map[egressAddress]struct{}, len(addresses))
	for _, address := range addresses {
		if location, ok := NodeLocationForAddress(hosts, address); ok {
			missing[egressAddress{location, address}] = struct{}{}
		}
	}
	var stale []egressPodOwner
	check := func(ownerKey, uid, host, address string) {
		if ownerKey != key || uid == "" {
			return
		}
		location, ok := NodeLocationForAddress(hosts, address)
		if uid != string(pod.UID) || !ok || location != host || !slices.Contains(addresses, address) {
			stale = append(stale, egressPodOwner{key, uid})
			return
		}
		delete(missing, egressAddress{host, address})
	}
	dt.mu.Lock()
	for _, buffered := range dt.pendingPods[identity] {
		check(buffered.PodKey, buffered.PodUID, buffered.Location, buffered.Address)
	}
	for slot, shared := range dt.K8sResources.sharedEgress {
		for owner, name := range shared.owners {
			if name == identity {
				check(owner.key, owner.uid, slot.location, slot.address)
			}
		}
	}
	if _, seeded := dt.outboundIdentityPodRefCount.Load(identity); seeded {
		for host, node := range dt.K8sResources.Nodes {
			for address, tracked := range node.Pods {
				if tracked.PublicOutboundIdentity == identity {
					check(tracked.OutboundPodKey, tracked.OutboundPodUID, host, address)
				}
			}
		}
	}
	// A startup LIST may be the only record of a BYO declaration until the informer
	// starts. A crash after the link PUT must leave a recoverable cleanup claim.
	_, byo := pod.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup]
	needsRegistration := (len(missing) != 0 || byo && !hasPodFinalizer(pod)) && hasEgressLocation(pod)
	if len(stale) == 0 && !needsRegistration {
		dt.mu.Unlock()
		return pod, nil
	}
	// Reserve before unlocking so a late address ACK cannot establish a serving owner.
	guard, waiting := dt.beginPodRegistrationLocked(key, pod)
	dt.mu.Unlock()
	unlock, err := dt.waitForPodGuard(ctx, key, guard, waiting)
	if err != nil {
		return nil, err
	}
	defer unlock()
	current := dt.registerEgressPodGuarded(ctx, pod, nil, false)
	if current != nil && !hasPodFinalizer(current) {
		if _, byo := current.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup]; byo {
			return nil, fmt.Errorf("could not protect BYO pod %s for egress identity %q", key, identity)
		}
	}
	if len(stale) == 0 {
		if current == nil {
			return nil, fmt.Errorf("could not confirm pod %s for egress identity %q", key, identity)
		}
		return current, nil
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	for _, owner := range slices.Compact(stale) {
		if current == nil {
			dt.deferEgressOwnerLocked(identity, owner)
		} else if owner.uid != string(current.UID) {
			// The guarded registration already proved this UID was replaced.
			dt.cancelBufferedPodByKeyLocked(identity, key, owner.uid)
			dt.removeLivePodsByKeyLocked(identity, key, owner.uid)
		}
	}
	dt.triggerLocationsUpdater()
	if current == nil {
		return nil, fmt.Errorf("could not confirm pod %s for egress identity %q", key, identity)
	}
	return current, nil
}

func (dt *DiffTracker) readEgressMember(ctx context.Context, identity, namespace, name string) (*v1.Pod, error) {
	pod, err := dt.kubeClient.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading pod %s/%s of egress identity %q: %w", namespace, name, identity, err)
	}
	if pod.DeletionTimestamp != nil ||
		(pod.Status.Phase != v1.PodRunning && pod.Status.Phase != v1.PodPending) ||
		!strings.EqualFold(outboundServiceName(pod.Labels[consts.PodLabelServiceEgressGateway]), identity) {
		return nil, nil
	}
	return pod, nil
}

// Snapshot owners before reading Kubernetes. A key may have more than one outstanding UID.
func (dt *DiffTracker) egressPodOwners(identity string) []egressPodOwner {
	var owners []egressPodOwner
	dt.mu.Lock()
	for _, p := range dt.pendingPods[identity] {
		owners = append(owners, egressPodOwner{p.PodKey, p.PodUID})
	}
	n := len(owners)
	for _, shared := range dt.K8sResources.sharedEgress {
		for owner, name := range shared.owners {
			if name == identity {
				owners = append(owners, owner)
			}
		}
	}
	for _, node := range dt.K8sResources.Nodes {
		for _, pod := range node.Pods {
			if strings.EqualFold(pod.PublicOutboundIdentity, identity) {
				owners = append(owners, egressPodOwner{pod.OutboundPodKey, pod.OutboundPodUID})
			}
		}
	}
	dt.mu.Unlock()
	slices.SortFunc(owners[n:], func(a, b egressPodOwner) int { return strings.Compare(a.key, b.key) })
	return slices.Compact(owners)
}

func (dt *DiffTracker) declaredBYOLink(pod *v1.Pod, identity string) string {
	group := strings.TrimSpace(pod.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup])
	if group == "" || validateBYONATGatewayResourceGroup(group, dt.config) != "" {
		return ""
	}
	name, kind, valid := serviceIdentity(identity)
	if !valid || kind != Outbound {
		return ""
	}
	return fmt.Sprintf(consts.NatGatewayIDTemplate, dt.config.networkResourceSubscriptionID(), group, name)
}

type startupBYOClaim struct {
	service string
	id      string
}

func (dt *DiffTracker) startupBYOLinkLocked(identity, id string) string {
	if id == "" || dt.NRPResources.hasBoundNATGateway(identity) {
		return ""
	}
	if selected := dt.byoNATGateways[identity]; strings.EqualFold(selected, id) {
		return selected
	}
	for _, candidate := range dt.pendingBYOLinks[identity] {
		if strings.EqualFold(candidate, id) {
			return candidate
		}
	}
	return ""
}

// Startup runs before the workers. Only keep hints for links we may have to recover.
func (dt *DiffTracker) rememberStartupBYOOwner(identity string, pod *v1.Pod) {
	id := dt.startupBYOLinkLocked(identity, dt.declaredBYOLink(pod, identity))
	if pod.UID == "" || id == "" {
		return
	}
	if dt.startupBYOOwners == nil {
		dt.startupBYOOwners = make(map[string]map[egressPodOwner]string)
	}
	if dt.startupBYOOwners[identity] == nil {
		dt.startupBYOOwners[identity] = make(map[egressPodOwner]string)
	}
	owner := egressPodOwner{pod.Namespace + "/" + pod.Name, string(pod.UID)}
	dt.startupBYOOwners[identity][owner] = id
}

func (dt *DiffTracker) forgetStartupBYOOwner(pod *v1.Pod) {
	if pod.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup] == "" {
		return
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	delete(dt.startupBYOOwners[podEgressGatewayName(pod)], egressPodOwner{pod.Namespace + "/" + pod.Name, string(pod.UID)})
}

// Only a finalized, current Pod declaring the same target can take over recovery.
func (dt *DiffTracker) hasProtectedBYOPeer(ctx context.Context, claim *startupBYOClaim, uid string) bool {
	// Try at most one alternate if the first observation is stale or unavailable.
	var peers [2]egressPodOwner
	n := 0
	dt.mu.Lock()
	for owner, id := range dt.startupBYOOwners[claim.service] {
		if owner.uid != uid && strings.EqualFold(id, claim.id) {
			peers[n] = owner
			n++
			if n == len(peers) {
				break
			}
		}
	}
	dt.mu.Unlock()
	for _, owner := range peers[:n] {
		namespace, name, _ := strings.Cut(owner.key, "/")
		peer, err := dt.readEgressMember(ctx, claim.service, namespace, name)
		if err == nil && peer != nil && string(peer.UID) == owner.uid && hasPodFinalizer(peer) &&
			strings.EqualFold(dt.declaredBYOLink(peer, claim.service), claim.id) {
			return true
		}
	}
	return false
}

// Recover links before the first member GET can lose the last BYO declaration.
// An interrupted binding repair can also leave a link without an SGW reference.
// The service diff already schedules deletion for registrations without members.
func (dt *DiffTracker) recoverUnregisteredBYOLinks(ctx context.Context, pods *v1.PodList) ([]string, error) {
	if pods == nil {
		return nil, nil
	}
	active := make(map[string]bool)
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp == nil && (pod.Status.Phase == v1.PodRunning || pod.Status.Phase == v1.PodPending) {
			active[outboundServiceName(pod.Labels[consts.PodLabelServiceEgressGateway])] = true
		}
	}

	var recovered []string
	checked := make(map[string]bool)
	deferLink := func(identity, id string) {
		if dt.pendingBYOLinks == nil {
			dt.pendingBYOLinks = make(map[string][]string)
		}
		dt.pendingBYOLinks[identity] = append(dt.pendingBYOLinks[identity], id)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		identity := outboundServiceName(pod.Labels[consts.PodLabelServiceEgressGateway])
		if identity == "" || !hasPodFinalizer(pod) ||
			dt.NRPResources.hasBoundNATGateway(identity) || dt.isReservedOutboundService(identity) {
			continue
		}
		unbound := dt.NRPResources.unboundNATGateways.Has(identity)
		if !unbound && active[identity] && !dt.K8sResources.Egresses.Has(identity) {
			continue
		}
		id := dt.declaredBYOLink(pod, identity)
		if id == "" {
			continue
		}
		key := strings.ToLower(id)
		previous := dt.byoNATGatewayID(identity)
		if checked[key] || strings.EqualFold(previous, id) {
			continue
		}
		checked[key] = true
		if unbound {
			// The diff always queues a worker, even when the only live peer has no IP.
			deferLink(identity, id)
			continue
		}
		linked, err := dt.readBYOLink(ctx, id, false)
		if linked && previous != "" {
			err = fmt.Errorf("egress identity %q has conflicting unregistered BYO cleanup targets %q and %q", identity, previous, id)
		}
		if err != nil {
			if !active[identity] && isAccessDeniedOrLocked(err) {
				dt.logger.Error(err, "Could not recover BYO cleanup target; remove any remaining link manually", "service", identity, "natGateway", id)
				continue
			}
			if !active[identity] || ctx.Err() != nil {
				return nil, err
			}
			deferLink(identity, id)
			dt.logger.V(4).Info("Deferred BYO link recovery to the service worker", "service", identity, "err", err)
			continue
		}
		if !linked {
			continue
		}
		dt.setBYONATGatewayID(identity, id)
		if !active[identity] {
			recovered = append(recovered, identity)
		}
	}
	// Recheck all competing links together: a previously linked candidate may detach during backoff.
	for identity, ids := range dt.pendingBYOLinks {
		if selected := dt.byoNATGatewayID(identity); selected != "" {
			dt.pendingBYOLinks[identity] = append(ids, selected)
			dt.setBYONATGatewayID(identity, "")
		}
	}
	return recovered, nil
}

func (dt *DiffTracker) readBYOLink(ctx context.Context, id string, unbound bool) (bool, error) {
	gateway, exists, err := dt.getNatGatewayByID(ctx, id)
	if err != nil {
		return false, fmt.Errorf("reading unregistered BYO cleanup target %q: %w", id, err)
	}
	if !exists {
		return false, nil
	}
	if gateway == nil || gateway.Properties == nil {
		return false, fmt.Errorf("NAT Gateway %q was read without its properties; cleanup link state is unknown", id)
	}
	if !strings.EqualFold(derefString(gateway.ID), id) {
		return false, fmt.Errorf("NAT Gateway %q returned a missing or mismatched resource ID", id)
	}
	if ref := gateway.Properties.ServiceGateway; ref != nil && !azcore.IsNullValue(ref) && strings.TrimSpace(derefString(ref.ID)) == "" {
		return false, fmt.Errorf("NAT Gateway %q returned a Service Gateway reference without an ID", id)
	}
	if unbound && natGatewayServiceGatewayID(gateway) == "" && !settledBYODetach(gateway) {
		return false, fmt.Errorf("NAT Gateway %q has not confirmed detachment", id)
	}
	return strings.EqualFold(natGatewayServiceGatewayID(gateway), dt.config.ServiceGatewayResourceID()), nil
}

// Startup has finished recording candidates. Only one service worker can resolve this identity.
func (dt *DiffTracker) recoverPendingBYOLink(ctx context.Context, identity string, deleting bool) (string, error) {
	identity = strings.ToLower(identity)
	dt.mu.Lock()
	pending, selected := dt.pendingBYOLinks[identity], dt.byoNATGateways[identity]
	unbound := dt.NRPResources.unboundNATGateways.Has(identity)
	dt.mu.Unlock()
	if len(pending) == 0 {
		return selected, nil
	}
	var denied []string
	for _, id := range pending {
		linked, err := dt.readBYOLink(ctx, id, unbound)
		if err != nil {
			if deleting && isAccessDeniedOrLocked(err) {
				dt.logger.Error(err, "Could not recover BYO cleanup target; remove any remaining link manually", "service", identity, "natGateway", id)
				denied = append(denied, id)
				continue
			}
			return "", err
		}
		if linked {
			if selected != "" && !strings.EqualFold(selected, id) {
				return "", fmt.Errorf("egress identity %q has conflicting unregistered BYO cleanup targets %q and %q", identity, selected, id)
			}
			selected = id
		}
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if selected != "" {
		if dt.byoNATGateways == nil {
			dt.byoNATGateways = make(map[string]string)
		}
		dt.byoNATGateways[identity] = selected
	} else if op := dt.pendingServiceOps[identity]; deleting && op != nil && !op.IsOrphan &&
		op.outboundProgress != outboundCleanupRequired && !dt.NRPResources.NATGateways.Has(identity) {
		op.outboundProgress = outboundFinalizersOnly
	}
	if len(denied) != 0 {
		// Manual cleanup permits finalizer release, not managed fallback on recreation.
		dt.pendingBYOLinks[identity] = denied
	} else {
		delete(dt.pendingBYOLinks, identity)
	}
	if len(dt.pendingPodDeletions) != 0 {
		dt.triggerLocationsUpdater()
	}
	return selected, nil
}

// A denied lookup can outlive deletion while a replacement ADD is still being confirmed.
func (dt *DiffTracker) releaseUnclaimedBYOLinkLocked(service string) {
	if service == "" || len(dt.pendingBYOLinks[service]) == 0 || dt.pendingServiceOps[service] != nil {
		return
	}
	claimed := false
	dt.forEachPendingRegistrationLocked(func(name string) {
		claimed = claimed || name == service
	})
	if !claimed {
		delete(dt.pendingBYOLinks, service)
	}
}

func (dt *DiffTracker) recordEgressEvent(pod *v1.Pod, eventType, reason, message string) {
	if pod != nil {
		dt.recordEvent(pod, eventType, reason, message)
	}
}

// validateBYONATGatewayResourceGroup checks the name syntax and rejects the cluster resource group.
// It returns a rejection reason, or an empty string when valid.
func validateBYONATGatewayResourceGroup(resourceGroup string, config Config) string {
	if !byoResourceGroupNameRE.MatchString(resourceGroup) {
		return fmt.Sprintf("%s %q must be a valid Azure resource group name",
			consts.PodAnnotationServiceEgressGatewayResourceGroup, resourceGroup)
	}
	if strings.EqualFold(resourceGroup, config.ResourceGroup) {
		return fmt.Sprintf("resource group %q is the cluster resource group; BYO NAT Gateways must be outside it", resourceGroup)
	}
	return ""
}

// validateBYONATGatewayID requires a NAT Gateway ARM ID in the network subscription,
// outside the cluster resource group. It returns a rejection reason, or an empty string when valid.
func validateBYONATGatewayID(id string, config Config) string {
	parsed, err := arm.ParseResourceID(id)
	switch {
	case err != nil:
		return fmt.Sprintf("NAT Gateway ID %q is not an Azure resource ID", id)
	case !strings.EqualFold(parsed.ResourceType.String(), natGatewayResourceType) || parsed.Parent == nil ||
		!strings.EqualFold(parsed.Parent.ResourceType.String(), arm.ResourceGroupResourceType.String()):
		return fmt.Sprintf("%q is not the ID of a NAT Gateway in a resource group (%s)", id, natGatewayResourceType)
	case !strings.EqualFold(parsed.SubscriptionID, config.networkResourceSubscriptionID()):
		return fmt.Sprintf("NAT Gateway %q is not in the cluster's network subscription %q", id, config.networkResourceSubscriptionID())
	case strings.EqualFold(parsed.ResourceGroupName, config.ResourceGroup):
		return fmt.Sprintf("NAT Gateway %q is in the cluster resource group %q, which only holds NAT Gateways this controller manages", id, config.ResourceGroup)
	}
	return ""
}

// cleanupManagedOutboundResources removes owned resources left by an interrupted managed creation.
func (s *ServiceUpdater) cleanupManagedOutboundResources(ctx context.Context, identity, correlationID string, confirm func() error) error {
	dt := s.diffTracker
	gateway, canManage, err := dt.unlinkNatGatewayIf(ctx, dt.config.ServiceGatewayResourceName, identity, dt.config.ResourceGroup, identity, confirm)
	if err != nil {
		if gateway == nil {
			return egressLookupError{error: err}
		}
		return err
	}
	if !canManage {
		s.logger.V(2).Info("Kept NAT Gateway and Public IPs not owned by this identity", "serviceUID", identity)
		return nil
	}
	if gateway != nil {
		return s.deleteManagedOutboundResources(ctx, identity, correlationID, gateway, confirm)
	}
	owned, err := s.deleteOwnedOutboundPublicIPs(ctx, identity, correlationID, confirm)
	if err != nil && !owned {
		return egressLookupError{error: err}
	}
	return err
}

// otherServiceUsing finds another service using the NAT Gateway.
// A missing Service Gateway has no remaining users.
func (dt *DiffTracker) otherServiceUsing(ctx context.Context, identity, natGatewayID string) (string, error) {
	services, err := dt.networkClientFactory.GetServiceGatewayClient().GetServices(ctx, dt.config.ResourceGroup, dt.config.ServiceGatewayResourceName)
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) && respErr.StatusCode == http.StatusNotFound {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("getting Service Gateway services: %w", err)
	}
	return otherServiceUsingNATGateway(services, identity, natGatewayID), nil
}

const scopeLockedErrorCode = "ScopeLocked"

// isLinkRefusal identifies a non-retryable rejection of the initial NAT Gateway link PUT.
// Polling/final GET errors may happen after the link was applied, so the saved
// BYO NAT Gateway ID must be retained for cleanup.
func isLinkRefusal(respErr *azcore.ResponseError) bool {
	if !isResponseForMethod(respErr, http.MethodPut) {
		return false
	}
	switch respErr.StatusCode {
	case http.StatusConflict:
		return strings.EqualFold(respErr.ErrorCode, scopeLockedErrorCode)
	case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusPreconditionFailed:
		return false
	}
	return respErr.StatusCode >= 400 && respErr.StatusCode < 500
}

func isAccessDeniedOrLocked(err error) bool {
	var respErr *azcore.ResponseError
	return errors.As(err, &respErr) && (respErr.StatusCode == http.StatusForbidden || strings.EqualFold(respErr.ErrorCode, scopeLockedErrorCode))
}

// validateBYONATGateway requires readable properties, StandardV2 SKU, and no link to another Service Gateway.
// It returns a rejection reason, or an empty string when valid.
// Public addresses and IP-family configuration remain the owner's responsibility.
func validateBYONATGateway(natGateway *armnetwork.NatGateway, serviceGatewayID string) string {
	name := derefString(natGateway.Name)
	if natGateway.Properties == nil {
		return fmt.Sprintf("NAT Gateway %q was read without its properties", name)
	}
	sku := ""
	if natGateway.SKU != nil && natGateway.SKU.Name != nil {
		sku = string(*natGateway.SKU.Name)
	}
	if !strings.EqualFold(sku, string(armnetwork.NatGatewaySKUNameStandardV2)) {
		return fmt.Sprintf("NAT Gateway %q has SKU %q; Service Gateway egress requires %q", name, sku, armnetwork.NatGatewaySKUNameStandardV2)
	}
	if linked := natGatewayServiceGatewayID(natGateway); linked != "" && !strings.EqualFold(linked, serviceGatewayID) {
		return fmt.Sprintf("NAT Gateway %q is already linked to Service Gateway %q", name, linked)
	}
	return ""
}

func otherServiceUsingNATGateway(services []*armnetwork.ServiceGatewayService, identity, natGatewayID string) string {
	if natGatewayID == "" {
		return ""
	}
	for _, service := range services {
		if service == nil || service.Properties == nil || strings.EqualFold(derefString(service.Name), identity) {
			continue
		}
		if strings.EqualFold(derefString(service.Properties.PublicNatGatewayID), natGatewayID) {
			return derefString(service.Name)
		}
	}
	return ""
}

func byoOutboundServicesDTO(identity, natGatewayID string, dtConfig Config) ServicesDataDTO {
	dto := MapLoadBalancerAndNATGatewayUpdatesToServicesDataDTO(
		SyncServicesReturnType{},
		SyncServicesReturnType{Additions: newIgnoreCaseSetFromSlice([]string{identity})},
		dtConfig.networkResourceSubscriptionID(),
		dtConfig.ResourceGroup,
	)
	for i := range dto.Services {
		dto.Services[i].PublicNatGateway.ID = natGatewayID
	}
	return dto
}

func isClusterResourceGroup(id *arm.ResourceID, config Config) bool {
	return strings.EqualFold(id.ResourceGroupName, config.ResourceGroup) &&
		strings.EqualFold(id.SubscriptionID, config.networkResourceSubscriptionID())
}

func natGatewayServiceGatewayID(natGateway *armnetwork.NatGateway) string {
	if natGateway == nil || natGateway.Properties == nil || natGateway.Properties.ServiceGateway == nil {
		return ""
	}
	return derefString(natGateway.Properties.ServiceGateway.ID)
}

func (dt *DiffTracker) byoNATGatewayID(identity string) string {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	return dt.byoNATGateways[strings.ToLower(identity)]
}

// setBYONATGatewayID returns whether it added the identity's first cleanup record.
func (dt *DiffTracker) setBYONATGatewayID(identity, natGatewayID string) bool {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	identity = strings.ToLower(identity)
	if natGatewayID == "" {
		delete(dt.byoNATGateways, identity)
		if len(dt.pendingPodDeletions) != 0 {
			dt.triggerLocationsUpdater()
		}
		return false
	}
	fresh := dt.byoNATGateways[identity] == ""
	if dt.byoNATGateways == nil {
		dt.byoNATGateways = make(map[string]string)
	}
	dt.byoNATGateways[identity] = natGatewayID
	return fresh
}

var errNATGatewayNotOwned = errors.New("a NAT Gateway or Service Gateway service of that name in the cluster resource group is not managed by this controller")

// clusterNATGatewayState reports existence and permission to manage the identity.
// Existing gateways must be CCM-owned and unused by other services.
// Absence permits creation and cleanup of owned leftover Public IPs.
func (dt *DiffTracker) clusterNATGatewayState(ctx context.Context, identity string) (exists, canManage bool, err error) {
	natGateway, exists, err := dt.getNatGateway(ctx, dt.config.ResourceGroup, identity)
	if err != nil {
		return false, false, err
	}
	if !exists {
		return false, true, nil
	}
	if !ownsNATGateway(natGateway) {
		return true, false, nil
	}
	natGatewayID := fmt.Sprintf(consts.NatGatewayIDTemplate, dt.config.networkResourceSubscriptionID(), dt.config.ResourceGroup, identity)
	user, err := dt.otherServiceUsing(ctx, identity, natGatewayID)
	if err != nil {
		return true, false, err
	}
	return true, user == "", nil
}

// isReservedOutboundService checks reserved service identities, not referenced NAT Gateway names.
func (dt *DiffTracker) isReservedOutboundService(identity string) bool {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	return dt.isReservedServiceLocked(identity)
}

func (dt *DiffTracker) isReservedServiceLocked(identity string) bool {
	return IsReservedEgressIdentity(identity) ||
		(dt.NRPResources.ReservedOutboundServices != nil && dt.NRPResources.ReservedOutboundServices.Has(identity))
}
