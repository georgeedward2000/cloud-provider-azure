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
	"net/netip"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v12"
	"github.com/google/uuid"
	v1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
)

var errBYOEgressConfig = errors.New("BYO NAT Gateways do not accept egress configuration annotations")
var errEgressConfigSuperseded = errors.New("egress configuration changed during Azure preflight")

func eligibleEgressConfigPod(pod *v1.Pod) bool {
	if pod.DeletionTimestamp != nil || (pod.Status.Phase != v1.PodRunning && pod.Status.Phase != v1.PodPending) {
		return false
	}
	if _, err := netip.ParseAddr(pod.Status.HostIP); err != nil {
		return false
	}
	locations := PodNodeLocationsByFamily(pod)
	for _, address := range PodEgressAddresses(pod) {
		if _, err := netip.ParseAddr(address); err != nil {
			continue
		}
		if _, ok := NodeLocationForAddress(locations, address); ok {
			return true
		}
	}
	return false
}

func (dt *DiffTracker) egressVoteForPodLocked(pod *v1.Pod) (egressPodVote, error) {
	label := strings.ToLower(pod.Labels[consts.PodLabelServiceEgressGateway])
	if !IsValidEgressIdentity(label) || !eligibleEgressConfigPod(pod) {
		return egressPodVote{}, nil
	}
	serviceName := outboundServiceName(label)
	if dt.isReservedServiceLocked(serviceName) {
		return egressPodVote{}, nil
	}
	config, err := parseEgressConfig(pod.Annotations)
	return egressPodVote{UID: pod.UID, Identity: serviceName, Config: config, Invalid: err != nil}, err
}

// Check the counters against the current cache. Only the event path needs to retain the pods.
func (dt *DiffTracker) currentEgressVotersLocked(serviceName string, collectPods bool) ([]*v1.Pod, error) {
	return dt.indexedEgressVotersLocked(serviceName, collectPods, nil)
}

func (dt *DiffTracker) indexedEgressVotersLocked(serviceName string, collectPods bool, confirmed *egressConfig) ([]*v1.Pod, error) {
	group := dt.egressVotes.byIdentity[serviceName]
	if group == nil {
		return nil, nil
	}
	if dt.egressPodInformer == nil || !dt.egressPodInformer.HasSynced() {
		return nil, errors.New("egress pod informer is not synchronized")
	}
	// The informer updates its index before callbacks update the vote counters.
	objects, err := dt.egressPodInformer.GetIndexer().ByIndex(egressGatewayIndex, serviceName)
	if err != nil {
		return nil, fmt.Errorf("looking up egress pods for %q: %w", serviceName, err)
	}
	var pods []*v1.Pod
	if collectPods {
		pods = make([]*v1.Pod, 0, group.pods)
	}
	label, _, _ := serviceIdentity(serviceName)
	members := 0
	for _, object := range objects {
		pod, ok := object.(*v1.Pod)
		if !ok || pod == nil {
			return nil, fmt.Errorf("egress pod store contains %T", object)
		}
		if !strings.EqualFold(pod.Labels[consts.PodLabelServiceEgressGateway], label) {
			continue
		}
		current, _ := dt.egressVoteForPodLocked(pod)
		if current.Identity == "" {
			continue
		}
		members++
		if confirmed != nil {
			if current.Invalid || current.Config != *confirmed {
				return nil, errEgressConfigSuperseded
			}
		} else {
			key := pod.Namespace + "/" + pod.Name
			if recorded, ok := dt.egressVotes.byPod[key]; !ok || recorded != current {
				return nil, fmt.Errorf("waiting for the current egress vote of pod %s", key)
			}
		}
		if collectPods {
			pods = append(pods, pod)
		}
	}
	if confirmed == nil && members != group.pods {
		return nil, fmt.Errorf("waiting for current egress membership of %q", serviceName)
	}
	return pods, nil
}

func (dt *DiffTracker) observeEgressConfigPod(event *v1.Pod, resync bool) {
	key := event.Namespace + "/" + event.Name
	var reportedPod *v1.Pod
	var noticeErr error
	noticeReason := consts.ServiceEgressGatewayReasonInvalidConfig
	dt.mu.Lock()
	defer func() {
		dt.mu.Unlock()
		if noticeErr != nil {
			dt.recordEvent(reportedPod, v1.EventTypeWarning, noticeReason, noticeErr.Error())
		}
	}()
	if dt.egressPodInformer == nil {
		dt.logger.Error(errors.New("egress pod informer is not set"), "Could not record egress vote", "pod", key)
		return
	}
	object, exists, err := dt.egressPodInformer.GetStore().GetByKey(key)
	if err != nil {
		dt.logger.Error(err, "Could not read current pod for egress vote", "pod", key)
		return
	}
	old := dt.egressVotes.byPod[key]
	vote := egressPodVote{}
	if exists {
		pod, ok := object.(*v1.Pod)
		if !ok || pod == nil {
			dt.logger.Error(fmt.Errorf("unexpected cached object %T", object), "Could not record egress vote", "pod", key)
			return
		}
		vote, noticeErr = dt.egressVoteForPodLocked(pod)
		if vote.Identity != "" {
			reportedPod = pod
			// Cleanup retains the old binding. Revival or creation rechecks the selected gateway.
			op := dt.pendingServiceOps[vote.Identity]
			deleting := op != nil && (op.State == StateDeletionPending || op.State == StateDeletionInProgress)
			if !deleting && dt.byoNATGateways[vote.Identity] != "" {
				for key := range pod.Annotations {
					if isEgressConfigAnnotation(key) {
						noticeErr = errBYOEgressConfig
						break
					}
				}
			}
		}
	}
	identities := [2]string{old.Identity, vote.Identity}
	var before [2]egressConfig
	var beforeErr [2]error
	for i, identity := range identities {
		before[i], beforeErr[i] = dt.egressVotes.agreed(identity)
	}
	// The cache can outpace replacement callbacks. An absent key withdraws any recorded UID.
	_, changed := dt.egressVotes.set(key, vote)
	for i, identity := range identities {
		if identity == "" || (i == 1 && identity == identities[0]) {
			continue
		}
		after, afterErr := dt.egressVotes.agreed(identity)
		if resync || (changed && (before[i] != after || !errors.Is(afterErr, beforeErr[i]))) {
			dt.queueEgressConfigLocked(identity)
			continue
		}
		// A valid newcomer can join a blocked group without changing its decision.
		joined := identity == vote.Identity && (old.Identity != identity || old.UID != vote.UID)
		if !joined || vote.Invalid || !dt.egressVotesReady || dt.byoNATGateways[identity] != "" {
			continue
		}
		invalid := errors.Is(afterErr, errInvalidEgressVotes)
		if !invalid && !errors.Is(afterErr, errEgressConfigConflict) {
			continue
		}
		if op := dt.pendingServiceOps[identity]; op != nil && op.EgressConfigDirty {
			continue
		}
		if !dt.hasBlockingVoterLocked(vote, invalid) {
			dt.queueEgressConfigLocked(identity)
			continue
		}
		if !invalid {
			noticeReason = consts.ServiceEgressGatewayReasonConfigConflict
		}
		noticeErr = afterErr
	}
}

// One current invalid or disagreeing peer suffices. Leave full cache checks to the worker.
func (dt *DiffTracker) hasBlockingVoterLocked(vote egressPodVote, invalid bool) bool {
	store := dt.egressPodInformer.GetStore()
	for key, other := range dt.egressVotes.byPod {
		if other.Identity != vote.Identity || other.Invalid != invalid || (!invalid && other.Config == vote.Config) {
			continue
		}
		obj, exists, err := store.GetByKey(key)
		if err != nil || !exists {
			continue
		}
		pod, ok := obj.(*v1.Pod)
		if !ok || pod == nil {
			continue
		}
		if current, _ := dt.egressVoteForPodLocked(pod); current == other {
			return true
		}
	}
	return false
}

func (dt *DiffTracker) queueEgressConfig(serviceName string) {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	dt.queueEgressConfigLocked(serviceName)
}

func (dt *DiffTracker) queueEgressConfigLocked(serviceName string) {
	label, kind, ok := serviceIdentity(serviceName)
	if !ok || kind != Outbound || !IsValidEgressIdentity(label) || dt.isReservedServiceLocked(serviceName) ||
		dt.egressPodInformer == nil || !dt.egressPodInformer.HasSynced() || !dt.egressVotesReady ||
		atomic.LoadInt32(&dt.isInitializing) != 0 {
		return
	}
	op := dt.pendingServiceOps[serviceName]
	if op == nil {
		if dt.NRPResources.NATGateways == nil || !dt.NRPResources.NATGateways.Has(serviceName) {
			return
		}
		now := time.Now()
		op = &ServiceOperationState{
			ServiceName: serviceName,
			Config: NewOutboundServiceConfig(serviceName, &OutboundConfig{
				IPFamilies: dt.outboundIPFamiliesLocked(),
			}),
			State: StateCreated, CreatedAt: now, LastAttempt: now.Format(time.RFC3339),
			CorrelationID: uuid.NewString(),
		}
		dt.pendingServiceOps[serviceName] = op
	}
	if op.Config.IsInbound || op.IsOrphan {
		return
	}
	switch op.State {
	case StateNotStarted, StateCreationInProgress:
		op.EgressConfigDirty = true
	case StateCreated:
		op.EgressConfigDirty = true
		op.CreatedAt = time.Now()
		op.State = StateUpdateInProgress
		resetRetryStateLocked(op)
		dt.triggerServiceUpdater()
	case StateUpdateInProgress:
		op.EgressConfigDirty = true
		dt.triggerServiceUpdater()
	}
}

func (dt *DiffTracker) reconcileEgressConfig(ctx context.Context, serviceName string) (err error) {
	changed := false
	defer func() {
		if err == nil && !changed {
			recordOutboundServiceUpdateSkipped()
		}
	}()
	dt.mu.Lock()
	// Replacement pods can vote while the previous gateway is being deleted.
	op := dt.pendingServiceOps[serviceName]
	if op == nil || op.State != StateUpdateInProgress {
		dt.mu.Unlock()
		return nil
	}
	if !dt.egressVotesReady {
		dt.mu.Unlock()
		return errors.New("egress votes have not completed initial synchronization")
	}
	config, voteErr := dt.egressVotes.agreed(serviceName)
	pods, err := dt.currentEgressVotersLocked(serviceName, true)
	// A join before this snapshot is covered by the group notification, even after dispatch.
	if err == nil {
		op.EgressConfigDirty = false
	}
	dt.mu.Unlock()
	if err != nil || len(pods) == 0 {
		return err
	}
	if dt.byoNATGatewayID(serviceName) != "" {
		for _, pod := range pods {
			for key := range pod.Annotations {
				if isEgressConfigAnnotation(key) {
					dt.recordEvent(pod, v1.EventTypeWarning, consts.ServiceEgressGatewayReasonInvalidConfig,
						errBYOEgressConfig.Error())
					break
				}
			}
		}
		return nil
	}
	if voteErr != nil {
		reason := consts.ServiceEgressGatewayReasonInvalidConfig
		if errors.Is(voteErr, errEgressConfigConflict) {
			reason = consts.ServiceEgressGatewayReasonConfigConflict
		} else if !errors.Is(voteErr, errInvalidEgressVotes) {
			return voteErr
		}
		for _, pod := range pods {
			dt.recordEvent(pod, v1.EventTypeWarning, reason, voteErr.Error())
		}
		return nil
	}
	minutes := config.IdleTimeoutMinutes
	changed, pods, err = dt.updateEgressConfig(ctx, serviceName, config)
	if errors.Is(err, errEgressConfigSuperseded) {
		// The informer store may have advanced before its callback marked the operation dirty.
		dt.queueEgressConfig(serviceName)
		return nil
	}
	if err != nil {
		pods, _ = dt.egressVotersForConfig(serviceName, config, true)
		for _, pod := range pods {
			dt.recordEvent(pod, v1.EventTypeWarning, consts.ServiceEgressGatewayReasonConfigRetrying, err.Error())
		}
		return err
	}
	if changed {
		pods = dt.confirmedEgressVoters(serviceName, config)
	}
	label, _, _ := serviceIdentity(serviceName)
	for _, pod := range pods {
		if _, configured := pod.Annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout]; changed || configured {
			dt.recordEvent(pod, v1.EventTypeNormal, consts.ServiceEgressGatewayReasonConfigApplied,
				fmt.Sprintf("Egress identity %q has idle timeout %d minutes", label, minutes))
		}
	}
	return nil
}

// Unlike creation or cleanup, a timeout update requires a current, exclusive registration.
func (dt *DiffTracker) validateEgressRegistration(ctx context.Context, serviceName, natGatewayID string) error {
	services, err := dt.networkClientFactory.GetServiceGatewayClient().GetServices(ctx, dt.config.ResourceGroup, dt.config.ServiceGatewayResourceName)
	if err != nil {
		return fmt.Errorf("getting Service Gateway services: %w", err)
	}
	found := false
	for _, service := range services {
		if service == nil || service.Properties == nil || derefString(service.Name) == "" {
			return fmt.Errorf("cannot verify exclusive use of NAT Gateway %q: incomplete Service Gateway registration", natGatewayID)
		}
		props := service.Properties
		usesGateway := strings.EqualFold(derefString(props.PublicNatGatewayID), natGatewayID)
		if !strings.EqualFold(*service.Name, serviceName) {
			if usesGateway {
				return fmt.Errorf("NAT Gateway %q is also used by service %q", natGatewayID, *service.Name)
			}
			continue
		}
		if found {
			return fmt.Errorf("duplicate Service Gateway registration for %q", serviceName)
		}
		if !strings.EqualFold(string(ptr.Deref(props.ServiceType, "")), string(armnetwork.ServiceTypeOutbound)) || ptr.Deref(props.IsDefault, false) {
			return fmt.Errorf("service %q is not a non-default outbound service", serviceName)
		}
		if !usesGateway {
			return fmt.Errorf("service %q is not registered to NAT Gateway %q", serviceName, natGatewayID)
		}
		found = true
	}
	if !found {
		return fmt.Errorf("missing Service Gateway registration for %q", serviceName)
	}
	return nil
}

func (dt *DiffTracker) egressConfigCurrentLocked(serviceName string, requested egressConfig) bool {
	op := dt.pendingServiceOps[serviceName]
	if op == nil || op.State != StateUpdateInProgress || !dt.egressVotesReady || dt.byoNATGateways[serviceName] != "" {
		return false
	}
	current, err := dt.egressVotes.agreed(serviceName)
	return err == nil && current == requested
}

func (dt *DiffTracker) egressVotersForConfig(serviceName string, requested egressConfig, collectPods bool) ([]*v1.Pod, bool) {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if !dt.egressConfigCurrentLocked(serviceName, requested) {
		return nil, false
	}
	pods, err := dt.currentEgressVotersLocked(serviceName, collectPods)
	return pods, err == nil
}

// Only after a confirmed PUT can agreeing cache members be notified ahead of their callbacks.
func (dt *DiffTracker) confirmedEgressVoters(serviceName string, confirmed egressConfig) []*v1.Pod {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if !dt.egressConfigCurrentLocked(serviceName, confirmed) {
		return nil
	}
	pods, err := dt.indexedEgressVotersLocked(serviceName, true, &confirmed)
	if err != nil {
		return nil
	}
	return pods
}

func (dt *DiffTracker) updateEgressConfig(ctx context.Context, serviceName string, config egressConfig) (bool, []*v1.Pod, error) {
	label, kind, ok := serviceIdentity(serviceName)
	if !ok || kind != Outbound || !IsValidEgressIdentity(label) || dt.isReservedOutboundService(serviceName) ||
		dt.byoNATGatewayID(serviceName) != "" {
		return false, nil, fmt.Errorf("service %q cannot configure a managed NAT Gateway", serviceName)
	}
	minutes := config.IdleTimeoutMinutes
	if minutes < consts.ServiceEgressGatewayIdleTimeoutMinMinutes || minutes > consts.ServiceEgressGatewayIdleTimeoutMaxMinutes {
		return false, nil, fmt.Errorf("egress idle timeout %d is out of range", minutes)
	}
	id := fmt.Sprintf(consts.NatGatewayIDTemplate, dt.config.networkResourceSubscriptionID(), dt.config.ResourceGroup, serviceName)
	gateway, exists, err := dt.getNatGatewayByID(ctx, id)
	if err != nil {
		return false, nil, err
	}
	if !exists || gateway == nil || gateway.Properties == nil {
		return false, nil, fmt.Errorf("managed NAT Gateway %q is missing or unreadable", serviceName)
	}
	if !strings.EqualFold(derefString(gateway.ID), id) || !strings.EqualFold(derefString(gateway.Name), serviceName) {
		return false, nil, fmt.Errorf("NAT Gateway read for %q returned a different resource", id)
	}
	if !ownsNATGateway(gateway) {
		return false, nil, fmt.Errorf("NAT Gateway %q is not marked as CCM-managed", id)
	}
	state := ptr.Deref(gateway.Properties.ProvisioningState, "")
	if state != armnetwork.ProvisioningStateSucceeded && state != armnetwork.ProvisioningStateFailed {
		return false, nil, fmt.Errorf("cannot update NAT Gateway %q in provisioning state %q", id, state)
	}
	serviceGatewayID := dt.config.ServiceGatewayResourceID()
	if !strings.EqualFold(natGatewayServiceGatewayID(gateway), serviceGatewayID) {
		return false, nil, fmt.Errorf("NAT Gateway %q is not linked to this Service Gateway", id)
	}
	if err := dt.validateEgressRegistration(ctx, serviceName, id); err != nil {
		return false, nil, err
	}
	// A failed PUT can expose the requested timeout without completing provisioning.
	matches := state == armnetwork.ProvisioningStateSucceeded &&
		ptr.Deref(gateway.Properties.IdleTimeoutInMinutes, consts.ServiceEgressGatewayIdleTimeoutDefaultMinutes) == minutes
	pods, current := dt.egressVotersForConfig(serviceName, config, matches)
	if !current {
		return false, nil, errEgressConfigSuperseded
	}
	if matches {
		return false, pods, nil
	}
	writeContext, err := withNATGatewayETag(ctx, fmt.Sprintf("managed NAT Gateway %q", serviceName), gateway.Etag)
	if err != nil {
		return false, nil, err
	}
	desired, properties := *gateway, *gateway.Properties
	properties.ProvisioningState = nil
	properties.IdleTimeoutInMinutes = ptr.To(minutes)
	desired.Properties = &properties
	updated, err := dt.networkClientFactory.GetNatGatewayClient().CreateOrUpdate(writeContext, dt.config.ResourceGroup, serviceName, desired)
	if err != nil {
		return false, nil, fmt.Errorf("updating idle timeout on NAT Gateway %q: %w", id, err)
	}
	if updated == nil || updated.Properties == nil || !strings.EqualFold(derefString(updated.ID), id) ||
		!strings.EqualFold(derefString(updated.Name), serviceName) {
		return false, nil, fmt.Errorf("updating NAT Gateway %q returned an incomplete or mismatched resource", id)
	}
	if ptr.Deref(updated.Properties.ProvisioningState, "") != armnetwork.ProvisioningStateSucceeded ||
		ptr.Deref(updated.Properties.IdleTimeoutInMinutes, 0) != minutes {
		return false, nil, fmt.Errorf("NAT Gateway %q did not confirm successful provisioning with idle timeout %d minutes", id, minutes)
	}
	if !ownsNATGateway(updated) {
		return false, nil, fmt.Errorf("updated NAT Gateway %q is not marked as CCM-managed", id)
	}
	if !strings.EqualFold(natGatewayServiceGatewayID(updated), serviceGatewayID) {
		return false, nil, fmt.Errorf("updated NAT Gateway %q is not linked to this Service Gateway", id)
	}
	return true, nil, nil
}
