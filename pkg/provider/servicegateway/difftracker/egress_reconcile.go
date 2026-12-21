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
var errWaitForEgressVotes = errors.New("waiting for a valid unanimous egress configuration")
var errWaitForEgressSelector = errors.New("waiting for the current egress gateway selector")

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
	ipv6 := dt.clusterHasIPv6.Load()
	if op := dt.pendingServiceOps[serviceName]; op != nil && op.Config.OutboundConfig != nil && op.State != StateDeletionInProgress {
		// Defer family-specific rejection until the worker has recovered this NAT's families.
		ipv6 = op.egressFamiliesPending || outboundWantsIPv6(op.Config.OutboundConfig)
	} else if op == nil && !ipv6 {
		ipv6 = dt.clusterProvidesIPv6Locked()
	}
	config, err := parseEgressConfig(pod.Annotations, ipv6)
	return egressPodVote{UID: pod.UID, Identity: serviceName, Config: config, Invalid: err != nil}, err
}

// Check the counters against the current cache. Only event delivery needs the full list.
func (dt *DiffTracker) currentEgressVotersLocked(serviceName string, collectPods bool) ([]*v1.Pod, error) {
	pods, _, err := dt.indexedEgressVotersLocked(serviceName, collectPods, nil)
	return pods, err
}

func (dt *DiffTracker) indexedEgressVotersLocked(serviceName string, collectPods bool, confirmed *egressConfig) ([]*v1.Pod, *v1.Pod, error) {
	group := dt.egressVotes.byIdentity[serviceName]
	if group == nil {
		return nil, nil, nil
	}
	if dt.egressPodInformer == nil || !dt.egressPodInformer.HasSynced() {
		return nil, nil, errors.New("egress pod informer is not synchronized")
	}
	// The informer updates its index before callbacks update the vote counters.
	objects, err := dt.egressPodInformer.GetIndexer().ByIndex(egressGatewayIndex, serviceName)
	if err != nil {
		return nil, nil, fmt.Errorf("looking up egress pods for %q: %w", serviceName, err)
	}
	var pods []*v1.Pod
	var member *v1.Pod
	if collectPods {
		pods = make([]*v1.Pod, 0, group.pods)
	}
	label, _, _ := serviceIdentity(serviceName)
	members := 0
	for _, object := range objects {
		pod, ok := object.(*v1.Pod)
		if !ok || pod == nil {
			return nil, nil, fmt.Errorf("egress pod store contains %T", object)
		}
		if !strings.EqualFold(pod.Labels[consts.PodLabelServiceEgressGateway], label) {
			continue
		}
		current, _ := dt.egressVoteForPodLocked(pod)
		if current.Identity == "" {
			continue
		}
		member = pod
		members++
		if confirmed != nil {
			if current.Invalid || current.Config != *confirmed {
				return nil, nil, errEgressConfigSuperseded
			}
		} else {
			key := pod.Namespace + "/" + pod.Name
			if recorded, ok := dt.egressVotes.byPod[key]; !ok || recorded != current {
				return nil, nil, fmt.Errorf("waiting for the current egress vote of pod %s", key)
			}
		}
		if collectPods {
			pods = append(pods, pod)
		}
	}
	if confirmed == nil && members != group.pods {
		return nil, nil, fmt.Errorf("waiting for current egress membership of %q", serviceName)
	}
	return pods, member, nil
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
			if !deleting && dt.byoNATGateways[vote.Identity] != "" && hasEgressConfig(pod.Annotations) {
				noticeErr = errBYOEgressConfig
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
		if op := dt.pendingServiceOps[identity]; op != nil && (op.EgressConfigDirty || op.registrationPending) {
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

func newEgressOperation(name string, families []string, state ResourceState) *ServiceOperationState {
	now := time.Now()
	return &ServiceOperationState{
		ServiceName: name, Config: NewOutboundServiceConfig(name, &OutboundConfig{IPFamilies: families}),
		State: state, CreatedAt: now, LastAttempt: now.Format(time.RFC3339), CorrelationID: uuid.NewString(),
	}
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
		op = newEgressOperation(serviceName, dt.outboundIPFamiliesLocked(), StateCreated)
		dt.pendingServiceOps[serviceName] = op
	}
	if op.Config.IsInbound || op.IsOrphan {
		return
	}
	atomic.AddUint32(&op.egressRevision, 1)
	switch op.State {
	case StateNotStarted, StateCreationInProgress:
		op.EgressConfigDirty = true
		if op.State == StateNotStarted && (op.waitForEgressVotes || op.waitForEgressSelector) {
			op.waitForEgressVotes = false
			if op.waitForEgressSelector {
				op.NextRetryAt = time.Time{}
			}
			dt.triggerServiceUpdater()
		}
		op.waitForEgressSelector = false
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
	if err := dt.resolveEgressFamilies(ctx, serviceName, StateUpdateInProgress, nil); err != nil {
		return err
	}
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
	cleanup := op.egressIPs.except(config.slots()) != (egressIPSlots{})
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
			if hasEgressConfig(pod.Annotations) {
				dt.recordEvent(pod, v1.EventTypeWarning, consts.ServiceEgressGatewayReasonInvalidConfig, errBYOEgressConfig.Error())
			}
		}
		return nil
	}
	if voteErr != nil {
		return dt.reportBlockedEgress(pods, voteErr)
	}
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
		if changed || cleanup || hasEgressConfig(pod.Annotations) {
			dt.recordEvent(pod, v1.EventTypeNormal, consts.ServiceEgressGatewayReasonConfigApplied,
				fmt.Sprintf("Egress identity %q has idle timeout %d minutes, %d IPv4 and %d IPv6 public IPs", label, config.IdleTimeoutMinutes, config.IPv4Count, config.IPv6Count))
		}
	}
	return nil
}

func (dt *DiffTracker) reportBlockedEgress(pods []*v1.Pod, voteErr error) error {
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

// A missing binding is allowed only while finishing the first registration.
func (dt *DiffTracker) egressRegistrationExists(ctx context.Context, serviceName, natGatewayID string) (bool, error) {
	services, err := dt.networkClientFactory.GetServiceGatewayClient().GetServices(ctx, dt.config.ResourceGroup, dt.config.ServiceGatewayResourceName)
	if err != nil {
		return false, fmt.Errorf("getting Service Gateway services: %w", err)
	}
	found := false
	for _, service := range services {
		if service == nil || service.Properties == nil || derefString(service.Name) == "" {
			return false, fmt.Errorf("cannot verify exclusive use of NAT Gateway %q: incomplete Service Gateway registration", natGatewayID)
		}
		props := service.Properties
		usesGateway := strings.EqualFold(derefString(props.PublicNatGatewayID), natGatewayID)
		if !strings.EqualFold(*service.Name, serviceName) {
			if usesGateway {
				return false, fmt.Errorf("NAT Gateway %q is also used by service %q: %w", natGatewayID, *service.Name, errNATGatewayNotOwned)
			}
			continue
		}
		if found {
			return false, fmt.Errorf("duplicate Service Gateway registration for %q", serviceName)
		}
		if !strings.EqualFold(string(ptr.Deref(props.ServiceType, "")), string(armnetwork.ServiceTypeOutbound)) || ptr.Deref(props.IsDefault, false) {
			return false, fmt.Errorf("service %q is not a non-default outbound service", serviceName)
		}
		if !usesGateway {
			return false, fmt.Errorf("service %q is not registered to NAT Gateway %q", serviceName, natGatewayID)
		}
		found = true
	}
	return found, nil
}

func (dt *DiffTracker) egressConfigCurrentLocked(serviceName string, requested egressConfig) bool {
	op := dt.pendingServiceOps[serviceName]
	if op == nil || op.State != StateUpdateInProgress || op.IsOrphan || op.Config.IsInbound ||
		!dt.egressVotesReady || dt.byoNATGateways[serviceName] != "" || dt.isReservedServiceLocked(serviceName) {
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
	pods, _, err := dt.indexedEgressVotersLocked(serviceName, true, &confirmed)
	if err != nil {
		return nil
	}
	return pods
}

type egressRequest struct {
	name     string
	config   egressConfig
	creating bool
	startup  bool
	member   *v1.Pod
	creation *ServiceOperationState
}

// Only recovery with an incomplete startup listing needs this read. Do not treat
// the current node snapshot as the original family choice of a registered NAT.
func (dt *DiffTracker) resolveEgressFamilies(ctx context.Context, name string, state ResourceState, member *v1.Pod) error {
	dt.mu.Lock()
	op := dt.pendingServiceOps[name]
	pending := op != nil && op.State == state && op.egressFamiliesPending && dt.egressVotesReady &&
		dt.byoNATGateways[name] == "" && dt.egressVotes.byIdentity[name] != nil
	if pending && member != nil && !dt.managedMemberCurrentLocked(egressRequest{name: name, member: member}) {
		dt.mu.Unlock()
		return errWaitForEgressSelector
	}
	dt.mu.Unlock()
	if !pending {
		return nil
	}
	req := egressRequest{name: name, creating: state == StateCreationInProgress, config: baseEgressConfig(false)}
	nat, _, err := dt.readManagedNAT(ctx, req)
	if err != nil {
		return err
	}
	ipv6 := dt.clusterHasIPv6.Load()
	if nat != nil && nat.Properties.ServiceGateway != nil {
		props := nat.Properties
		if len(props.PublicIPAddresses) == 0 {
			return fmt.Errorf("cannot determine address families of NAT Gateway %q", name)
		}
		ipv6 = len(props.PublicIPAddressesV6)+len(props.PublicIPPrefixesV6) != 0
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if dt.pendingServiceOps[name] != op || op.State != state || dt.byoNATGateways[name] != "" {
		return nil
	}
	pods, err := dt.currentEgressVotersLocked(name, true)
	if err != nil {
		return err
	}
	op.Config.OutboundConfig = &OutboundConfig{IPFamilies: egressFamilies(ipv6)}
	op.egressFamiliesPending = false
	for _, pod := range pods {
		vote, _ := dt.egressVoteForPodLocked(pod)
		dt.egressVotes.set(pod.Namespace+"/"+pod.Name, vote)
	}
	return nil
}

func (dt *DiffTracker) managedCreationRequest(name string, config *OutboundConfig, member *v1.Pod) (egressRequest, error) {
	req := egressRequest{name: name, member: member, creating: true}
	dt.mu.Lock()
	op := dt.pendingServiceOps[name]
	if op == nil || op.State != StateCreationInProgress || op.IsOrphan || op.Config.IsInbound {
		dt.mu.Unlock()
		return req, errEgressConfigSuperseded
	}
	req.creation = op
	op.EgressConfigDirty = false
	if !dt.egressVotesReady {
		req.startup = atomic.LoadInt32(&dt.isInitializing) != 0 && dt.egressPodInformer == nil && !op.waitForEgressVotes
		dt.mu.Unlock()
		if !req.startup || (member != nil && hasEgressConfig(member.Annotations)) {
			return req, errWaitForEgressVotes
		}
		req.config = baseEgressConfig(outboundWantsIPv6(config))
		return req, nil
	}
	cfg, voteErr := dt.egressVotes.agreed(name)
	pods, err := dt.currentEgressVotersLocked(name, true)
	pending := op.registrationPending
	if err == nil && len(pods) != 0 && !dt.managedMemberCurrentLocked(req) {
		err = errWaitForEgressSelector
	}
	dt.mu.Unlock()
	if err != nil {
		return req, err
	}
	if len(pods) == 0 {
		return req, errWaitForEgressVotes
	}
	if voteErr != nil {
		if pending {
			return req, voteErr
		}
		if err := dt.reportBlockedEgress(pods, voteErr); err != nil {
			return req, err
		}
		return req, errWaitForEgressVotes
	}
	req.config = cfg
	return req, nil
}

func (s *ServiceUpdater) createManagedEgress(ctx context.Context, name string, config *OutboundConfig, member *v1.Pod) (err error) {
	dt := s.diffTracker
	if err := dt.resolveEgressFamilies(ctx, name, StateCreationInProgress, member); err != nil {
		return err
	}
	req, err := dt.managedCreationRequest(name, config, member)
	blocked := errors.Is(err, errEgressConfigConflict) || errors.Is(err, errInvalidEgressVotes)
	if blocked {
		// Only read back a possibly successful registration. No vote authorizes a write.
		req.config = baseEgressConfig(false)
	} else if err != nil {
		return err
	}
	defer func() {
		if blocked || err == nil || errors.Is(err, errWaitForEgressVotes) || errors.Is(err, errEgressConfigSuperseded) {
			return
		}
		if isEgressRejected(err) {
			dt.recordEgressEvent(member, v1.EventTypeWarning, egressNATGatewayRejectedReason,
				fmt.Sprintf("Egress identity %q cannot be used: %v.", name, err))
		}
		if !req.startup && dt.egressRequestCurrent(req) {
			dt.mu.Lock()
			pods, _ := dt.currentEgressVotersLocked(name, true)
			dt.mu.Unlock()
			for _, pod := range pods {
				dt.recordEvent(pod, v1.EventTypeWarning, consts.ServiceEgressGatewayReasonConfigRetrying, err.Error())
			}
		}
	}()
	live, registered, err := dt.readManagedNAT(ctx, req)
	if err != nil {
		if errors.Is(err, errNATGatewayNotOwned) {
			return egressRejectedError{errNATGatewayNotOwned}
		}
		return err
	}
	if blocked {
		return dt.finishRegistrationReadback(req, registered)
	}
	if registered {
		// An earlier registration succeeded but its response was lost.
		return nil
	}
	dt.mu.Lock()
	req.creation.registrationPending = false
	dt.mu.Unlock()
	if live != nil && req.startup {
		return errWaitForEgressVotes
	}
	if _, _, err := dt.applyManagedNAT(ctx, req, live); err != nil {
		return err
	}
	id := fmt.Sprintf(consts.NatGatewayIDTemplate, dt.config.networkResourceSubscriptionID(), dt.config.ResourceGroup, name)
	registered, err = dt.egressRegistrationExists(ctx, name, id)
	if err != nil || registered {
		return err
	}
	registration := managedEgressServicesDTO(name, dt.config)
	if !dt.authorizeEgressWrite(req, egressIPSlots{}) {
		return errEgressConfigSuperseded
	}
	err = dt.updateNRPSGWServices(ctx, dt.config.ServiceGatewayResourceName, registration)
	if err != nil {
		dt.mu.Lock()
		req.creation.registrationPending = true
		dt.mu.Unlock()
	}
	return err
}

func (dt *DiffTracker) finishRegistrationReadback(req egressRequest, registered bool) error {
	dt.mu.Lock()
	if !dt.managedCreationCurrentLocked(req) || !dt.egressVotesReady || req.creation.EgressConfigDirty {
		dt.mu.Unlock()
		return errEgressConfigSuperseded
	}
	pods, err := dt.currentEgressVotersLocked(req.name, true)
	_, voteErr := dt.egressVotes.agreed(req.name)
	if err == nil && !dt.managedMemberCurrentLocked(req) {
		err = fmt.Errorf("waiting for current egress member of %q", req.name)
	}
	if err == nil && !registered {
		req.creation.registrationPending = false
	}
	dt.mu.Unlock()
	if err != nil {
		return err
	}
	if len(pods) == 0 {
		return errWaitForEgressVotes
	}
	if registered {
		return nil
	}
	if err := dt.reportBlockedEgress(pods, voteErr); err != nil {
		return err
	}
	return errWaitForEgressVotes
}

func (dt *DiffTracker) managedCreationCurrentLocked(req egressRequest) bool {
	op := dt.pendingServiceOps[req.name]
	return op != nil && op == req.creation && op.State == StateCreationInProgress && !op.IsOrphan && !op.Config.IsInbound &&
		!dt.isReservedServiceLocked(req.name) && dt.byoNATGateways[req.name] == ""
}

func (dt *DiffTracker) egressRequestCurrent(req egressRequest) bool {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	_, current := dt.egressRequestCurrentLocked(req)
	return current
}

func (dt *DiffTracker) authorizeEgressWrite(req egressRequest, slots egressIPSlots) bool {
	// ServiceUpdater serializes writes per gateway. Revalidate once if the
	// index changes before the vote callback can take mu.
	var op *ServiceOperationState
	var revision uint32
	for attempt := range 2 {
		dt.mu.Lock()
		if attempt == 0 {
			op = dt.pendingServiceOps[req.name]
			if op == nil {
				dt.mu.Unlock()
				return false
			}
			revision = atomic.LoadUint32(&op.egressRevision)
		} else if dt.pendingServiceOps[req.name] != op || atomic.LoadUint32(&op.egressRevision) != revision {
			dt.mu.Unlock()
			return false
		}
		dt.egressWriteChecks.Store(req.name, struct{}{})
		member, current := dt.egressRequestCurrentLocked(req)
		informer := dt.egressPodInformer
		_, unchanged := dt.egressWriteChecks.Load(req.name)
		if current && unchanged {
			op.egressIPs.add(slots)
		}
		dt.mu.Unlock()

		var sameRevision bool
		finish := egressWriteCheck(func() string {
			_, unchanged = dt.egressWriteChecks.LoadAndDelete(req.name)
			sameRevision = atomic.LoadUint32(&op.egressRevision) == revision
			return req.name
		})
		// A relist that drops the whole gateway never indexes a pod for it.
		// Sample the marker and revision in the same lookup as membership.
		if current && unchanged && member != nil {
			pods, err := informer.GetIndexer().Index(egressGatewayIndex, finish)
			if err != nil {
				dt.egressWriteChecks.Delete(req.name)
				return false
			}
			current = len(pods) != 0
		} else {
			finish()
		}
		if !sameRevision {
			return false
		}
		if unchanged {
			return current
		}
	}
	return false
}

func (dt *DiffTracker) egressRequestCurrentLocked(req egressRequest) (*v1.Pod, bool) {
	if req.creating {
		if !dt.managedCreationCurrentLocked(req) {
			return nil, false
		}
		if req.startup {
			return nil, atomic.LoadInt32(&dt.isInitializing) != 0 && dt.egressPodInformer == nil &&
				!dt.egressVotesReady && !req.creation.waitForEgressVotes
		}
		cfg, err := dt.egressVotes.agreed(req.name)
		if !dt.egressVotesReady || err != nil || cfg != req.config {
			return nil, false
		}
	} else if !dt.egressConfigCurrentLocked(req.name, req.config) {
		return nil, false
	}
	_, member, err := dt.indexedEgressVotersLocked(req.name, false, nil)
	return member, err == nil && member != nil && (!req.creating || dt.managedMemberCurrentLocked(req))
}

func (dt *DiffTracker) managedMemberCurrentLocked(req egressRequest) bool {
	if req.member == nil {
		return true
	}
	key := req.member.Namespace + "/" + req.member.Name
	obj, found, err := dt.egressPodInformer.GetStore().GetByKey(key)
	pod, ok := obj.(*v1.Pod)
	if err != nil || !found || !ok || pod == nil {
		return false
	}
	if _, byo := pod.Annotations[consts.PodAnnotationServiceEgressGatewayResourceGroup]; byo {
		return false
	}
	// The live GET, informer store and vote callback can each see a different pod revision.
	live, _ := dt.egressVoteForPodLocked(req.member)
	cached, _ := dt.egressVoteForPodLocked(pod)
	return live.Identity == req.name && live == cached && live == dt.egressVotes.byPod[key]
}

func (dt *DiffTracker) validateManagedNAT(nat *armnetwork.NatGateway, name, id string, allowFailed, allowUnlinked bool) error {
	if nat == nil || nat.Properties == nil || !strings.EqualFold(derefString(nat.ID), id) || !strings.EqualFold(derefString(nat.Name), name) {
		return fmt.Errorf("incomplete or mismatched managed NAT Gateway %q", id)
	}
	if !ownsNATGateway(nat) {
		return fmt.Errorf("NAT Gateway %q is not marked as CCM-managed", id)
	}
	if (!allowUnlinked || nat.Properties.ServiceGateway != nil) && !strings.EqualFold(natGatewayServiceGatewayID(nat), dt.config.ServiceGatewayResourceID()) {
		return fmt.Errorf("NAT Gateway %q is not linked to this Service Gateway", id)
	}
	state := ptr.Deref(nat.Properties.ProvisioningState, "")
	if state != armnetwork.ProvisioningStateSucceeded && (!allowFailed || state != armnetwork.ProvisioningStateFailed) {
		return fmt.Errorf("cannot reconcile NAT Gateway %q in provisioning state %q", id, state)
	}
	return nil
}

func (dt *DiffTracker) updateEgressConfig(ctx context.Context, serviceName string, config egressConfig) (bool, []*v1.Pod, error) {
	req := egressRequest{name: serviceName, config: config}
	gateway, _, err := dt.readManagedNAT(ctx, req)
	if err != nil {
		return false, nil, err
	}
	changed, pods, err := dt.applyManagedNAT(ctx, req, gateway)
	if err != nil {
		return false, nil, err
	}
	extra := dt.egressIPCandidates(serviceName).except(config.slots())
	if extra != (egressIPSlots{}) {
		if err := dt.cleanupEgressIPs(ctx, serviceName, extra, &req); err != nil {
			return changed, nil, err
		}
		if !changed {
			var current bool
			pods, current = dt.egressVotersForConfig(serviceName, config, true)
			if !current {
				return false, nil, errEgressConfigSuperseded
			}
		}
	}
	return changed, pods, nil
}

func (dt *DiffTracker) readManagedNAT(ctx context.Context, req egressRequest) (*armnetwork.NatGateway, bool, error) {
	name := req.name
	label, kind, ok := serviceIdentity(name)
	if !ok || kind != Outbound || !IsValidEgressIdentity(label) || dt.isReservedOutboundService(name) || dt.byoNATGatewayID(name) != "" {
		return nil, false, fmt.Errorf("service %q cannot configure a managed NAT Gateway", name)
	}
	cfg := req.config
	if cfg.IdleTimeoutMinutes < consts.ServiceEgressGatewayIdleTimeoutMinMinutes ||
		cfg.IdleTimeoutMinutes > consts.ServiceEgressGatewayIdleTimeoutMaxMinutes ||
		cfg.IPv4Count < 1 || cfg.IPv4Count > consts.ServiceEgressGatewayPublicIPCountMax ||
		cfg.IPv6Count < 0 || cfg.IPv6Count > consts.ServiceEgressGatewayPublicIPCountMax {
		return nil, false, fmt.Errorf("invalid managed NAT configuration for %q", name)
	}
	id := fmt.Sprintf(consts.NatGatewayIDTemplate, dt.config.networkResourceSubscriptionID(), dt.config.ResourceGroup, name)
	nat, exists, err := dt.getNatGatewayByID(ctx, id)
	if err != nil {
		return nil, false, err
	}
	if !req.creating {
		if !exists {
			return nil, false, fmt.Errorf("managed NAT Gateway %q is missing", name)
		}
		if err := dt.validateManagedNAT(nat, name, id, true, false); err != nil {
			return nil, false, err
		}
	} else if exists && !ownsNATGateway(nat) {
		return nil, false, egressRejectedError{errNATGatewayNotOwned}
	}
	registered, err := dt.egressRegistrationExists(ctx, name, id)
	if err != nil {
		return nil, false, err
	}
	if !req.creating && !registered {
		return nil, false, fmt.Errorf("missing Service Gateway registration for %q", name)
	}
	if registered && !exists {
		return nil, false, fmt.Errorf("registered NAT Gateway %q is missing", name)
	}
	if req.creating && exists {
		if err := dt.validateManagedNAT(nat, name, id, false, !registered); err != nil {
			return nil, false, err
		}
	}
	return nat, registered, nil
}

func (dt *DiffTracker) applyManagedNAT(ctx context.Context, req egressRequest, live *armnetwork.NatGateway) (bool, []*v1.Pod, error) {
	name, cfg := req.name, req.config
	target := cfg.slots()
	var attached egressIPSlots
	var other bool
	if live != nil {
		var err error
		attached, other, err = dt.config.egressAttachments(name, live.Properties)
		if err != nil {
			return false, nil, err
		}
		if other && (attached != target || req.creating) {
			return false, nil, fmt.Errorf("cannot resize NAT Gateway %q with unexpected Public IPs or prefixes", name)
		}
		// A tagged but never linked NAT can still need its first cluster IPv6 path.
		firstLink := req.creating && live.Properties.ServiceGateway == nil
		if attached[egressV4]&1 == 0 || (attached[egressV6] != 0 && (cfg.IPv6Count == 0 || attached[egressV6]&1 == 0)) ||
			(cfg.IPv6Count != 0 && attached[egressV6] == 0 && !firstLink) {
			return false, nil, fmt.Errorf("NAT Gateway %q has inconsistent address families", name)
		}
		if !req.creating && attached == target && ptr.Deref(live.Properties.ProvisioningState, "") == armnetwork.ProvisioningStateSucceeded &&
			ptr.Deref(live.Properties.IdleTimeoutInMinutes, consts.ServiceEgressGatewayIdleTimeoutDefaultMinutes) == cfg.IdleTimeoutMinutes {
			pods, current := dt.egressVotersForConfig(name, cfg, true)
			if !current {
				return false, nil, errEgressConfigSuperseded
			}
			dt.rememberEgressIPs(name, attached)
			return false, pods, nil
		}
	}
	if !dt.egressRequestCurrent(req) {
		return false, nil, errEgressConfigSuperseded
	}
	pips, desired, _ := buildOutboundServiceResources(name, cfg, dt.config)
	id := *desired.ID
	resize := attached != target
	// A failed resize can already list the requested IDs without having attached the IPs.
	repair := live != nil && ptr.Deref(live.Properties.ProvisioningState, "") == armnetwork.ProvisioningStateFailed
	if resize || req.creating || repair {
		if live != nil && (live.SKU == nil || ptr.Deref(live.SKU.Name, "") != armnetwork.NatGatewaySKUNameStandardV2 ||
			!strings.EqualFold(derefString(live.Location), dt.config.Location)) {
			return false, nil, fmt.Errorf("incompatible NAT Gateway %q", name)
		}
		if err := dt.prepareEgressIPs(ctx, req, id, attached, pips); err != nil {
			return false, nil, err
		}
		fresh, registered, err := dt.readManagedNAT(ctx, req)
		if err != nil {
			return false, nil, err
		}
		if (req.creating && registered) || (live == nil) != (fresh == nil) ||
			(live != nil && derefString(live.Etag) != derefString(fresh.Etag)) {
			return false, nil, fmt.Errorf("NAT Gateway %q changed during Public IP preparation", name)
		}
		live = fresh
	}
	writeCtx := ctx
	var etagErr error
	matched := live != nil && !resize && live.Properties.ServiceGateway != nil &&
		ptr.Deref(live.Properties.ProvisioningState, "") == armnetwork.ProvisioningStateSucceeded &&
		ptr.Deref(live.Properties.IdleTimeoutInMinutes, consts.ServiceEgressGatewayIdleTimeoutDefaultMinutes) == cfg.IdleTimeoutMinutes
	if live != nil && !matched {
		writeCtx, etagErr = withNATGatewayETag(ctx, fmt.Sprintf("managed NAT Gateway %q", name), live.Etag)
		props := *live.Properties
		props.ProvisioningState = nil
		props.IdleTimeoutInMinutes = ptr.To(cfg.IdleTimeoutMinutes)
		if props.ServiceGateway == nil {
			props.ServiceGateway = desired.Properties.ServiceGateway
		}
		if resize {
			props.PublicIPAddresses = desired.Properties.PublicIPAddresses
			props.PublicIPAddressesV6 = desired.Properties.PublicIPAddressesV6
		}
		desired = *live
		desired.Properties = &props
	}
	client := dt.networkClientFactory.GetNatGatewayClient()
	if !dt.authorizeEgressWrite(req, attached) {
		return false, nil, errEgressConfigSuperseded
	}
	if matched || etagErr != nil {
		return false, nil, etagErr
	}
	updated, err := client.CreateOrUpdate(writeCtx, dt.config.ResourceGroup, name, desired)
	if err != nil {
		return false, nil, fmt.Errorf("configuring NAT Gateway %q: %w", id, err)
	}
	if err := dt.validateManagedNAT(updated, name, id, false, false); err != nil {
		return false, nil, err
	}
	actual, unexpected, err := dt.config.egressAttachments(name, updated.Properties)
	if err != nil || actual != target || unexpected != other ||
		ptr.Deref(updated.Properties.IdleTimeoutInMinutes, 0) != cfg.IdleTimeoutMinutes || !sameNATReferences(updated.Properties, desired.Properties) {
		return false, nil, fmt.Errorf("NAT Gateway %q did not confirm the requested timeout and public addresses", id)
	}
	return true, nil, nil
}
