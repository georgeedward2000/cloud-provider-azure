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
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v12"
	"github.com/google/uuid"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
	"sigs.k8s.io/cloud-provider-azure/pkg/metrics"
)

type nsgLocationOwner struct {
	name       string
	uid        types.UID
	providerID string
	nicID      string
	nicGUID    string
	draining   bool
}

func (owner nsgLocationOwner) matchesKnownIdentity(current nsgLocationOwner) bool {
	if owner.nicID == "" {
		owner.nicID = current.nicID
	}
	if owner.nicGUID == "" {
		owner.nicGUID = current.nicGUID
	}
	return owner == current
}

// nsgPreparedNIC holds one NIC's result for the current pass; each pass may handle many NICs.
type nsgPreparedNIC struct {
	owner            nsgLocationOwner
	nodeIPs          []string
	locations        []string
	currentLocations []string
	services         map[string]nsgService
	target           *arm.ResourceID
	group            *armnetwork.SecurityGroup
	associationID    string
	lbOnly           bool
	conflicts        *nsgConflicts
	lbRepairs        map[string]nsgService
}

type nsgObservedNIC struct {
	owner     nsgLocationOwner
	group     *armnetwork.SecurityGroup
	services  map[string]nsgService
	locations sets.Set[string]
	retain    bool
}

func nsgNICOwner(node *v1.Node, target *arm.ResourceID, nic *armnetwork.Interface) nsgLocationOwner {
	owner := nsgLocationOwner{name: node.Name, uid: node.UID, providerID: node.Spec.ProviderID}
	if target != nil {
		owner.nicID = strings.ToLower(target.String())
	}
	if nic != nil && nic.Properties != nil {
		owner.nicGUID = strings.ToLower(ptr.Deref(nic.Properties.ResourceGUID, ""))
	}
	return owner
}

func (dt *DiffTracker) hasDirtyNICPoliciesLocked() bool {
	return dt.dirtyNICPolicies.Len() > 0
}

func (dt *DiffTracker) handleNICPolicyChangeLocked(config ServiceConfig) {
	if !config.IsInbound {
		return
	}
	uid := strings.ToLower(config.ServiceName)
	if nsgPolicyEnabled(config.InboundConfig) {
		dt.mayHaveNICPolicies = true
	}
	if op := dt.pendingServiceOps[uid]; op != nil {
		if nsgPoliciesEqual(op.Config.InboundConfig, config.InboundConfig) {
			return
		}
		op.NSGPrepared = false
	}
	dt.markServiceNICPoliciesDirtyLocked(uid)
	if dt.hasDirtyNICPoliciesLocked() {
		dt.triggerLocationsUpdater()
	}
}

func (dt *DiffTracker) markServiceNICPoliciesDirtyLocked(uid string) {
	if !dt.mayHaveNICPolicies {
		return
	}
	for location, node := range dt.K8sResources.Nodes {
		for _, pod := range node.Pods {
			if pod.InboundIdentities.Has(uid) {
				dt.dirtyNICPolicies.Insert(location)
				break
			}
		}
	}
	for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
		for location, node := range resources {
			for _, address := range node.Addresses {
				if address.Services.Has(uid) {
					dt.dirtyNICPolicies.Insert(location)
					break
				}
			}
		}
	}
}

func nodeInternalIPs(node *v1.Node) []string {
	var ips []string
	if node != nil {
		for _, address := range node.Status.Addresses {
			if strings.EqualFold(string(address.Type), string(v1.NodeInternalIP)) {
				ips = append(ips, canonicalIP(address.Address))
			}
		}
	}
	slices.Sort(ips)
	return slices.Compact(ips)
}

// ReconcileNodeChange records NIC-policy identity changes before the existing IP replay.
func (dt *DiffTracker) ReconcileNodeChange(oldNode, newNode *v1.Node) {
	node := newNode
	if node == nil {
		node = oldNode
	}
	if dt == nil || node == nil || node.Name == "" {
		return
	}
	nodeName := node.Name
	oldNodeIPs, newNodeIPs := nodeInternalIPs(oldNode), nodeInternalIPs(newNode)
	if oldNode != nil && newNode != nil && oldNode.UID == newNode.UID &&
		oldNode.Spec.ProviderID == newNode.Spec.ProviderID && slices.Equal(oldNodeIPs, newNodeIPs) {
		return
	}

	dt.mu.Lock()
	if newNode == nil && dt.nodeLister != nil {
		if current, err := dt.nodeLister.Get(nodeName); err == nil && current.UID != oldNode.UID {
			dt.mu.Unlock()
			return
		}
	}
	if newNode == nil && oldNode != nil {
		for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
			for _, location := range oldNodeIPs {
				owner := resources[location].nodeOwner
				if owner != nil && !owner.draining && owner.name == oldNode.Name && owner.uid != oldNode.UID {
					dt.mu.Unlock()
					return
				}
			}
		}
	}
	if oldNode != nil {
		dt.markPreviousLocationOwnerLocked(
			nsgLocationOwner{name: oldNode.Name, uid: oldNode.UID, providerID: oldNode.Spec.ProviderID}, oldNodeIPs, newNode)
	}
	if dt.mayHaveNICPolicies {
		locations := sets.New(oldNodeIPs...)
		locations.Insert(newNodeIPs...)
		for location := range locations {
			dt.dirtyNICPolicies.Insert(location)
			for _, pod := range dt.K8sResources.Nodes[location].Pods {
				for _, uid := range pod.InboundIdentities.UnsortedList() {
					if op := dt.pendingServiceOps[uid]; op != nil && op.Config.IsInbound {
						op.NSGPrepared = false
					}
				}
			}
			for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
				for _, address := range resources[location].Addresses {
					for _, uid := range address.Services.UnsortedList() {
						if op := dt.pendingServiceOps[uid]; op != nil && op.Config.IsInbound {
							op.NSGPrepared = false
						}
					}
				}
			}
		}
		dt.triggerLocationsUpdater()
	}
	dt.mu.Unlock()
	if oldNode == nil {
		dt.ReconcileNodeAdd(nodeName, newNodeIPs)
	} else if !slices.Equal(oldNodeIPs, newNodeIPs) {
		dt.ReconcileNodeIPChange(nodeName, oldNodeIPs, newNodeIPs)
	}
}

func (dt *DiffTracker) readyForLBUpdateLocked(uid string) bool {
	op := dt.pendingServiceOps[uid]
	if !dt.needsLBPreparationLocked(op) || op.NSGPrepared || !dt.serviceHasLocationsInNRP(uid) {
		return true
	}
	dt.markServiceNICPoliciesDirtyLocked(uid)
	dt.triggerLocationsUpdater()
	return false
}

func (dt *DiffTracker) needsLBPreparationLocked(op *ServiceOperationState) bool {
	if op == nil || !op.Config.IsInbound || op.Config.InboundConfig == nil || !dt.mayHaveNICPolicies ||
		!dt.NRPResources.LoadBalancers.Has(op.ServiceName) ||
		(op.State != StateNotStarted && op.State != StateUpdateInProgress) {
		return false
	}
	if op.LastAppliedConfig != nil {
		oldPorts, oldErr := nsgBackendPorts(nsgPortMappings(op.LastAppliedConfig.InboundConfig))
		newPorts, newErr := nsgBackendPorts(nsgPortMappings(op.Config.InboundConfig))
		if oldErr == nil && newErr == nil && maps.EqualFunc(oldPorts, newPorts, slices.Equal[[]int32]) {
			return false
		}
	}
	return true
}

func (dt *DiffTracker) completeLBWriteLocked(uid string) {
	if op := dt.pendingServiceOps[uid]; op != nil {
		op.RetainedBackendPorts = nil
		op.NSGPrepared = false
	}
	dt.markServiceNICPoliciesDirtyLocked(uid)
	if dt.hasDirtyNICPoliciesLocked() {
		dt.triggerLocationsUpdater()
	}
}

func (op *ServiceOperationState) includeServingPorts(ports, observed []PortMapping) []PortMapping {
	previous := observed
	if op.LastAppliedConfig != nil {
		previous = nsgPortMappings(op.LastAppliedConfig.InboundConfig)
	}
	portSets := [][]PortMapping{previous, op.RetainedBackendPorts}
	if op.InFlightConfig != nil {
		portSets = append(portSets, nsgPortMappings(op.InFlightConfig.InboundConfig))
	}
	for _, extra := range portSets {
		for _, port := range extra {
			if !slices.Contains(ports, port) {
				ports = append(ports, port)
			}
		}
	}
	return ports
}

// Only a rule covering all destinations can be retained as a Service-wide
// historical port. Live, attempted and in-flight LB ports are added separately.
func (s nsgService) commonPorts() []PortMapping {
	if len(s.open) == 0 {
		return s.ports
	}
	return slices.DeleteFunc(slices.Clone(s.ports), func(port PortMapping) bool {
		return slices.ContainsFunc(s.addresses, func(ip netip.Addr) bool { return s.open[nsgBackend{ip, port}] })
	})
}

func (s nsgService) retainAddresses(addresses []netip.Addr) nsgService {
	if s.sources != nil {
		cloned := false
		for _, ip := range addresses {
			if _, protected := slices.BinarySearchFunc(s.addresses, ip, netip.Addr.Compare); !protected {
				if !cloned {
					s.open = maps.Clone(s.open)
					cloned = true
				}
				for _, port := range s.ports {
					s.keepOpen(nsgBackend{ip, port})
				}
			}
		}
	}
	s.addresses = addresses
	return s
}

func (op *ServiceOperationState) retainedNICPolicy(installed nsgService, addresses []netip.Addr) nsgService {
	var ports []PortMapping
	if op.NSGPrepared && (op.State == StateNotStarted || op.State == StateUpdateInProgress) {
		ports = nsgPortMappings(op.Config.InboundConfig)
	}
	ports = op.includeServingPorts(ports, nil)
	if installed.sources != nil && op.LastAppliedConfig != nil && op.State != StateDeletionPending && op.State != StateDeletionInProgress {
		// An acknowledged LB move can precede removal of its old NSG ports.
		requested := nsgPortMappings(op.Config.InboundConfig)
		installed.ports = slices.DeleteFunc(slices.Clone(installed.ports), func(port PortMapping) bool {
			return !slices.Contains(ports, port) && !slices.Contains(requested, port)
		})
		if len(installed.ports) == 0 {
			installed.sources = nil
		}
	}
	if installed.sources == nil {
		installed.ports = ports
	} else {
		installed.openPorts = slices.DeleteFunc(ports, func(port PortMapping) bool {
			return slices.Contains(installed.ports, port)
		})
	}
	return installed.retainAddresses(addresses)
}

func (dt *DiffTracker) nicPolicyAddressesLocked(currentLocations, retainedLocations []string, observed map[string]nsgService) map[string]sets.Set[netip.Addr] {
	addresses := make(map[string]sets.Set[netip.Addr])
	add := func(uid, address string, published bool) {
		uid = strings.ToLower(uid)
		op := dt.pendingServiceOps[uid]
		if op != nil && !op.Config.IsInbound || op == nil && !dt.NRPResources.LoadBalancers.Has(uid) && observed[uid].ports == nil {
			return
		}
		if !published && (op == nil || op.Config.InboundConfig == nil || !dt.isServiceReadyToSync(uid, true)) {
			return
		}
		ip, err := netip.ParseAddr(address)
		if err != nil {
			return
		}
		if addresses[uid] == nil {
			addresses[uid] = sets.New[netip.Addr]()
		}
		addresses[uid].Insert(ip.Unmap())
	}
	for _, location := range currentLocations {
		for address, pod := range dt.K8sResources.Nodes[location].Pods {
			for _, uid := range pod.InboundIdentities.UnsortedList() {
				add(uid, address, false)
			}
		}
	}
	for _, location := range retainedLocations {
		for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
			for address, item := range resources[location].Addresses {
				for _, uid := range item.Services.UnsortedList() {
					add(uid, address, true)
				}
			}
		}
	}
	if dt.locationRecoveryPending {
		for uid, service := range observed {
			for _, address := range service.addresses {
				add(uid, address.String(), true)
			}
		}
	}
	return addresses
}

func (dt *DiffTracker) nicPolicyContributionsLocked(currentLocations, retainedLocations []string, observed map[string]nsgService) map[string]nsgService {
	addresses := dt.nicPolicyAddressesLocked(currentLocations, retainedLocations, observed)
	result := make(map[string]nsgService)
	for uid, ips := range addresses {
		service := observed[uid]
		sorted := slices.SortedFunc(maps.Keys(ips), netip.Addr.Compare)
		op := dt.pendingServiceOps[uid]
		switch {
		case op == nil || op.Config.InboundConfig == nil:
			// A rejected recovery cannot extend an observed rule to other published IPs.
			service = service.retainAddresses(sorted)
			service.untracked = true
		case op.State == StateDeletionPending || op.State == StateDeletionInProgress:
			// Config can describe a queued recreate, not the membership being drained.
			service = op.retainedNICPolicy(service, sorted)
		default:
			service = nsgService{
				addresses: sorted,
				sources:   op.Config.InboundConfig.AllowedIPRanges,
				ports:     op.includeServingPorts(nsgPortMappings(op.Config.InboundConfig), service.commonPorts()),
			}
		}
		slices.SortFunc(service.ports, func(a, b PortMapping) int {
			if order := strings.Compare(a.Protocol, b.Protocol); order != 0 {
				return order
			}
			return int(a.Port - b.Port)
		})
		result[uid] = service
	}
	return result
}

func (dt *DiffTracker) discoverNICPolicies(ctx context.Context, nodes map[string]*v1.Node, services map[string]*v1.Service) (map[string][]nsgService, error) {
	groups, err := dt.networkClientFactory.GetSecurityGroupClient().List(ctx, dt.config.ResourceGroup)
	if err != nil {
		return nil, fmt.Errorf("discover managed NIC NSGs: %w", err)
	}
	policies := make(map[string][]nsgService)
	rejectedServices := make(map[string]bool)
	published := make(map[string]map[netip.Addr]sets.Set[string])
	for location, current := range dt.NRPResources.Locations {
		for address, item := range current.Addresses {
			ip, err := netip.ParseAddr(address)
			if err != nil {
				continue
			}
			for _, uid := range item.Services.UnsortedList() {
				if !dt.NRPResources.LoadBalancers.Has(uid) || dt.isReservedServiceLocked(uid) {
					continue
				}
				if published[uid] == nil {
					published[uid] = make(map[netip.Addr]sets.Set[string])
				}
				if published[uid][ip.Unmap()] == nil {
					published[uid][ip.Unmap()] = sets.New[string]()
				}
				published[uid][ip.Unmap()].Insert(location)
			}
		}
	}
	var observations []*nsgObservedNIC
	for _, group := range groups {
		if !dt.ownsClusterGroup(group) {
			continue
		}
		target, err := dt.targetFromTags(group)
		if err != nil {
			return nil, err
		}
		if group.Properties == nil {
			return nil, fmt.Errorf("managed NIC NSG has no properties")
		}
		observed, err := decodeNSGServices(group.Properties.SecurityRules)
		if err != nil {
			return nil, err
		}
		name := nsgTagValue(group.Tags, consts.ServiceGatewayNSGNodeTag)
		if name == "" {
			return nil, fmt.Errorf("managed NIC NSG has no node identity")
		}
		owner := nsgLocationOwner{
			name: name, nicID: strings.ToLower(target.String()),
			nicGUID: strings.ToLower(nsgTagValue(group.Tags, consts.ServiceGatewayNSGConfirmedNICGUIDTag)),
		}
		if node := nodes[name]; node != nil {
			owner.uid, owner.providerID = node.UID, node.Spec.ProviderID
		}
		observation := &nsgObservedNIC{
			owner: owner, group: group, services: observed, locations: sets.New[string](),
		}
		for uid, service := range observed {
			for _, address := range service.addresses {
				observation.locations.Insert(sets.List(published[uid][address])...)
			}
		}
		if len(group.Properties.NetworkInterfaces) == 0 && len(group.Properties.Subnets) == 0 {
			for _, rule := range group.Properties.SecurityRules {
				uid := strings.ToLower(nsgRuleServiceUID(rule))
				if uid == "" {
					continue
				}
				if _, checked := rejectedServices[uid]; !checked {
					service := services[uid]
					dt.mu.Lock()
					registered := dt.NRPResources.LoadBalancers.Has(uid) && !dt.isReservedServiceLocked(uid)
					dt.mu.Unlock()
					rejectedServices[uid] = false
					if registered && service != nil && service.Spec.Type == v1.ServiceTypeLoadBalancer &&
						service.DeletionTimestamp == nil && service.Spec.LoadBalancerClass == nil {
						_, admissionErr := AdmitInboundService(service)
						rejectedServices[uid] = admissionErr != nil
					}
				}
				if rejectedServices[uid] {
					observation.retain = true
					break
				}
			}
		}
		observations = append(observations, observation)
	}
	dt.recoverNICLocationOwners(ctx, nodes, observations)
	for _, observation := range observations {
		group := observation.group
		if len(group.Properties.NetworkInterfaces) == 0 && len(group.Properties.Subnets) == 0 {
			retain := false
			superseded := observation.locations.Len() > 0
			for location := range observation.locations {
				owner := dt.NRPResources.Locations[location].nodeOwner
				matches := owner != nil &&
					(owner.nicID == "" || owner.nicID == observation.owner.nicID &&
						(owner.nicGUID == "" || owner.nicGUID == observation.owner.nicGUID))
				retain = retain || matches
				superseded = superseded && owner != nil && !owner.draining && !matches
			}
			retain = retain || observation.retain && !superseded
			// Keep the durable baseline until its published owner has been retired.
			if !retain {
				deleted, err := dt.deleteOrphanGroup(ctx, *group.Name)
				if err != nil {
					return nil, fmt.Errorf("clean startup NIC NSG %q: %w", *group.Name, err)
				}
				if deleted {
					continue
				}
			}
		}
		for uid, service := range observation.services {
			service.addresses = slices.DeleteFunc(slices.Clone(service.addresses), func(address netip.Addr) bool {
				locations := published[uid][address]
				if locations.Len() == 0 {
					return false
				}
				for location := range locations {
					owner := dt.NRPResources.Locations[location].nodeOwner
					if owner == nil || owner.nicID == "" || owner.nicID == observation.owner.nicID &&
						(owner.nicGUID == "" || observation.owner.nicGUID == "" || owner.nicGUID == observation.owner.nicGUID) {
						return false
					}
				}
				return true
			})
			policies[uid] = append(policies[uid], service)
		}
		dt.mayHaveNICPolicies, dt.locationRecoveryPending = true, true
		dt.dirtyNICPolicies.Insert(nodeInternalIPs(nodes[observation.owner.name])...)
	}
	return policies, nil
}

func (dt *DiffTracker) recoverNICLocationOwners(ctx context.Context, nodes map[string]*v1.Node, observations []*nsgObservedNIC) {
	candidates := make(map[string][]*nsgObservedNIC)
	for _, observation := range observations {
		for location := range observation.locations {
			candidates[location] = append(candidates[location], observation)
		}
	}
	if len(candidates) == 0 {
		return
	}
	byLocation := make(map[string]*v1.Node)
	ambiguous := sets.New[string]()
	for _, node := range nodes {
		for _, location := range nodeInternalIPs(node) {
			if previous := byLocation[location]; previous != nil && previous.UID != node.UID {
				ambiguous.Insert(location)
			}
			byLocation[location] = node
		}
	}
	type lookup struct {
		node  *v1.Node
		owner nsgLocationOwner
		nic   *armnetwork.Interface
		err   error
	}
	lookups := make(map[string]*lookup)
	for _, location := range slices.Sorted(maps.Keys(candidates)) {
		list := candidates[location]
		slices.SortFunc(list, func(a, b *nsgObservedNIC) int {
			return strings.Compare(a.owner.nicID, b.owner.nicID)
		})
		node := byLocation[location]
		if node == nil || ambiguous.Has(location) {
			node = nodes[list[0].owner.name]
			for _, candidate := range list[1:] {
				if candidate.owner.name != list[0].owner.name {
					node = nil
					break
				}
			}
		}
		var current *lookup
		if node != nil {
			current = lookups[node.Name]
			if current == nil {
				target, nic, _, err := dt.primaryNIC(ctx, node)
				current = &lookup{node: node, owner: nsgNICOwner(node, target, nic), nic: nic, err: err}
				lookups[node.Name] = current
			}
		}
		var selected *nsgObservedNIC
		known := 0
		for _, candidate := range list {
			confirmed := candidate.owner.nicGUID != ""
			if !confirmed && current != nil && current.owner.nicID != "" &&
				current.owner.nicID != candidate.owner.nicID &&
				ptr.Deref(candidate.group.Properties.ProvisioningState, "") == armnetwork.ProvisioningStateSucceeded &&
				slices.ContainsFunc(candidate.group.Properties.NetworkInterfaces, func(nic *armnetwork.Interface) bool {
					return nic != nil && strings.EqualFold(ptr.Deref(nic.ID, ""), candidate.owner.nicID)
				}) {
				rules, err := buildNICSecurityRules(candidate.services, candidate.group.Properties.SecurityRules)
				confirmed = err == nil && nsgRulesEqual(rules, candidate.group.Properties.SecurityRules)
			}
			if confirmed {
				known++
				if selected == nil {
					selected = candidate
				}
			}
			if current == nil || current.owner.nicID != candidate.owner.nicID {
				continue
			}
			if !confirmed && current.err == nil && current.owner.nicGUID != "" &&
				current.nic.Properties.NetworkSecurityGroup != nil &&
				strings.EqualFold(ptr.Deref(current.nic.Properties.NetworkSecurityGroup.ID, ""), ptr.Deref(candidate.group.ID, "")) &&
				ptr.Deref(current.nic.Properties.ProvisioningState, "") == armnetwork.ProvisioningStateSucceeded &&
				ptr.Deref(candidate.group.Properties.ProvisioningState, "") == armnetwork.ProvisioningStateSucceeded {
				rules, err := buildNICSecurityRules(candidate.services, candidate.group.Properties.SecurityRules)
				confirmed = err == nil && nsgRulesEqual(rules, candidate.group.Properties.SecurityRules)
			}
			if confirmed {
				selected = candidate
				break
			}
		}
		if selected == nil {
			continue
		}
		owner := selected.owner
		matching := current != nil && current.owner.nicID == owner.nicID
		if matching && current.err == nil && current.owner.nicGUID != "" &&
			(owner.nicGUID == "" || owner.nicGUID == current.owner.nicGUID) {
			owner = current.owner
		}
		if known > 1 && !matching {
			owner.nicID, owner.nicGUID, owner.draining = "", "", true
		}
		value := dt.NRPResources.Locations[location]
		value.nodeOwner = &owner
		dt.NRPResources.Locations[location] = value
		dt.markPreviousLocationOwnerLocked(owner, []string{location}, node)
		if current != nil {
			dt.observeNICOwnerLocked(current.owner, []string{location})
			if current.err != nil {
				dt.reportNICPolicyError([]string{location}, current.err)
			}
		}
		dt.dirtyNICPolicies.Insert(location)
	}
	for _, current := range lookups {
		if err := dt.checkNICNodeIdentity(ctx, current.owner, nodeInternalIPs(current.node)); err != nil {
			dt.reportNICPolicyError(nodeInternalIPs(current.node), err)
		}
	}
}

func (dt *DiffTracker) recoverServingInboundConfig(uid string, lb *armnetwork.LoadBalancer, publicIP string, policies []nsgService, published sets.Set[string]) (*InboundConfig, error) {
	resourcePrefix := fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network",
		dt.config.networkResourceSubscriptionID(), dt.config.ResourceGroup)
	lbID := resourcePrefix + "/loadBalancers/" + uid
	if lb == nil || !strings.EqualFold(ptr.Deref(lb.ID, ""), lbID) || lb.Properties == nil ||
		!strings.EqualFold(string(ptr.Deref(lb.Properties.ProvisioningState, "")), string(armnetwork.ProvisioningStateSucceeded)) {
		return nil, fmt.Errorf("serving LB %q has no matching settled baseline", uid)
	}
	p := lb.Properties
	if lb.SKU == nil || !strings.EqualFold(string(ptr.Deref(lb.SKU.Name, "")), consts.LoadBalancerARMSKUService) ||
		p.Scope != nil && *p.Scope != armnetwork.LoadBalancerScopePublic || len(p.FrontendIPConfigurations) != 1 {
		return nil, fmt.Errorf("serving LB %q is not a single-frontend public Service load balancer", uid)
	}
	frontend := p.FrontendIPConfigurations[0]
	if frontend == nil || frontend.Properties == nil || frontend.Properties.PublicIPAddress == nil ||
		!strings.EqualFold(ptr.Deref(frontend.Properties.PublicIPAddress.ID, ""), resourcePrefix+"/publicIPAddresses/"+PublicIPName(uid)) {
		return nil, fmt.Errorf("serving LB %q has no matching public IP", uid)
	}
	address, err := netip.ParseAddr(publicIP)
	if err != nil {
		return nil, fmt.Errorf("serving LB %q has no allocated public IP: %w", uid, err)
	}
	for backend := range published {
		ip, parseErr := netip.ParseAddr(backend)
		if parseErr != nil || ip.Zone() != "" || address.Zone() != "" || ip.Unmap().Is6() != address.Unmap().Is6() {
			return nil, fmt.Errorf("serving LB %q has an incompatible published backend %q", uid, backend)
		}
	}
	config := &InboundConfig{IPFamilies: []string{string(v1.IPv4Protocol)}}
	if address.Unmap().Is6() {
		config.IPFamilies[0] = string(v1.IPv6Protocol)
	}
	ports, err := loadBalancerBackendPorts(lb)
	if err != nil {
		return nil, fmt.Errorf("serving LB %q has an invalid backend-port baseline: %w", uid, err)
	}
	if len(ports) == 0 {
		return nil, fmt.Errorf("serving LB %q has no backend ports", uid)
	}
	for _, rule := range p.LoadBalancingRules {
		r := rule.Properties
		if r.FrontendPort == nil || *r.FrontendPort < 1 || *r.FrontendPort > 65534 || ptr.Deref(r.EnableFloatingIP, false) ||
			ptr.Deref(r.LoadDistribution, armnetwork.LoadDistributionDefault) != armnetwork.LoadDistributionDefault || r.Probe != nil ||
			r.FrontendIPConfiguration == nil || !strings.EqualFold(ptr.Deref(r.FrontendIPConfiguration.ID, ""), lbID+"/frontendIPConfigurations/frontend") ||
			r.BackendAddressPool == nil || !strings.EqualFold(ptr.Deref(r.BackendAddressPool.ID, ""), lbID+"/backendAddressPools/"+uid) {
			return nil, fmt.Errorf("serving LB %q has an unsupported backend rule", uid)
		}
		timeout := ptr.Deref(r.IdleTimeoutInMinutes, inboundIdleTimeoutMinMinutes)
		if timeout < inboundIdleTimeoutMinMinutes || timeout > inboundIdleTimeoutMaxMinutes ||
			len(config.FrontendPorts) > 0 && ptr.Deref(config.IdleTimeoutMinutes, inboundIdleTimeoutMinMinutes) != timeout {
			return nil, fmt.Errorf("serving LB %q has inconsistent or unsupported idle timeouts", uid)
		}
		if timeout != inboundIdleTimeoutMinMinutes {
			config.IdleTimeoutMinutes = ptr.To(timeout)
		}
		protocol := strings.ToUpper(string(*r.Protocol))
		config.FrontendPorts = append(config.FrontendPorts, PortMapping{Port: *r.FrontendPort, Protocol: protocol})
		config.BackendPorts = append(config.BackendPorts, PortMapping{Port: *r.BackendPort, Protocol: protocol})
	}
	covered := sets.New[string]()
	for _, policy := range policies {
		if !slices.ContainsFunc(policy.addresses, func(ip netip.Addr) bool { return published.Has(ip.String()) }) {
			continue
		}
		if policy.sources == nil || covered.Len() > 0 && !slices.Equal(config.AllowedIPRanges, policy.sources) {
			return nil, fmt.Errorf("serving LB %q has inconsistent recovered source policies", uid)
		}
		config.AllowedIPRanges = slices.Clone(policy.sources)
		for _, ip := range policy.addresses {
			if published.Has(ip.String()) {
				if !nsgPolicyCovers(policy, policy.sources, ports, ip) {
					return nil, fmt.Errorf("serving LB %q has incomplete source-policy coverage", uid)
				}
				covered.Insert(ip.String())
			}
		}
	}
	if covered.Len() > 0 && covered.Len() != published.Len() {
		return nil, fmt.Errorf("serving LB %q has incomplete source-policy coverage", uid)
	}
	if err := ValidateInboundConfig(config); err != nil {
		return nil, err
	}
	return config, nil
}

func (dt *DiffTracker) prepareNICPolicyInitialization(services map[string]*v1.Service, loadBalancers map[string]*armnetwork.LoadBalancer, pipNameToIP map[string]string, policies map[string][]nsgService) {
	var published map[string]sets.Set[string]
	for uid, service := range services {
		if service == nil || service.Spec.Type != v1.ServiceTypeLoadBalancer || service.DeletionTimestamp != nil || service.Spec.LoadBalancerClass != nil {
			continue
		}
		dt.mu.Lock()
		registered := dt.NRPResources.LoadBalancers.Has(uid)
		dt.mu.Unlock()
		if registered {
			inbound, err := AdmitInboundService(service)
			if err != nil {
				dt.logger.Error(err, "Kept a Service rejected by inbound admission without provisioning or changing it", "serviceUID", uid)
				dt.mu.Lock()
				if dt.pendingServiceOps[uid] != nil || dt.isReservedServiceLocked(uid) ||
					!dt.NRPResources.LoadBalancers.Has(uid) {
					dt.mu.Unlock()
					continue
				}
				if published == nil {
					published = make(map[string]sets.Set[string])
					for _, location := range dt.NRPResources.Locations {
						for ip, address := range location.Addresses {
							for _, name := range address.Services.UnsortedList() {
								if dt.NRPResources.LoadBalancers.Has(name) {
									if published[name] == nil {
										published[name] = sets.New[string]()
									}
									published[name].Insert(ip)
								}
							}
						}
					}
				}
				if published[uid].Len() == 0 {
					dt.mu.Unlock()
					continue
				}
				inbound, err = dt.recoverServingInboundConfig(uid, loadBalancers[uid], pipNameToIP[strings.ToLower(PublicIPName(uid))], policies[uid], published[uid])
				if err != nil {
					dt.mu.Unlock()
					dt.logger.Error(err, "Could not recover the existing serving configuration", "serviceUID", uid)
					continue
				}
				config := NewInboundServiceConfig(uid, inbound)
				config.Namespace, config.Name = service.Namespace, service.Name
				// Observed serving state is not permission to apply the rejected desired spec.
				op := &ServiceOperationState{
					ServiceName: uid, Config: config, State: StateCreated, LastAppliedConfig: &config,
					CreatedAt: time.Now(), CorrelationID: uuid.NewString(),
				}
				for _, policy := range policies[uid] {
					if !slices.ContainsFunc(policy.addresses, func(ip netip.Addr) bool { return published[uid].Has(ip.String()) }) {
						continue
					}
					ports := policy.commonPorts()
					if op.RetainedBackendPorts == nil {
						op.RetainedBackendPorts = slices.Clone(ports)
					} else {
						op.RetainedBackendPorts = slices.DeleteFunc(op.RetainedBackendPorts, func(port PortMapping) bool {
							return !slices.Contains(ports, port)
						})
					}
				}
				dt.pendingServiceOps[uid] = op
				dt.mayHaveNICPolicies = dt.mayHaveNICPolicies || nsgPolicyEnabled(inbound)
				dt.markServiceNICPoliciesDirtyLocked(uid)
				dt.mu.Unlock()
				continue
			}
			if inbound == nil {
				continue
			}
			config := NewInboundServiceConfig(uid, inbound)
			config.Namespace, config.Name = service.Namespace, service.Name
			if err := dt.AddService(config); err != nil {
				dt.logger.V(4).Info("Could not recover Service NIC policy", "service", uid, "err", err)
				continue
			}
		}
		dt.mu.Lock()
		if op := dt.pendingServiceOps[uid]; op != nil && op.Config.IsInbound {
			op.Config.Namespace, op.Config.Name = service.Namespace, service.Name
		}
		dt.mu.Unlock()
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	for name, lb := range loadBalancers {
		if op := dt.pendingServiceOps[name]; op != nil && op.Config.IsInbound {
			ports, err := loadBalancerBackendPorts(lb)
			if err != nil {
				dt.logger.V(4).Info("Could not recover LB backend ports; NIC preparation will retry", "service", name, "err", err)
			} else {
				for _, port := range ports {
					if !slices.Contains(op.RetainedBackendPorts, port) {
						op.RetainedBackendPorts = append(op.RetainedBackendPorts, port)
					}
				}
			}
		}
	}
	dt.locationRecoveryPending = dt.mayHaveNICPolicies
}

func (dt *DiffTracker) takeNICPolicyWork() sets.Set[string] {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	work := dt.dirtyNICPolicies
	dt.dirtyNICPolicies = sets.New[string]()
	return work
}

func (dt *DiffTracker) prepareNICPolicies(ctx context.Context, work sets.Set[string], retry bool) (map[string]*nsgPreparedNIC, error) {
	result := make(map[string]*nsgPreparedNIC)
	locations := sets.List(work)
	if len(locations) == 0 {
		return result, nil
	}
	dt.mu.Lock()
	lister := dt.nodeLister
	aliases := make(map[string]nsgLocationOwner)
	for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
		for location, current := range resources {
			if current.nodeOwner != nil {
				aliases[location] = *current.nodeOwner
			}
		}
	}
	dt.mu.Unlock()
	var nodes []*v1.Node
	var err error
	needLiveList := lister == nil
	if lister != nil {
		nodes, err = lister.List(labels.Everything())
		if err == nil {
			missing := work.Clone()
			for location := range aliases {
				missing.Delete(location)
			}
			for _, node := range nodes {
				missing.Delete(nodeInternalIPs(node)...)
			}
			needLiveList = missing.Len() > 0
		}
	}
	if err == nil && needLiveList {
		var list *v1.NodeList
		list, err = dt.kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if err == nil {
			nodes = nil
			for index := range list.Items {
				nodes = append(nodes, &list.Items[index])
			}
		}
	}
	if err != nil {
		return result, fmt.Errorf("resolve NIC policy nodes: %w", err)
	}
	byName := make(map[string]*v1.Node)
	for _, node := range nodes {
		byName[node.Name] = node
	}
	var combined error
	unresolved := sets.New[string]()
	if lister != nil {
		checked := sets.New[string]()
		for location, owner := range aliases {
			node := byName[owner.name]
			if node != nil && node.UID == owner.uid && node.Spec.ProviderID == owner.providerID &&
				(owner.draining || slices.Contains(nodeInternalIPs(node), location)) {
				continue
			}
			if checked.Has(owner.name) {
				continue
			}
			checked.Insert(owner.name)
			live, err := dt.kubeClient.CoreV1().Nodes().Get(ctx, owner.name, metav1.GetOptions{})
			if err == nil {
				byName[owner.name] = live
			} else {
				delete(byName, owner.name)
				if !apierrors.IsNotFound(err) {
					unresolved.Insert(owner.name)
					err = fmt.Errorf("verify live Node %q before changing publication ownership: %w", owner.name, err)
					dt.reportNICPolicyError([]string{location}, err)
					combined = errors.Join(combined, err)
				}
			}
		}
	}
	byLocation := make(map[string]*v1.Node)
	ambiguous := sets.New[string]()
	for _, node := range byName {
		for _, ip := range nodeInternalIPs(node) {
			if previous := byLocation[ip]; previous != nil && previous.UID != node.UID {
				ambiguous.Insert(ip)
			}
			byLocation[ip] = node
		}
	}
	for location := range ambiguous {
		delete(byLocation, location)
	}
	for location, owner := range aliases {
		if node := byName[owner.name]; node != nil && node.UID == owner.uid && node.Spec.ProviderID == owner.providerID {
			byLocation[location] = node
		}
	}
	dt.mu.Lock()
	for location, owner := range aliases {
		if !unresolved.Has(owner.name) {
			dt.markPreviousLocationOwnerLocked(owner, []string{location}, byName[owner.name])
		}
	}
	dt.mu.Unlock()
	selected := make(map[string][]string)
	for _, location := range locations {
		if unresolved.Has(aliases[location].name) {
			continue
		}
		if ambiguous.Has(location) {
			err := fmt.Errorf("source-policy location %q has multiple current Node owners", location)
			dt.reportNICPolicyError([]string{location}, err)
			combined = errors.Join(combined, err)
		}
		if node := byLocation[location]; node != nil {
			selected[node.Name] = nil
		} else {
			dt.mu.Lock()
			needed := len(dt.nicPolicyContributionsLocked([]string{location}, nil, nil)) > 0
			dt.mu.Unlock()
			if needed {
				err := fmt.Errorf("no current node identity for source-policy location %q", location)
				dt.reportNICPolicyError([]string{location}, err)
				combined = errors.Join(combined, err)
			} else {
				work.Delete(location)
			}
		}
	}
	for location, owner := range byLocation {
		if _, needed := selected[owner.Name]; needed {
			selected[owner.Name] = append(selected[owner.Name], location)
		}
	}
	portReads := make(map[string]error)
	var plans []*nsgPreparedNIC
	for _, name := range slices.Sorted(maps.Keys(selected)) {
		node := byName[name]
		ownedLocations := selected[name]
		currentLocations := nodeInternalIPs(node)
		currentLocations = slices.DeleteFunc(currentLocations, ambiguous.Has)
		work.Insert(ownedLocations...)
		work.Insert(currentLocations...)
		if node.Spec.ProviderID == "" {
			dt.mu.Lock()
			uninvolved := len(dt.nicPolicyContributionsLocked(currentLocations, ownedLocations, nil)) == 0
			dt.mu.Unlock()
			if uninvolved {
				work.Delete(ownedLocations...)
				work.Delete(currentLocations...)
				continue
			}
		}
		if err := ctx.Err(); err != nil {
			return result, errors.Join(combined, err)
		}
		mc := metrics.NewMetricContext("nsg", "reconcile_nic", dt.config.ResourceGroup, dt.config.networkResourceSubscriptionID(), dt.config.ServiceGatewayResourceName)
		plan, err := dt.prepareNICPolicy(ctx, node, currentLocations, ownedLocations, portReads, retry)
		mc.ObserveOperationWithResult(err == nil)
		if err != nil {
			dt.reportNICPolicyError(ownedLocations, err)
			combined = errors.Join(combined, fmt.Errorf("node %q source policies: %w", name, err))
			if plan == nil || !plan.lbOnly && plan.conflicts == nil {
				continue
			}
		}
		if plan == nil {
			continue
		}
		plans = append(plans, plan)
	}
	// All NIC writes finish before any result is accepted as publication permission.
	for _, plan := range plans {
		if err := dt.validateNICPolicy(ctx, plan); err != nil {
			dt.reportNICPolicyError(plan.locations, err)
			combined = errors.Join(combined, err)
			continue
		}
		for _, location := range plan.locations {
			result[location] = plan
		}
		if plan.lbOnly {
			continue
		}
		dt.mu.Lock()
		for _, location := range plan.currentLocations {
			if dt.dirtyNICPolicies.Has(location) {
				continue
			}
			for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
				current := resources[location]
				if current.nodeOwner != nil {
					previous := *current.nodeOwner
					if previous == plan.owner {
						continue
					}
					if !previous.matchesKnownIdentity(plan.owner) {
						continue
					}
				} else if !dt.hasInboundReferencesLocked(current) {
					continue
				}
				confirmed := plan.owner
				current.nodeOwner = &confirmed
				resources[location] = current
			}
		}
		dt.mu.Unlock()
	}
	return result, combined
}

func (dt *DiffTracker) finishNICPolicyWorkLocked(work sets.Set[string], preparation map[string]*nsgPreparedNIC) {
	readiness := make(map[string]bool)
	for uid, op := range dt.pendingServiceOps {
		if dt.needsLBPreparationLocked(op) && !op.NSGPrepared {
			readiness[uid] = true
		}
	}
	if len(readiness) > 0 {
		for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
			for location, current := range resources {
				for address, item := range current.Addresses {
					for _, uid := range item.Services.UnsortedList() {
						if ready, tracked := readiness[uid]; tracked && ready &&
							!dt.nicPreparationCoversLocked(preparation, location, address, uid) {
							readiness[uid] = false
						}
					}
				}
			}
		}
		for uid, ready := range readiness {
			if ready {
				op := dt.pendingServiceOps[uid]
				op.NSGPrepared = true
				// Completion and retry timers already requeue non-dispatchable work.
				if !op.CreationFailedTerminal && op.InFlightConfig == nil && !time.Now().Before(op.NextRetryAt) {
					dt.triggerServiceUpdater()
				}
			}
		}
		for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
			for location, current := range resources {
				for _, item := range current.Addresses {
					for _, uid := range item.Services.UnsortedList() {
						if ready, tracked := readiness[uid]; tracked && !ready {
							work.Insert(location)
						}
					}
				}
			}
		}
	}
	for location := range work {
		dt.dirtyNICPolicies.Insert(location)
	}
}

// A Service reference publishes all its ports at one IP. Remove only new
// contested references; withdrawals still need the last acknowledged protection.
func (c *nsgConflicts) withholdNew(services, retained map[string]nsgService) {
	for uid := range c.messages {
		service := services[uid]
		service.addresses = slices.DeleteFunc(service.addresses, func(ip netip.Addr) bool {
			if _, contested := c.bindings[nsgBinding{uid, ip}]; !contested {
				return false
			}
			_, published := slices.BinarySearchFunc(retained[uid].addresses, ip, netip.Addr.Compare)
			return !published
		})
		if len(service.addresses) == 0 {
			delete(services, uid)
		} else {
			services[uid] = service
		}
	}
}

func (plan *nsgPreparedNIC) isolateConflicts(conflicts *nsgConflicts, retained, observed, repairs map[string]nsgService) bool {
	uids := slices.Sorted(maps.Keys(plan.services))
	conflicts.withholdNew(plan.services, retained)

	// A repair must not relax retiring ports before the LB responds.
	// For other conflicts between live bindings, defer only the changed owners.
	hold := sets.New[string]()
	for uid := range plan.lbRepairs {
		hold.Insert(uid)
	}
	for uid, target := range repairs {
		// A frontend-only retry has no retiring backend. Fully prepare
		// independent IPs instead of relying on target-only evidence.
		if conflicts.messages[uid] != "" && nsgPolicyAllowsUnrestricted(nil, target) &&
			slices.ContainsFunc(plan.services[uid].ports, func(port PortMapping) bool { return !slices.Contains(target.ports, port) }) {
			hold.Insert(uid)
		}
	}
	live := make(map[nsgBackend]int)
	for uid := range conflicts.messages {
		retained[uid].forEachBackend(func(key nsgBackend, _ bool) {
			if _, contested := conflicts.bindings[nsgBinding{uid, key.address}]; contested {
				live[key]++
			}
		})
	}
	preserve := func(uid string, key nsgBackend) {
		service, prior := plan.services[uid], retained[uid]
		if !nsgPolicyRestricts(service.sources, key.address) || nsgPolicyCovers(prior, service.sources, []PortMapping{key.port}, key.address) {
			return
		}
		if slices.Contains(prior.ports, key.port) && !prior.open[key] && nsgPolicyRestricts(prior.sources, key.address) {
			hold.Insert(uid)
			return
		}
		service.keepOpen(key)
		plan.services[uid] = service
		if len(service.open) == len(service.addresses)*len(service.ports) {
			hold.Insert(uid)
		}
	}
	visitNSGConflicts(plan.services, uids, func(first, second string, ip netip.Addr, port PortMapping) {
		if port.Protocol == "" {
			// The first claimant's live ports are unknown. Each port of the
			// second claimant may be shared, but only at this IP.
			for _, target := range plan.services[second].ports {
				preserve(second, nsgBackend{ip, target})
			}
			return
		}
		key := nsgBackend{ip, port}
		for _, uid := range []string{first, second} {
			if !retained[uid].usesPort(port) {
				hold.Insert(uid)
			} else if live[key] > 1 {
				preserve(uid, key)
			}
		}
	})
	if len(hold) > 0 {
		plan.retainConflictingPolicies(conflicts, retained, hold, uids)
	}
	// Unknown ports have vetoed new restrictions. Only installed rules are
	// needed for the rebuild; an untracked Service cannot publish new IPs.
	for uid, service := range plan.services {
		if !service.untracked {
			continue
		}
		if service.ports == nil {
			delete(plan.services, uid)
		} else {
			service.untracked = false
			plan.services[uid] = service
		}
	}
	for uid := range hold {
		if repair, ok := repairs[uid]; ok {
			if plan.lbRepairs == nil {
				plan.lbRepairs = make(map[string]nsgService)
			}
			plan.lbRepairs[uid] = repair
		}
	}
	for uid := range plan.services {
		if !hold.Has(uid) {
			return true
		}
	}
	for uid, installed := range observed {
		service := plan.services[uid]
		if !slices.Equal(service.addresses, installed.addresses) || !slices.Equal(service.ports, installed.ports) {
			return true
		}
	}
	return false
}

func (s nsgService) usesPort(port PortMapping) bool {
	return slices.Contains(s.ports, port) || slices.Contains(s.openPorts, port)
}

// Retaining A's restrictions can block B's requested port, which in turn
// keeps B's old restrictions in force. Visit each blocked owner only once.
func (plan *nsgPreparedNIC) retainConflictingPolicies(conflicts *nsgConflicts, retained map[string]nsgService, hold sets.Set[string], uids []string) {
	type claim struct {
		uid        string
		restricted bool
	}
	claims := make(map[nsgBackend][]claim)
	for _, uid := range uids {
		plan.services[uid].forEachBackend(func(key nsgBackend, restricted bool) {
			claims[key] = append(claims[key], claim{uid, restricted})
		})
	}
	pending := sets.List(hold)
	for len(pending) > 0 {
		uid := pending[0]
		pending = pending[1:]
		service := retained[uid]
		plan.services[uid] = service
		service.forEachBackend(func(key nsgBackend, restricted bool) {
			for _, other := range claims[key] {
				if other.uid == uid || !restricted && !other.restricted {
					continue
				}
				conflicts.add(other.uid, uid, key.address, key.port)
				if hold.Has(other.uid) {
					continue
				}
				if _, published := slices.BinarySearchFunc(retained[other.uid].addresses, key.address, netip.Addr.Compare); published {
					hold.Insert(other.uid)
					pending = append(pending, other.uid)
				}
			}
		})
	}
	conflicts.withholdNew(plan.services, retained)
}

func (dt *DiffTracker) snapshotNICObligations(locations []string, observed map[string]nsgService, conflicts *nsgConflicts) (map[string]nsgService, map[string]nsgService) {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	retained := dt.nicPolicyContributionsLocked(nil, locations, observed)
	candidates := make(map[string]nsgService)
	for uid, service := range retained {
		op := dt.pendingServiceOps[uid]
		if op == nil || op.Config.InboundConfig == nil {
			continue
		}
		// Serialize revocation with LB dispatch. Already dispatched targets
		// and unaffected grants remain reserved in the retained policy.
		if conflicts != nil && conflicts.messages[uid] != "" {
			op.NSGPrepared = false
		}
		retained[uid] = op.retainedNICPolicy(observed[uid], service.addresses)
		// A live LB can be retried through creation or rolled back to its
		// applied target while another port has an unconfirmed outcome.
		retainPolicy := observed[uid].sources != nil &&
			op.State != StateDeletionPending && op.State != StateDeletionInProgress &&
			(op.InFlightConfig != nil || op.State == StateCreated && op.LastAppliedConfig == nil ||
				op.State != StateCreated && len(op.RetainedBackendPorts) != 0)
		if dt.needsLBPreparationLocked(op) || retainPolicy {
			candidates[uid] = nsgService{
				addresses: service.addresses,
				sources:   op.Config.InboundConfig.AllowedIPRanges,
				ports:     nsgPortMappings(op.Config.InboundConfig),
			}
		}
	}
	return retained, candidates
}

// A target can already have been staged with a restriction that the next
// update removes. Open only that target, not the still-serving old ports.
func (plan *nsgPreparedNIC) stageOpenTargets(retained, candidates map[string]nsgService) {
	for uid, target := range candidates {
		prior := retained[uid]
		if prior.sources == nil || !nsgPolicyAllowsUnrestricted(nil, target) {
			continue
		}
		remaining := slices.DeleteFunc(slices.Clone(prior.ports), func(port PortMapping) bool {
			if !slices.Contains(target.ports, port) {
				return false
			}
			// Removing a restriction does not release the serving tuple.
			prior.openPorts = append(prior.openPorts, port)
			return true
		})
		if len(remaining) == 0 {
			continue
		}
		prior.ports = remaining
		retained[uid] = prior
		if plan.lbRepairs == nil {
			plan.lbRepairs = make(map[string]nsgService)
		}
		plan.lbRepairs[uid] = target
	}
}

func filterLBRepairs(candidates, policies map[string]nsgService) {
	for uid, candidate := range candidates {
		if nsgPolicyAllowsUnrestricted(policies, candidate) {
			continue
		}
		if len(candidate.addresses) == 0 || slices.ContainsFunc(candidate.addresses, func(ip netip.Addr) bool {
			return !nsgPolicyCovers(policies[uid], candidate.sources, candidate.ports, ip)
		}) {
			delete(candidates, uid)
		}
	}
}

// A Service change between snapshots can invalidate the proposed rules, not
// just publication permission. Check it under the same lock as LB dispatch.
func (dt *DiffTracker) beginNICPolicyWrite(locations []string, services map[string]nsgService) bool {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if slices.ContainsFunc(locations, dt.dirtyNICPolicies.Has) {
		return false
	}
	for uid := range services {
		if op := dt.pendingServiceOps[uid]; op != nil {
			op.NSGPrepared = false
		}
	}
	return true
}

func (dt *DiffTracker) prepareNICPolicy(ctx context.Context, node *v1.Node, currentLocations, locations []string, portReads map[string]error, retry bool) (*nsgPreparedNIC, error) {
	nodeIPs := nodeInternalIPs(node)
	target, nic, vmss, err := dt.primaryNIC(ctx, node)
	owner := nsgNICOwner(node, target, nic)
	dt.mu.Lock()
	dt.observeNICOwnerLocked(owner, locations)
	dt.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if owner.nicGUID == "" {
		return nil, fmt.Errorf("node %q NIC has no resource GUID", node.Name)
	}
	current, err := dt.readGroup(ctx, dt.groupName(target))
	if err != nil {
		return nil, err
	}
	attached := nic.Properties.NetworkSecurityGroup != nil &&
		strings.EqualFold(ptr.Deref(nic.Properties.NetworkSecurityGroup.ID, ""), dt.groupID(target))
	if attached && current == nil {
		return nil, fmt.Errorf("attached NIC NSG %q was not found", dt.groupName(target))
	}
	var existing []*armnetwork.SecurityRule
	if current != nil {
		if !dt.owns(current, target) {
			return nil, fmt.Errorf("NIC NSG %q is not owned by this ServiceGateway", ptr.Deref(current.Name, ""))
		}
		existing = current.Properties.SecurityRules
	}
	observed, err := decodeNSGServices(existing)
	if err != nil {
		return nil, err
	}
	dt.mu.Lock()
	services := dt.nicPolicyContributionsLocked(currentLocations, locations, observed)
	missingPorts := make(map[string]*ServiceOperationState)
	for uid := range services {
		op := dt.pendingServiceOps[uid]
		if op != nil && op.Config.InboundConfig != nil && op.LastAppliedConfig == nil &&
			(dt.serviceHasLocationsInNRP(uid) || !nsgPolicyEnabled(op.Config.InboundConfig)) {
			missingPorts[uid] = op
		}
	}
	dt.mu.Unlock()
	for uid, expected := range missingPorts {
		if readErr, read := portReads[uid]; read {
			err = errors.Join(err, readErr)
			continue
		}
		ports, readErr := dt.readLBBackendPorts(ctx, uid)
		portReads[uid] = readErr
		if readErr != nil {
			err = errors.Join(err, readErr)
			continue
		}
		dt.mu.Lock()
		if op := dt.pendingServiceOps[uid]; op == expected && op.LastAppliedConfig == nil {
			if op.RetainedBackendPorts == nil {
				op.RetainedBackendPorts = ports
			} else {
				for _, port := range ports {
					if !slices.Contains(op.RetainedBackendPorts, port) {
						op.RetainedBackendPorts = append(op.RetainedBackendPorts, port)
					}
				}
			}
		}
		dt.mu.Unlock()
	}
	if len(missingPorts) > 0 {
		dt.mu.Lock()
		services = dt.nicPolicyContributionsLocked(currentLocations, locations, observed)
		dt.mu.Unlock()
	}
	plan := &nsgPreparedNIC{
		owner: owner, nodeIPs: nodeIPs, locations: locations, currentLocations: currentLocations,
		services: services, target: target, group: current,
	}
	if nic.Properties.NetworkSecurityGroup != nil {
		plan.associationID = ptr.Deref(nic.Properties.NetworkSecurityGroup.ID, "")
	}
	needRules, relaxing := false, false
	for uid, service := range services {
		needRules = needRules || service.sources != nil
		if prior := observed[uid]; !relaxing && prior.sources != nil && (service.sources == nil || !slices.Equal(prior.sources, service.sources)) {
			relaxing = slices.ContainsFunc(prior.addresses, func(ip netip.Addr) bool {
				return nsgPolicyRestricts(prior.sources, ip) && !nsgPolicyRestricts(service.sources, ip)
			})
		}
	}
	if relaxing && err == nil {
		// The conflict can disappear before the LB confirms a retiring port.
		// Check both the old protection and the open target in the first build.
		retained, candidates := dt.snapshotNICObligations(locations, observed, nil)
		plan.stageOpenTargets(retained, candidates)
		for uid, target := range plan.lbRepairs {
			// New IPs still contend for the target, but do not inherit old rules.
			prior := retained[uid].retainAddresses(services[uid].addresses)
			for _, port := range target.ports {
				if !prior.usesPort(port) {
					prior.openPorts = append(prior.openPorts, port)
				}
			}
			services[uid] = prior
			needRules = true
		}
	}
	state := ptr.Deref(nic.Properties.ProvisioningState, "")
	if state != armnetwork.ProvisioningStateSucceeded && state != armnetwork.ProvisioningStateFailed {
		return nil, fmt.Errorf("NIC association has unsettled provisioning state %q", state)
	}
	if !needRules && current == nil && err == nil {
		if state != armnetwork.ProvisioningStateSucceeded {
			return nil, fmt.Errorf("NIC association has provisioning state %q", state)
		}
		return plan, nil
	}
	if needRules && nic.Properties.NetworkSecurityGroup != nil {
		if err := dt.validateAssociation(target, ptr.Deref(nic.Properties.NetworkSecurityGroup.ID, "")); err != nil {
			return nil, err
		}
	}
	var rules []*armnetwork.SecurityRule
	if err == nil {
		rules, err = buildNICSecurityRules(services, existing)
	}
	if err != nil {
		plan.lbRepairs = nil
		var conflicts *nsgConflicts
		errors.As(err, &conflicts)
		settled := state == armnetwork.ProvisioningStateSucceeded &&
			(current == nil || ptr.Deref(current.Properties.ProvisioningState, "") == armnetwork.ProvisioningStateSucceeded)
		if !settled && conflicts == nil {
			return nil, err
		}
		if nic.Properties.NetworkSecurityGroup != nil {
			if associationErr := dt.validateAssociation(target, ptr.Deref(nic.Properties.NetworkSecurityGroup.ID, "")); associationErr != nil {
				return nil, errors.Join(err, associationErr)
			}
		}
		if current != nil {
			confirmed, observationErr := buildNICSecurityRules(observed, existing)
			if observationErr != nil {
				return nil, errors.Join(err, observationErr)
			}
			if !strings.EqualFold(ptr.Deref(current.Location, ""), ptr.Deref(nic.Location, dt.config.Location)) ||
				!nsgRulesEqual(confirmed, existing) {
				return nil, err
			}
		}
		effective := observed
		if !attached || !settled {
			effective = nil
		}
		retained, candidates := dt.snapshotNICObligations(locations, observed, conflicts)
		if conflicts != nil {
			plan.stageOpenTargets(retained, candidates)
		}
		filterLBRepairs(candidates, effective)
		if conflicts != nil {
			rebuild := plan.isolateConflicts(conflicts, retained, observed, candidates)
			// A failed observation grants no permission. On retry, even
			// unchanged rules need a confirmed repair before LB dispatch.
			if rebuild || retry && !settled && len(plan.lbRepairs) != 0 {
				rules, err = buildNICSecurityRules(services, existing)
			}
		}
		if err != nil {
			if !settled || len(candidates) == 0 {
				return nil, err
			}
			plan.lbRepairs = nil
			plan.services, plan.lbOnly = candidates, true
			return plan, err
		}
		plan.conflicts = conflicts
		needRules = false
		for _, service := range services {
			if service.sources != nil && slices.ContainsFunc(service.addresses, service.hasRule) {
				needRules = true
				break
			}
		}
		filterLBRepairs(plan.lbRepairs, services)
		if !needRules && current == nil {
			if !settled {
				return nil, conflicts
			}
			return plan, conflicts
		}
	}
	desired, changed, err := dt.desiredGroup(current, target, node.Name, ptr.Deref(nic.Location, dt.config.Location), rules)
	if err != nil {
		return nil, err
	}
	updateAssociation := needRules && !attached || attached && state == armnetwork.ProvisioningStateFailed
	if (changed || updateAssociation) && !dt.beginNICPolicyWrite(locations, services) {
		return nil, nil
	}
	if changed {
		plan.group, err = dt.writeGroup(ctx, desired)
		if err != nil {
			return nil, err
		}
	}
	if updateAssociation {
		if err := dt.associate(ctx, node.Name, target, nic, vmss); err != nil {
			return nil, err
		}
		nic, err = dt.readNIC(ctx, target)
		if err != nil {
			return nil, fmt.Errorf("verify NIC NSG association: %w", err)
		}
		attached = nic.Properties.NetworkSecurityGroup != nil &&
			strings.EqualFold(ptr.Deref(nic.Properties.NetworkSecurityGroup.ID, ""), dt.groupID(target))
	}
	if ptr.Deref(nic.Properties.ProvisioningState, "") != armnetwork.ProvisioningStateSucceeded || needRules && !attached {
		return nil, fmt.Errorf("NIC NSG association has not converged")
	}
	confirmed := nsgNICOwner(node, target, nic)
	dt.mu.Lock()
	dt.observeNICOwnerLocked(confirmed, locations)
	dt.mu.Unlock()
	if confirmed != owner {
		return nil, fmt.Errorf("node NIC reconciliation was superseded")
	}
	if nic.Properties.NetworkSecurityGroup != nil {
		plan.associationID = ptr.Deref(nic.Properties.NetworkSecurityGroup.ID, "")
	}
	if attached && nsgTagValue(plan.group.Tags, consts.ServiceGatewayNSGConfirmedNICGUIDTag) != owner.nicGUID {
		dt.mu.Lock()
		confirmOwner := true
		for _, location := range currentLocations {
			for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
				if previous := resources[location].nodeOwner; previous != nil && !previous.matchesKnownIdentity(owner) {
					confirmOwner = false
				}
			}
		}
		dt.mu.Unlock()
		if !confirmOwner {
			// Keep the old durable generation until its withdrawal is acknowledged.
			return nil, nil
		}
		confirmationCtx, err := withResourceETag(ctx, fmt.Sprintf("NIC NSG %q", ptr.Deref(plan.group.Name, "")), plan.group.Etag)
		if err != nil {
			return nil, err
		}
		desired := *plan.group
		desired.Tags = maps.Clone(plan.group.Tags)
		for key := range desired.Tags {
			if strings.EqualFold(key, consts.ServiceGatewayNSGConfirmedNICGUIDTag) {
				delete(desired.Tags, key)
			}
		}
		desired.Tags[consts.ServiceGatewayNSGConfirmedNICGUIDTag] = ptr.To(owner.nicGUID)
		plan.group, err = dt.writeGroup(confirmationCtx, desired)
		if err != nil {
			return nil, err
		}
	}
	if plan.conflicts != nil {
		return plan, plan.conflicts
	}
	return plan, nil
}

func (dt *DiffTracker) observeNICOwnerLocked(current nsgLocationOwner, locations []string) {
	if current.nicID == "" {
		return
	}
	for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
		for _, location := range locations {
			previous := resources[location].nodeOwner
			if previous != nil && previous.name == current.name && previous.uid == current.uid &&
				previous.providerID == current.providerID &&
				(previous.nicID != "" && previous.nicID != current.nicID ||
					previous.nicGUID != "" && current.nicGUID != "" && previous.nicGUID != current.nicGUID) {
				dt.markPreviousLocationOwnerLocked(*previous, []string{location}, nil)
			}
		}
	}
}

func (dt *DiffTracker) validateNICPolicy(ctx context.Context, plan *nsgPreparedNIC) error {
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: plan.owner.name, UID: plan.owner.uid},
		Spec:       v1.NodeSpec{ProviderID: plan.owner.providerID},
	}
	target, nic, _, err := dt.primaryNIC(ctx, node)
	observed := nsgNICOwner(node, target, nic)
	dt.mu.Lock()
	dt.observeNICOwnerLocked(observed, plan.locations)
	dt.mu.Unlock()
	if err != nil {
		return err
	}
	if observed != plan.owner {
		return fmt.Errorf("node NIC reconciliation was superseded")
	}
	associationID := ""
	if nic.Properties.NetworkSecurityGroup != nil {
		associationID = ptr.Deref(nic.Properties.NetworkSecurityGroup.ID, "")
	}
	if ptr.Deref(nic.Properties.ProvisioningState, "") != armnetwork.ProvisioningStateSucceeded ||
		!strings.EqualFold(associationID, plan.associationID) {
		return fmt.Errorf("node NIC association changed during source-policy reconciliation")
	}
	return dt.checkNICNodeIdentity(ctx, plan.owner, plan.nodeIPs)
}

func (dt *DiffTracker) markPreviousLocationOwnerLocked(previous nsgLocationOwner, previousIPs []string, current *v1.Node) {
	currentIPs := nodeInternalIPs(current)
	replaced := current == nil || current.UID != previous.uid || current.Spec.ProviderID != previous.providerID
	for _, location := range previousIPs {
		if !replaced && slices.Contains(currentIPs, location) {
			continue
		}
		for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
			value := resources[location]
			owner := value.nodeOwner
			if owner == nil && !dt.hasInboundReferencesLocked(value) {
				continue
			}
			if owner != nil && (owner.name != previous.name || owner.uid != previous.uid || owner.providerID != previous.providerID ||
				owner.nicID != "" && previous.nicID != "" && owner.nicID != previous.nicID ||
				owner.nicGUID != "" && previous.nicGUID != "" && owner.nicGUID != previous.nicGUID) {
				continue
			}
			draining := previous
			if owner != nil {
				draining = *owner
				if draining.nicID == "" {
					draining.nicID = previous.nicID
				}
				if draining.nicGUID == "" {
					draining.nicGUID = previous.nicGUID
				}
			}
			draining.draining = true
			value.nodeOwner = &draining
			resources[location] = value
			for _, address := range value.Addresses {
				for _, uid := range address.Services.UnsortedList() {
					if op := dt.pendingServiceOps[uid]; op != nil && op.Config.IsInbound {
						op.NSGPrepared = false
					}
				}
			}
		}
	}
}

func (dt *DiffTracker) checkNICNodeIdentity(ctx context.Context, expected nsgLocationOwner, expectedIPs []string) error {
	current, err := dt.kubeClient.CoreV1().Nodes().Get(ctx, expected.name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			dt.mu.Lock()
			dt.markPreviousLocationOwnerLocked(expected, expectedIPs, nil)
			dt.mu.Unlock()
		}
		return fmt.Errorf("verify node identity: %w", err)
	}
	if current.UID != expected.uid || current.Spec.ProviderID != expected.providerID ||
		!slices.Equal(nodeInternalIPs(current), expectedIPs) {
		dt.mu.Lock()
		dt.markPreviousLocationOwnerLocked(expected, expectedIPs, current)
		dt.mu.Unlock()
		return fmt.Errorf("node NIC reconciliation was superseded")
	}
	return nil
}

func (dt *DiffTracker) nicPreparationCoversLocked(preparation map[string]*nsgPreparedNIC, location, address, uid string) bool {
	op := dt.pendingServiceOps[uid]
	if preparation == nil || op == nil || dt.dirtyNICPolicies.Has(location) {
		return false
	}
	plan := preparation[location]
	ip, err := netip.ParseAddr(address)
	if plan == nil || err != nil || !slices.Contains(plan.currentLocations, location) {
		return false
	}
	for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
		if owner := resources[location].nodeOwner; owner != nil && *owner != plan.owner {
			return false
		}
	}
	config := op.Config.InboundConfig
	if repair, ok := plan.lbRepairs[uid]; ok && config != nil {
		return nsgPolicyCovers(repair, config.AllowedIPRanges, nsgPortMappings(config), ip.Unmap())
	}
	if config == nil || !nsgPolicyCovers(plan.services[uid], config.AllowedIPRanges, nsgPortMappings(config), ip.Unmap()) {
		return false
	}
	if plan.lbOnly {
		return true
	}
	portSets := [][]PortMapping{op.RetainedBackendPorts}
	if op.InFlightConfig != nil {
		portSets = append(portSets, nsgPortMappings(op.InFlightConfig.InboundConfig))
	}
	for _, ports := range portSets {
		for _, port := range ports {
			if !slices.Contains(plan.services[uid].ports, port) {
				return false
			}
		}
	}
	return true
}

func (dt *DiffTracker) canPublishInboundLocked(preparation map[string]*nsgPreparedNIC, location, address, uid string) bool {
	op := dt.pendingServiceOps[uid]
	if op != nil && op.Config.InboundConfig != nil && !dt.mayHaveNICPolicies && !nsgPolicyEnabled(op.Config.InboundConfig) {
		return true
	}
	for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
		if owner := resources[location].nodeOwner; owner != nil && owner.draining {
			dt.dirtyNICPolicies.Insert(location)
			return false
		}
	}
	for _, resources := range []map[string]NRPLocation{dt.NRPResources.Locations, dt.pendingLocationUpdates} {
		if current := resources[location].Addresses[address]; current.Services != nil && current.Services.Has(uid) {
			return true
		}
	}
	if op == nil || op.Config.InboundConfig == nil {
		return false
	}
	if plan := preparation[location]; plan != nil {
		if _, repair := plan.lbRepairs[uid]; plan.lbOnly || repair {
			return false
		}
		if plan.conflicts != nil && plan.conflicts.messages[uid] != "" {
			ip, err := netip.ParseAddr(address)
			if _, contested := plan.conflicts.bindings[nsgBinding{uid, ip.Unmap()}]; contested {
				return false
			}
			_, admitted := slices.BinarySearchFunc(plan.services[uid].addresses, ip.Unmap(), netip.Addr.Compare)
			if err != nil || !admitted {
				return false
			}
		}
	}
	if !dt.nicPreparationCoversLocked(preparation, location, address, uid) {
		dt.dirtyNICPolicies.Insert(location)
		return false
	}
	return !nsgPolicyEnabled(op.Config.InboundConfig) || op.LastAppliedConfig != nil
}

func (dt *DiffTracker) pruneNICPolicies(ctx context.Context, preparation map[string]*nsgPreparedNIC, work sets.Set[string]) error {
	if preparation == nil {
		return nil
	}
	seen := sets.New[*nsgPreparedNIC]()
	var combined error
	for _, plan := range preparation {
		if plan.lbOnly {
			continue
		}
		if seen.Has(plan) {
			continue
		}
		seen.Insert(plan)
		dt.mu.Lock()
		if slices.ContainsFunc(plan.locations, dt.dirtyNICPolicies.Has) {
			dt.mu.Unlock()
			continue
		}
		var services map[string]nsgService
		if plan.conflicts == nil && len(plan.lbRepairs) == 0 {
			services = dt.nicPolicyContributionsLocked(plan.currentLocations, plan.locations, plan.services)
			dt.mu.Unlock()
		} else {
			addresses := dt.nicPolicyAddressesLocked(plan.currentLocations, plan.locations, plan.services)
			dt.mu.Unlock()
			// An ACK may retire protection, but cannot admit previously refused
			// bindings or policy changes. They need a new preparation.
			services = make(map[string]nsgService, len(plan.services))
			for uid, prepared := range plan.services {
				remaining := addresses[uid]
				if len(remaining) == 0 {
					continue
				}
				retired := func(ip netip.Addr) bool { return !remaining.Has(ip) }
				if slices.ContainsFunc(prepared.addresses, retired) {
					prepared.addresses = slices.DeleteFunc(slices.Clone(prepared.addresses), retired)
				}
				if len(prepared.addresses) != 0 {
					services[uid] = prepared
				}
			}
		}
		if plan.group == nil || maps.EqualFunc(services, plan.services, func(a, b nsgService) bool {
			return (a.sources == nil) == (b.sources == nil) &&
				slices.Equal(a.sources, b.sources) && slices.Equal(a.ports, b.ports) && slices.Equal(a.addresses, b.addresses)
		}) {
			if plan.conflicts == nil {
				work.Delete(plan.currentLocations...)
			}
			continue
		}
		rules, err := buildNICSecurityRules(services, plan.group.Properties.SecurityRules)
		if err == nil && !nsgRulesEqual(rules, plan.group.Properties.SecurityRules) {
			err = dt.validateNICPolicy(ctx, plan)
			if err == nil {
				if !dt.beginNICPolicyWrite(plan.locations, services) {
					continue
				}
				var desired armnetwork.SecurityGroup
				desired, _, err = dt.desiredGroup(plan.group, plan.target, plan.owner.name, ptr.Deref(plan.group.Location, ""), rules)
				if err == nil {
					plan.group, err = dt.writeGroup(ctx, desired)
				}
			}
		}
		if err != nil {
			dt.reportNICPolicyError(plan.locations, err)
			combined = errors.Join(combined, err)
			for _, location := range plan.locations {
				delete(preparation, location)
			}
		} else {
			plan.services = services
			if plan.conflicts == nil {
				work.Delete(plan.currentLocations...)
			}
		}
	}
	return combined
}

func (dt *DiffTracker) reportNICPolicyError(locations []string, err error) {
	dt.logger.V(4).Info("Could not reconcile NIC source policies; retrying with locations", "err", err)
	var conflicts *nsgConflicts
	errors.As(err, &conflicts)
	dt.mu.Lock()
	var uids []string
	if conflicts != nil {
		uids = slices.Sorted(maps.Keys(conflicts.messages))
	} else {
		uids = slices.Collect(maps.Keys(dt.nicPolicyContributionsLocked(locations, locations, nil)))
	}
	configs := make([]ServiceConfig, 0, len(uids))
	for _, uid := range uids {
		if op := dt.pendingServiceOps[uid]; op != nil {
			configs = append(configs, op.Config)
		}
	}
	dt.mu.Unlock()
	reason, message := consts.ServiceGatewayNSGReconcileFailedReason, err.Error()
	var warning WarningEventError
	if errors.As(err, &warning) {
		reason, message = warning.WarningEvent()
	}
	for _, config := range configs {
		uid, kind, valid := serviceIdentity(config.ServiceName)
		if valid && kind == Inbound && config.Namespace != "" && config.Name != "" {
			if conflicts != nil {
				message = conflicts.messages[config.ServiceName]
			}
			dt.recordEvent(&v1.Service{ObjectMeta: metav1.ObjectMeta{
				Namespace: config.Namespace, Name: config.Name, UID: types.UID(uid),
			}}, v1.EventTypeWarning, reason, message)
		}
	}
}

func (dt *DiffTracker) wakeNICPolicyWorkLocked() {
	if (dt.hasDirtyNICPoliciesLocked() || dt.locationRecoveryPending) && atomic.LoadInt32(&dt.isInitializing) == 0 {
		dt.triggerLocationsUpdater()
	}
}
