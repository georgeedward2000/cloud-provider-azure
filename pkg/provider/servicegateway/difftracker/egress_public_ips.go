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
	"math/bits"
	"net/http"
	"slices"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v12"
	v1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
	"sigs.k8s.io/cloud-provider-azure/pkg/util/errutils"
)

// Bit n-1 identifies a name to check, not permission to use or delete it.
type egressIPSlots [2]uint16

func (cfg egressConfig) slots() egressIPSlots {
	return egressIPSlots{1<<cfg.IPv4Count - 1, 1<<cfg.IPv6Count - 1}
}

func (s *egressIPSlots) add(other egressIPSlots) {
	s[egressV4] |= other[egressV4]
	s[egressV6] |= other[egressV6]
}

func (s egressIPSlots) except(keep egressIPSlots) egressIPSlots {
	return egressIPSlots{s[egressV4] &^ keep[egressV4], s[egressV6] &^ keep[egressV6]}
}

func sameNATReferences(a, b *armnetwork.NatGatewayPropertiesFormat) bool {
	ids := func(refs []*armnetwork.SubResource) []string {
		names := make([]string, len(refs))
		for i, ref := range refs {
			if ref != nil {
				names[i] = strings.ToLower(derefString(ref.ID))
			}
		}
		slices.Sort(names)
		return names
	}
	return slices.Equal(ids(a.PublicIPAddresses), ids(b.PublicIPAddresses)) &&
		slices.Equal(ids(a.PublicIPAddressesV6), ids(b.PublicIPAddressesV6)) &&
		slices.Equal(ids(a.PublicIPPrefixes), ids(b.PublicIPPrefixes)) &&
		slices.Equal(ids(a.PublicIPPrefixesV6), ids(b.PublicIPPrefixesV6))
}

func (dt *DiffTracker) rememberEgressIPs(name string, slots egressIPSlots) {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if op := dt.pendingServiceOps[name]; op != nil {
		op.egressIPs.add(slots)
	}
}

func (dt *DiffTracker) egressIPCandidates(name string) egressIPSlots {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if op := dt.pendingServiceOps[name]; op != nil {
		return op.egressIPs
	}
	return egressIPSlots{}
}

func (dt *DiffTracker) forgetEgressIP(name string, family, n int) {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	if op := dt.pendingServiceOps[name]; op != nil {
		op.egressIPs[family] &^= 1 << (n - 1)
	}
}

// Parse full IDs rather than counting references: Azure can reorder or recase them.
func (c Config) egressAttachments(name string, props *armnetwork.NatGatewayPropertiesFormat) (egressIPSlots, bool, error) {
	var slots egressIPSlots
	other := len(props.PublicIPPrefixes)+len(props.PublicIPPrefixesV6) != 0
	for family, refs := range [][]*armnetwork.SubResource{props.PublicIPAddresses, props.PublicIPAddressesV6} {
		for _, ref := range refs {
			if ref == nil || derefString(ref.ID) == "" {
				return slots, true, fmt.Errorf("incomplete Public IP reference on %q", name)
			}
			id := *ref.ID
			pipName := id[strings.LastIndexByte(id, '/')+1:]
			owner, actual, n, ok := outboundIPSlot(pipName)
			if !ok || owner != name || !strings.EqualFold(id, c.managedPublicIPID(pipName)) {
				other = true
				continue
			}
			bit := uint16(1) << (n - 1)
			if family != actual || slots[family]&bit != 0 {
				return slots, true, fmt.Errorf("duplicate or wrong-family Public IP %q on %q", id, name)
			}
			slots[family] |= bit
		}
	}
	return slots, other, nil
}

func (dt *DiffTracker) readEgressIP(ctx context.Context, name string) (*armnetwork.PublicIPAddress, error) {
	pip, err := dt.networkClientFactory.GetPublicIPAddressClient().Get(ctx, dt.config.ResourceGroup, name, nil)
	if err != nil {
		if exists, checkErr := errutils.CheckResourceExistsFromAzcoreError(err); checkErr == nil && !exists {
			return nil, nil
		}
		return nil, fmt.Errorf("reading Public IP %q: %w", name, err)
	}
	if pip == nil || !strings.EqualFold(derefString(pip.ID), dt.config.managedPublicIPID(name)) || !strings.EqualFold(derefString(pip.Name), name) {
		return nil, fmt.Errorf("unexpected Public IP returned for %q", name)
	}
	return pip, nil
}

func (c Config) validateEgressIP(pip *armnetwork.PublicIPAddress, name string, family int) error {
	if pip == nil || !strings.EqualFold(derefString(pip.ID), c.managedPublicIPID(name)) || !strings.EqualFold(derefString(pip.Name), name) {
		return fmt.Errorf("public IP did not confirm the requested identity %q", name)
	}
	if !ownsPublicIP(pip) {
		return egressRejectedError{fmt.Errorf("public IP %q is not marked as CCM-managed", name)}
	}
	version := armnetwork.IPVersionIPv4
	if family == egressV6 {
		version = armnetwork.IPVersionIPv6
	}
	p := pip.Properties
	if !strings.EqualFold(derefString(pip.Location), c.Location) || pip.SKU == nil ||
		ptr.Deref(pip.SKU.Name, "") != armnetwork.PublicIPAddressSKUNameStandardV2 || p == nil ||
		ptr.Deref(p.PublicIPAddressVersion, "") != version || ptr.Deref(p.PublicIPAllocationMethod, "") != armnetwork.IPAllocationMethodStatic ||
		p.PublicIPPrefix != nil || ptr.Deref(p.ProvisioningState, "") != armnetwork.ProvisioningStateSucceeded {
		return fmt.Errorf("public IP %q is not a ready, compatible managed %s address", name, version)
	}
	return nil
}

func egressIPInUse(p *armnetwork.PublicIPAddressPropertiesFormat) bool {
	return p.IPConfiguration != nil || p.LinkedPublicIPAddress != nil || p.ServicePublicIPAddress != nil
}

func (dt *DiffTracker) checkEgressIP(ctx context.Context, name, natID string, family int, attached bool) (bool, error) {
	pip, err := dt.readEgressIP(ctx, name)
	if err != nil {
		return false, err
	}
	if pip == nil {
		if attached {
			return false, fmt.Errorf("attached Public IP %q is missing", name)
		}
		return false, nil
	}
	if err := dt.config.validateEgressIP(pip, name, family); err != nil {
		return false, err
	}
	p := pip.Properties
	if egressIPInUse(p) || (p.NatGateway != nil) != attached ||
		(attached && !strings.EqualFold(derefString(p.NatGateway.ID), natID)) {
		return false, fmt.Errorf("public IP %q has an unexpected attachment", name)
	}
	return true, nil
}

// Check both families before allocating. Retain partial progress across retries and changed votes.
func (dt *DiffTracker) prepareEgressIPs(ctx context.Context, req egressRequest, natID string, attached egressIPSlots, desired []armnetwork.PublicIPAddress) error {
	missing := make([]int, 0, len(desired))
	for i := range desired {
		name := derefString(desired[i].Name)
		_, family, n, ok := outboundIPSlot(name)
		if !ok {
			return fmt.Errorf("invalid managed Public IP name %q", name)
		}
		exists, err := dt.checkEgressIP(ctx, name, natID, family, attached[family]&(1<<(n-1)) != 0)
		if err != nil {
			return err
		}
		if !exists {
			missing = append(missing, i)
		} else {
			var found egressIPSlots
			found[family] = 1 << (n - 1)
			dt.rememberEgressIPs(req.name, found)
		}
	}
	for family, mask := range attached.except(req.config.slots()) {
		for mask != 0 {
			n := bits.Len16(mask)
			mask &^= 1 << (n - 1)
			if _, err := dt.checkEgressIP(ctx, outboundIPName(req.name, family, n), natID, family, true); err != nil {
				return err
			}
		}
	}
	for _, i := range missing {
		pip := desired[i]
		name := *pip.Name
		_, family, n, _ := outboundIPSlot(name)
		exists, err := dt.checkEgressIP(ctx, name, natID, family, false)
		if err != nil {
			return err
		}
		var candidate egressIPSlots
		candidate[family] = 1 << (n - 1)
		client := dt.networkClientFactory.GetPublicIPAddressClient()
		if !dt.authorizeEgressWrite(req, candidate) {
			return errEgressConfigSuperseded
		}
		if exists {
			continue
		}
		created, err := client.CreateOrUpdate(ctx, dt.config.ResourceGroup, name, pip)
		if err != nil {
			return fmt.Errorf("creating Public IP %q: %w", name, err)
		}
		if err := dt.config.validateEgressIP(created, name, family); err != nil {
			return err
		}
		if egressIPInUse(created.Properties) || created.Properties.NatGateway != nil {
			return fmt.Errorf("new Public IP %q is already in use", name)
		}
	}
	return nil
}

// A resize is allowed to clean up only after the NAT confirms the complete target.
func (dt *DiffTracker) cleanupEgressIPs(ctx context.Context, name string, slots egressIPSlots, req *egressRequest) error {
	var cleanupErr error
	for family, mask := range slots {
		for mask != 0 {
			n := bits.Len16(mask)
			mask &^= 1 << (n - 1)
			pipName := outboundIPName(name, family, n)
			if err := dt.cleanupEgressIP(ctx, name, pipName, family, req); err != nil {
				if req != nil {
					return fmt.Errorf("%d IPv4 and %d IPv6 public IPs active; deletion of %q pending: %w",
						req.config.IPv4Count, req.config.IPv6Count, pipName, err)
				}
				if errors.Is(err, errEgressConfigSuperseded) {
					return err
				}
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("cleaning up Public IP %q: %w", pipName, err))
				continue
			}
			dt.forgetEgressIP(name, family, n)
		}
	}
	return cleanupErr
}

func (dt *DiffTracker) cleanupEgressIP(ctx context.Context, name, pipName string, family int, req *egressRequest) error {
	if req != nil {
		nat, _, err := dt.readManagedNAT(ctx, *req)
		if err != nil {
			return err
		}
		p := nat.Properties
		attached, other, err := dt.config.egressAttachments(name, p)
		if err != nil || other || attached != req.config.slots() ||
			ptr.Deref(p.ProvisioningState, "") != armnetwork.ProvisioningStateSucceeded ||
			ptr.Deref(p.IdleTimeoutInMinutes, consts.ServiceEgressGatewayIdleTimeoutDefaultMinutes) != req.config.IdleTimeoutMinutes {
			return fmt.Errorf("NAT Gateway %q no longer confirms the requested configuration", name)
		}
	}
	pip, err := dt.readEgressIP(ctx, pipName)
	if err != nil || pip == nil {
		return err
	}
	p := pip.Properties
	if p == nil {
		return fmt.Errorf("public IP %q is not ready", pipName)
	}
	owned := ownsPublicIP(pip)
	state := ptr.Deref(p.ProvisioningState, "")
	retainFailed := req == nil && !owned && state == armnetwork.ProvisioningStateFailed
	if state != armnetwork.ProvisioningStateSucceeded && !retainFailed {
		return fmt.Errorf("public IP %q is not ready", pipName)
	}
	reason := ""
	switch {
	case p.NatGateway != nil && (derefString(p.NatGateway.ID) == "" ||
		strings.EqualFold(*p.NatGateway.ID, fmt.Sprintf(consts.NatGatewayIDTemplate, dt.config.networkResourceSubscriptionID(), dt.config.ResourceGroup, name))):
		return fmt.Errorf("public IP %q still reports a NAT attachment", pipName)
	case !owned:
		reason = "no longer CCM-managed"
	case p.NatGateway != nil || egressIPInUse(p):
		reason = "in use elsewhere"
	}
	if reason != "" {
		message := fmt.Sprintf("Retained Public IP %q: %s", pipName, reason)
		dt.logger.Info(message)
		if req != nil {
			pods, _ := dt.egressVotersForConfig(name, req.config, true)
			for _, pod := range pods {
				dt.recordEvent(pod, v1.EventTypeWarning, consts.ServiceEgressGatewayReasonPublicIPRetained, message)
			}
		}
		return nil
	}
	if err := dt.config.validateEgressIP(pip, pipName, family); err != nil {
		return err
	}
	deleteCtx, err := withResourceETag(ctx, fmt.Sprintf("Public IP %q", pipName), pip.Etag)
	if err != nil {
		return err
	}
	if req != nil && !dt.egressRequestCurrent(*req) {
		return errEgressConfigSuperseded
	}
	if req == nil {
		if err := dt.checkEgressOrphan(name); err != nil {
			return err
		}
	}
	err = dt.requestPublicIPDeletion(deleteCtx, dt.config.ResourceGroup, pipName)
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) || respErr.StatusCode != http.StatusNotFound {
		return err
	}
	if isResponseForMethod(respErr, http.MethodDelete) {
		return nil
	}
	// A polling URL can disappear while the IP still exists. Recheck without the DELETE ETag.
	if current, readErr := dt.readEgressIP(ctx, pipName); readErr != nil || current == nil {
		return readErr
	}
	return err
}

func (dt *DiffTracker) checkEgressOrphan(name string) error {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	op := dt.pendingServiceOps[name]
	if op == nil || !op.egressIPCleanupOnly {
		return nil
	}
	if len(dt.pendingPods[name]) != 0 || dt.egressVotes.byIdentity[name] != nil {
		return errEgressConfigSuperseded
	}
	if dt.egressPodInformer == nil {
		return nil
	}
	if !dt.egressVotesReady {
		return errEgressConfigSuperseded
	}
	objects, err := dt.egressPodInformer.GetIndexer().ByIndex(egressGatewayIndex, name)
	if err != nil {
		return err
	}
	for _, obj := range objects {
		pod, ok := obj.(*v1.Pod)
		if !ok || pod == nil || eligibleEgressConfigPod(pod) {
			return errEgressConfigSuperseded
		}
	}
	return nil
}
