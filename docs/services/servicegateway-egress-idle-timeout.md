# ServiceGateway egress idle timeout and managed public IP counts

Pods sharing a managed ServiceGateway egress identity vote on one configuration:
the NAT Gateway idle timeout and the number of public IPs (PIPs) that the cloud
controller manager (CCM) manages for each address family.

```yaml
metadata:
  labels:
    kubernetes.azure.com/service-egress-gateway: payments
  annotations:
    kubernetes.azure.com/service-egress-gateway-idle-timeout: "12"
    kubernetes.azure.com/service-egress-gateway-public-ip-count: "3"
```

The example requests 12 minutes and three IPv4 PIPs. On a dual-stack gateway it
also requests one IPv6 PIP. Use
`kubernetes.azure.com/service-egress-gateway-public-ip-count-ipv6` to change
the IPv6 count independently. Do not set it on IPv4-only gateways, even to 1.

| Setting | Integer range | Vote when omitted |
| --- | --- | --- |
| Idle timeout | 4-120 minutes | 4 minutes |
| Managed public IP count | 1-16 per served family | 1 per served family |

Whitespace and equivalent decimal spellings are normalized. Empty or invalid
values block the whole configuration. Removing a count annotation votes for
one, not for keeping the current count.

Each Running/Pending, non-deleting pod with a usable pod/host address contributes
one vote, including on dual-stack clusters. All eligible pods across all
namespaces must agree on every setting. Counts of `3, 3, 2` block a change
even if the timeout votes agree. When the dissenter changes to 3 or leaves,
CCM can apply the request. Removing the last member triggers teardown.

## Creation and resizing

New gateways follow the cluster's IP families, not the first pod's addresses.
Existing healthy gateways retain their families across restarts. During startup
CCM can create a base NAT Gateway (one PIP per family, four minutes) if no
eligible member has a configuration annotation. Otherwise it waits for initial
pod handler synchronization. Once synchronized, CCM creates the agreed
configuration directly. Invalid or conflicting votes do not cause a fallback to
base. A missing dedicated registration does not prevent traffic through the
separate cluster-wide `default-natgw`, which CCM does not configure.

For `payments`, the first PIPs are `payments-natgw-pip` and
`payments-natgw-pip-v6`. Additional names append `-2` through `-16` to the
corresponding name. CCM prepares all required addresses before changing the NAT.
On a partial allocation, CCM retains detached managed PIPs for reuse while
retrying or waiting for agreement. These addresses can consume quota and incur
charges. A conflicting name or an unexpected attachment blocks a resize and
any accompanying timeout change. Do not manually attach PIPs to the NAT.

Scale-down preserves the first PIP and removes the highest indices first.
**Removing an address ends active flows using that address.** After confirming
the new NAT configuration, CCM retries deletion of unused, owned addresses
without rewriting the NAT. A timeout-only change preserves the existing
addresses, tags, zones and ServiceGateway link.

The resource-group annotation selects a BYO gateway; it is not a configuration
vote. BYO gateways remain owner-managed and do not accept timeout or count
annotations.

An already-dispatched update can finish while votes change; new agreement is
processed afterward. Failed Azure operations retry. Pod events and periodic
informer resync drive reconciliation, not a separate Azure-resource watcher.
An exact match checks the NAT and SGW registration, not each attached PIP's
tags. CCM checks individual PIPs before reuse, detachment or deletion. It
assumes no competing creator for a managed name between the last not-found
response and creation. A PIP that appears after a crash and after the next
startup inventory may remain billable until a later startup or normal operation
encounters that name.

## Events

- `InvalidEgressConfig`: invalid configuration, or configuration supplied for a
  BYO identity.
- `EgressConfigConflict`: members do not agree.
- `EgressConfigRetrying`: an operation failed. The new NAT configuration may be
  active while cleanup is still pending.
- `EgressPublicIPRetained`: an obsolete PIP is in use elsewhere or no longer
  CCM-owned. CCM left it untouched.
- `EgressConfigApplied`: the requested configuration and required cleanup have
  been confirmed. Kubernetes may aggregate repeated observations into an event
  series.

Voting is cluster-wide across namespaces sharing an identity. Restrict who can
set these labels and annotations when that is not appropriate.

This version does not support selecting user PIPs or prefixes, creating managed
prefixes, or configuring resource tags through pod annotations.
