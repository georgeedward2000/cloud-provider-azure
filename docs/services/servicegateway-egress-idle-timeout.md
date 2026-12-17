# ServiceGateway egress idle timeout

Pods of a managed ServiceGateway egress identity can request a NAT Gateway idle
timeout. The controller changes it only when every eligible member requests the
same valid configuration.

```yaml
metadata:
  labels:
    kubernetes.azure.com/service-egress-gateway: payments
  annotations:
    kubernetes.azure.com/service-egress-gateway-idle-timeout: "12"
```

The value is an integer from **4 to 120 minutes**. An absent annotation votes for
the default, **4 minutes**. Whitespace and equivalent integer spellings are
normalized before comparison.

Each Running/Pending, non-deleting pod with a usable pod/host address contributes
one vote, including on dual-stack clusters. Disagreement or any invalid vote keeps
the existing timeout unchanged. For example, `12, 12, 20` does not apply; changing
the last vote to `12` allows an update. No members means no configuration update.

New gateways are created with the existing defaults, then reconciled after
registration and initial vote synchronization. Updates preserve public addresses,
tags, zones and the ServiceGateway link. An already matching timeout needs no PUT.

The resource-group annotation selects a BYO gateway; it is not a configuration
vote. BYO gateways remain owner-managed and do not accept timeout configuration
annotations.

An already-dispatched update can finish while votes change; new agreement is
processed afterward. Failed Azure operations retry. Pod events and periodic
informer resync drive reconciliation, not a separate Azure-resource watcher.

## Events

- `InvalidEgressConfig`: invalid configuration, or configuration supplied for a
  BYO identity.
- `EgressConfigConflict`: members do not agree.
- `EgressConfigRetrying`: reconciliation could not complete and will retry.
- `EgressConfigApplied`: the requested timeout has been confirmed. Kubernetes
  may aggregate repeated observations into an event series.

Voting is cluster-wide across namespaces sharing an identity. Restrict who can
set these labels and annotations when that is not appropriate.

This change does not add configurable PIP counts, user PIP/prefix selection,
managed prefixes or resource tags.
