# ClusterResourceQuota Trial (Dry-Run) in pac-quota-controller

## Overview

Before tightening an existing `ClusterResourceQuota` — narrowing its namespace
selector or lowering a `hard` limit — operators need to know which selected
members would already violate the proposed spec. The trial endpoint evaluates a
**proposed** CRQ object against the live cluster and returns enough information
to decide whether applying it is safe, without applying it.

The endpoint is served by the controller's webhook server:

```
POST /trial-quota-powerapp-cloud-v1alpha1-clusterresourcequota
```

It is an ordinary HTTP route, **not** a registered admission webhook:
`kubectl` and the API server never invoke it, and it can never deny an
admission request.

## Guarantees

A trial is a pure read. It will never:

- update a `ClusterResourceQuota` status (or any other object),
- change the quota currently enforced by the admission webhook,
- emit events that represent a real effect (no `QuotaExceeded` /
  `NamespaceAdded`-style events),
- record Prometheus metrics.

The usage calculation is the exact same code the reconciler runs
(`pkg/kubernetes/trial/calculator.go`); the reconciler and the trial differ only
in what they do with the result and in how read failures are handled.

## Request and Response

The request body is a full proposed `ClusterResourceQuota` object (the same
manifest you would `kubectl apply`). Only `spec` is evaluated; `status` is
ignored.

```bash
curl -sS -X POST https://<webhook-host>/trial-quota-powerapp-cloud-v1alpha1-clusterresourcequota \
  --data-binary @proposed-crq.json
```

Response fields:

| Field | Meaning |
|---|---|
| `selectedNamespaces` | Members the proposed `namespaceSelector` resolves to, after the same exclusions the reconciler applies (static exclusion list + exclusion label), sorted. |
| `aggregate[]` | One verdict per proposed `hard` key across all members: `resource`, `hard`, `used`, `status`. |
| `members[]` | One verdict per selected namespace, with per-resource entries plus `exceededResources` / `unknownResources` / `readErrors` convenience lists. |
| `incomplete` | `true` when at least one member read failed. |
| `readErrors[]` | Deduplicated `{namespace, resource, message}` entries describing every failed read. |

Each resource verdict has one of three statuses:

| Status | Meaning |
|---|---|
| `OK` | Usage was read successfully and fits within the proposed `hard`. |
| `Exceeded` | Usage was read successfully and is strictly greater than `hard`. This verdict is **certain** even when other members could not be read: if the partial, confirmed total already exceeds the limit, nothing an unreadable member contributes can make it fit. |
| `Unknown` | At least one member's usage for this resource could not be read, so an overage can be neither confirmed nor ruled out. |

### Read failures: confirmed overages vs. unknowns

Backing-object reads are attempted **per kind**. If listing Pods in one
namespace fails, only the resources derived from pods
(`pods`, `requests.*`, `limits.*`, extended resources) become `Unknown` for that
member; independent resources such as `configmaps` — which have their own list
call — are still evaluated.

- `aggregate[].used` always sums **successfully read members only**.
- An `Unknown` resource becomes `Exceeded` at the aggregate level when the
  confirmed partial total alone is already over the proposed limit.
- Every failure is recorded in `readErrors` and surfaced on the affected member
  so an operator can retry or investigate without re-running the whole trial.

### Status codes

| Code | When |
|---|---|
| `200` | Trial completed. Check `incomplete` for partial-read results. |
| `400` | Malformed JSON, wrong `kind`, missing `namespaceSelector`, empty `spec.hard`, malformed label selector, or invalid scope spec. |
| `500` | Cluster-side failure that prevents member resolution (e.g. the namespace list call failed). |

## Example

```json
{
  "apiVersion": "quota.powerapp.cloud/v1alpha1",
  "kind": "ClusterResourceQuota",
  "metadata": { "name": "team-web-quota" },
  "spec": {
    "namespaceSelector": { "matchLabels": { "team": "web" } },
    "hard": {
      "requests.cpu": "2",
      "configmaps": "10"
    }
  }
}
```

```json
{
  "selectedNamespaces": ["web-a", "web-b"],
  "aggregate": [
    { "resource": "configmaps", "hard": "10", "used": "6", "status": "OK" },
    { "resource": "requests.cpu", "hard": "2", "used": "3100m", "status": "Exceeded" }
  ],
  "members": [
    {
      "namespace": "web-a",
      "resources": [
        { "resource": "configmaps", "hard": "10", "used": "6", "status": "OK" },
        { "resource": "requests.cpu", "hard": "2", "used": "3", "status": "Exceeded" }
      ],
      "exceededResources": ["requests.cpu"]
    },
    {
      "namespace": "web-b",
      "resources": [
        { "resource": "configmaps", "hard": "10", "used": "0", "status": "OK" },
        { "resource": "requests.cpu", "hard": "2", "used": "100m", "status": "OK" }
      ]
    }
  ],
  "incomplete": false
}
```

## Scopes

`spec.scopes` and `spec.scopeSelector` are honored exactly as in a real
reconciliation: pods are filtered with the same scope rules before usage is
summed. Invalid scope specs are rejected up front with `400`, using the same
validator as the CRQ admission webhook.
