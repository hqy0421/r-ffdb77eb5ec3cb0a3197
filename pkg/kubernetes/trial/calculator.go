// Package trial provides read-only trial ("dry-run") evaluation of a
// proposed ClusterResourceQuota spec against the live cluster.
//
// The package has two layers:
//
//   - Calculator holds the per-namespace usage aggregation logic shared by the
//     real reconciler and the trial service. It is fail-fast: the first read
//     error aborts the aggregation, matching the reconcile loop's semantics.
//     Scope filtering of pods is the caller's responsibility (the reconciler
//     emits events on invalid scopes; the trial must never emit events).
//   - Service runs a trial against a *proposed* spec without mutating anything
//     (no status writes, no quota changes, no events). It is fault-tolerant:
//     member read failures are captured per namespace/resource so confirmed
//     overages and unknowns stay distinguishable in the response.
package trial

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	quotav1alpha1 "github.com/powerhome/pac-quota-controller/api/v1alpha1"
	"github.com/powerhome/pac-quota-controller/pkg/kubernetes/objectcount"
	"github.com/powerhome/pac-quota-controller/pkg/kubernetes/pod"
	"github.com/powerhome/pac-quota-controller/pkg/kubernetes/services"
	"github.com/powerhome/pac-quota-controller/pkg/kubernetes/storage"
	"github.com/powerhome/pac-quota-controller/pkg/kubernetes/usage"
)

// NamespaceKinds enumerates the kinds of namespaced resources an aggregation
// requires listing. StorageClasses is true when any
// *.storageclass.storage.k8s.io/* key is present, so the caller knows to
// bucket PVCs by class once per namespace.
type NamespaceKinds struct {
	Pods           bool
	Services       bool
	PVCs           bool
	StorageClasses bool
}

// StepObservation is delivered to the optional step-metrics callback after
// each (namespace, resource) usage calculation.
type StepObservation struct {
	CRQName      string
	ResourceName corev1.ResourceName
	Step         string
	Elapsed      time.Duration
}

// CalculatorOptions parameterizes a Calculator. All fields are optional; the
// trial service passes none to stay free of steady-state metrics and event
// side effects.
type CalculatorOptions struct {
	// OnUnsupportedResource is invoked when the spec names a resource with
	// no calculator. The reconciler wires its unsupported-resource metric.
	OnUnsupportedResource func(corev1.ResourceName)
	// ObserveStep, when set, fires once per (namespace, resource) step with
	// its elapsed time. The reconciler wires the step-duration histogram.
	ObserveStep func(StepObservation)
	// AggregationTimer, when set, starts the timer surrounding a full
	// aggregation. Returning nil disables timing. The reconciler wires the
	// aggregation-duration histogram labeled by CRQ name.
	AggregationTimer func(crqName string) *prometheus.Timer
	// PodFilter, when set, scopes the listed pods to the CRQ's
	// scopes/scopeSelector after each namespace list. The reconciler wires
	// pod.FilterInScope; the trial service wires it directly. A non-nil
	// error aborts the aggregation like any other read error.
	PodFilter func(pods []corev1.Pod, crq *quotav1alpha1.ClusterResourceQuota) ([]corev1.Pod, error)
}

// Calculator computes resource usage for a CRQ spec. It is the single
// implementation shared by the reconcile loop (fail-fast) and the trial
// service (fault-tolerant), guaranteeing both paths measure usage identically.
type Calculator struct {
	client                client.Client
	objectCountCalculator *objectcount.ObjectCountCalculator
	logger                *zap.Logger
	opts                  CalculatorOptions
}

// NewCalculator builds a Calculator. objectCountCalculator may be nil, in
// which case a default one is created lazily on first object-count use.
func NewCalculator(
	c client.Client,
	objectCountCalculator *objectcount.ObjectCountCalculator,
	logger *zap.Logger,
	opts CalculatorOptions,
) *Calculator {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &Calculator{
		client:                c,
		objectCountCalculator: objectCountCalculator,
		logger:                logger.Named("quota-usage-calculator"),
		opts:                  opts,
	}
}

// Aggregate walks each namespace once, lists only the resource kinds the CRQ
// tracks, and computes per-resource usage off the in-memory slices. It is
// fail-fast: the first listing or calculation error is returned.
//
// Pods must already be scope-filtered by the caller.
func (c *Calculator) Aggregate(
	ctx context.Context,
	crq *quotav1alpha1.ClusterResourceQuota,
	namespaces []string,
) (quotav1alpha1.ResourceList, []quotav1alpha1.ResourceQuotaStatusByNamespace, error) {
	c.logger.Debug("Calculating resource usage", zap.String("crq_name", crq.Name))
	if c.opts.AggregationTimer != nil {
		if timer := c.opts.AggregationTimer(crq.Name); timer != nil {
			defer timer.ObserveDuration()
		}
	}

	totalUsage := make(quotav1alpha1.ResourceList, len(crq.Spec.Hard))
	usageByNamespace := make([]quotav1alpha1.ResourceQuotaStatusByNamespace, len(namespaces))
	kinds := c.ClassifyKindsNeeded(crq.Spec.Hard)

	for i, nsName := range namespaces {
		usageByNamespace[i] = quotav1alpha1.ResourceQuotaStatusByNamespace{
			Namespace: nsName,
			Status:    quotav1alpha1.ResourceQuotaStatus{Used: make(quotav1alpha1.ResourceList)},
		}

		pods, svcs, pvcs, err := c.ListNamespaceResources(ctx, nsName, kinds)
		if err != nil {
			return nil, nil, err
		}

		if c.opts.PodFilter != nil {
			pods, err = c.opts.PodFilter(pods, crq)
			if err != nil {
				return nil, nil, err
			}
		}

		// Scope filtering otherwise stays the caller's responsibility: the
		// reconciler wires it through PodFilter so invalid scopes can surface
		// as events; the trial service filters without any side effects.
		var pvcsByClass map[string][]corev1.PersistentVolumeClaim
		if kinds.StorageClasses {
			pvcsByClass = BucketPVCsByStorageClass(pvcs)
		}

		for resourceName := range crq.Spec.Hard {
			stepStart := time.Now()
			used, err := c.ComputeNamespaceResourceUsage(
				ctx, nsName, resourceName, pods, svcs, pvcs, pvcsByClass,
			)
			if c.opts.ObserveStep != nil {
				c.opts.ObserveStep(StepObservation{
					CRQName:      crq.Name,
					ResourceName: resourceName,
					Step:         c.AggregationStepForResource(resourceName),
					Elapsed:      time.Since(stepStart),
				})
			}
			if err != nil {
				return nil, nil, err
			}

			usageByNamespace[i].Status.Used[resourceName] = used
			q := totalUsage[resourceName]
			q.Add(used)
			totalUsage[resourceName] = q
		}
	}

	c.logger.Debug("Usage calculation finished.")
	return totalUsage, usageByNamespace, nil
}

// ClassifyKindsNeeded reports which resource kinds the given hard limits
// require listing.
func (c *Calculator) ClassifyKindsNeeded(hard quotav1alpha1.ResourceList) NamespaceKinds {
	var k NamespaceKinds
	for resourceName := range hard {
		k = k.Or(c.KindForResource(resourceName))
	}
	return k
}

// KindForResource reports which backing-object kind a single resource's usage
// is derived from. It is the single switch table ClassifyKindsNeeded and the
// trial's per-kind partial-failure handling share, so a new resource only ever
// teaches the codebase its backing kind once.
func (c *Calculator) KindForResource(resourceName corev1.ResourceName) NamespaceKinds {
	resourceStr := string(resourceName)
	switch {
	case usage.PodEligibleResources[resourceName]:
		return NamespaceKinds{Pods: true}
	case usage.ServiceResources[resourceName]:
		return NamespaceKinds{Services: true}
	case usage.PVCResources[resourceName]:
		return NamespaceKinds{PVCs: true}
	case c.IsComputeResource(resourceName):
		return NamespaceKinds{Pods: true}
	case strings.HasSuffix(resourceStr, ".storageclass.storage.k8s.io/requests.storage"),
		strings.HasSuffix(resourceStr, ".storageclass.storage.k8s.io/persistentvolumeclaims"):
		return NamespaceKinds{PVCs: true, StorageClasses: true}
	default:
		// Object-count resources (and unsupported keys) are read lazily inside
		// CalculateObjectCount; they need no prefetched kind list.
		return NamespaceKinds{}
	}
}

// Or unions two NamespaceKinds flagsets.
func (k NamespaceKinds) Or(other NamespaceKinds) NamespaceKinds {
	return NamespaceKinds{
		Pods:           k.Pods || other.Pods,
		Services:       k.Services || other.Services,
		PVCs:           k.PVCs || other.PVCs,
		StorageClasses: k.StorageClasses || other.StorageClasses,
	}
}

// PartialNamespaceResources holds the reads that succeeded for one namespace
// alongside per-kind errors. The trial path uses it so an unreadable kind only
// marks the resources derived from that kind as Unknown; resources backed by
// other kinds (and lazily listed object-count resources) stay assessable.
type PartialNamespaceResources struct {
	Pods       []corev1.Pod
	Services   []corev1.Service
	PVCs       []corev1.PersistentVolumeClaim
	KindErrors map[NamespaceKinds]error
}

// ListNamespaceResourcesPartial lists every requested kind independently: a
// failure listing one kind is recorded in KindErrors and the remaining kinds
// are still attempted. Contrast with ListNamespaceResources, the fail-fast
// variant the reconciler uses.
func (c *Calculator) ListNamespaceResourcesPartial(
	ctx context.Context,
	nsName string,
	kinds NamespaceKinds,
) *PartialNamespaceResources {
	out := &PartialNamespaceResources{KindErrors: map[NamespaceKinds]error{}}
	if kinds.Pods {
		list := &corev1.PodList{}
		if err := c.client.List(ctx, list, client.InNamespace(nsName)); err != nil {
			out.KindErrors[NamespaceKinds{Pods: true}] = fmt.Errorf("failed to list pods in namespace %s: %w", nsName, err)
		} else {
			out.Pods = list.Items
		}
	}
	if kinds.Services {
		list := &corev1.ServiceList{}
		if err := c.client.List(ctx, list, client.InNamespace(nsName)); err != nil {
			err = fmt.Errorf("failed to list services in namespace %s: %w", nsName, err)
			out.KindErrors[NamespaceKinds{Services: true}] = err
		} else {
			out.Services = list.Items
		}
	}
	if kinds.PVCs {
		list := &corev1.PersistentVolumeClaimList{}
		if err := c.client.List(ctx, list, client.InNamespace(nsName)); err != nil {
			out.KindErrors[NamespaceKinds{PVCs: true}] = fmt.Errorf("failed to list pvcs in namespace %s: %w", nsName, err)
		} else {
			out.PVCs = list.Items
		}
	}
	return out
}

// DependencyError returns the read error that prevents a resource derived from
// the given kind flagset from being assessed, or nil when every backing read
// succeeded. A resource may depend on multiple kinds (e.g. storage-class
// bucketing needs PVCs); any failed dependency makes it Unknown.
func (p *PartialNamespaceResources) DependencyError(kind NamespaceKinds) error {
	for failedKind, err := range p.KindErrors {
		if failedKind.Or(kind) == kind {
			return err
		}
	}
	return nil
}

// ListNamespaceResources lists only the requested kinds in the namespace.
func (c *Calculator) ListNamespaceResources(
	ctx context.Context,
	nsName string,
	kinds NamespaceKinds,
) ([]corev1.Pod, []corev1.Service, []corev1.PersistentVolumeClaim, error) {
	var pods []corev1.Pod
	var svcs []corev1.Service
	var pvcs []corev1.PersistentVolumeClaim

	if kinds.Pods {
		list := &corev1.PodList{}
		if err := c.client.List(ctx, list, client.InNamespace(nsName)); err != nil {
			return nil, nil, nil, fmt.Errorf("failed to list pods in namespace %s: %w", nsName, err)
		}
		pods = list.Items
	}
	if kinds.Services {
		list := &corev1.ServiceList{}
		if err := c.client.List(ctx, list, client.InNamespace(nsName)); err != nil {
			return nil, nil, nil, fmt.Errorf("failed to list services in namespace %s: %w", nsName, err)
		}
		svcs = list.Items
	}
	if kinds.PVCs {
		list := &corev1.PersistentVolumeClaimList{}
		if err := c.client.List(ctx, list, client.InNamespace(nsName)); err != nil {
			return nil, nil, nil, fmt.Errorf("failed to list pvcs in namespace %s: %w", nsName, err)
		}
		pvcs = list.Items
	}
	return pods, svcs, pvcs, nil
}

// BucketPVCsByStorageClass groups PVCs once per namespace so each
// storage-class resource lookup is O(1) instead of a full PVC scan.
func BucketPVCsByStorageClass(pvcs []corev1.PersistentVolumeClaim) map[string][]corev1.PersistentVolumeClaim {
	if len(pvcs) == 0 {
		return nil
	}
	buckets := make(map[string][]corev1.PersistentVolumeClaim, 4)
	for i := range pvcs {
		class := storage.PVCStorageClass(&pvcs[i])
		if class == "" {
			continue
		}
		buckets[class] = append(buckets[class], pvcs[i])
	}
	return buckets
}

// ComputeNamespaceResourceUsage calculates a single resource's usage from the
// prefetched in-memory slices.
func (c *Calculator) ComputeNamespaceResourceUsage(
	ctx context.Context,
	nsName string,
	resourceName corev1.ResourceName,
	pods []corev1.Pod,
	svcs []corev1.Service,
	pvcs []corev1.PersistentVolumeClaim,
	pvcsByClass map[string][]corev1.PersistentVolumeClaim,
) (resource.Quantity, error) {
	switch resourceName {
	case corev1.ResourceRequestsCPU,
		corev1.ResourceRequestsMemory,
		corev1.ResourceLimitsCPU,
		corev1.ResourceLimitsMemory,
		corev1.ResourcePods:
		return pod.CalculateUsageFromPods(pods, resourceName), nil
	case corev1.ResourceRequestsStorage:
		return storage.CalculateStorageUsageFromPVCs(pvcs, resourceName), nil
	case usage.ResourcePersistentVolumeClaims:
		return storage.CalculatePVCCountUsageFromPVCs(pvcs), nil
	case usage.ResourceServices,
		usage.ResourceServicesLoadBalancers,
		usage.ResourceServicesNodePorts:
		return services.CalculateUsageFromServices(svcs, resourceName), nil
	}

	resourceStr := string(resourceName)
	if class, ok := strings.CutSuffix(resourceStr, ".storageclass.storage.k8s.io/requests.storage"); ok {
		return storage.CalculateStorageUsageFromPVCs(pvcsByClass[class], corev1.ResourceRequestsStorage), nil
	}
	if class, ok := strings.CutSuffix(resourceStr, ".storageclass.storage.k8s.io/persistentvolumeclaims"); ok {
		return *resource.NewQuantity(int64(len(pvcsByClass[class])), resource.DecimalSI), nil
	}

	if c.IsComputeResource(resourceName) {
		return pod.CalculateUsageFromPods(pods, resourceName), nil
	}
	return c.CalculateObjectCount(ctx, nsName, resourceName)
}

// AggregationStepForResource labels the aggregation step for a resource,
// matching the reconciler's metric buckets.
func (c *Calculator) AggregationStepForResource(resourceName corev1.ResourceName) string {
	switch resourceName {
	case corev1.ResourceRequestsCPU,
		corev1.ResourceRequestsMemory,
		corev1.ResourceLimitsCPU,
		corev1.ResourceLimitsMemory,
		corev1.ResourcePods:
		return "compute"
	case corev1.ResourceRequestsStorage:
		return "storage"
	case usage.ResourceServices, usage.ResourceServicesLoadBalancers, usage.ResourceServicesNodePorts:
		return "services"
	default:
		if c.IsComputeResource(resourceName) {
			return "compute_extended"
		}
		return "object_count"
	}
}

// CalculateObjectCount calculates the usage for object count quotas.
func (c *Calculator) CalculateObjectCount(
	ctx context.Context, ns string, resourceName corev1.ResourceName,
) (resource.Quantity, error) {
	if !usage.ObjectCountResources[resourceName] {
		// CRQ tracks a resource we have no calculator for (typo or unsupported
		// kind). Return zero to keep the rest of the aggregation working, but
		// emit a Warn plus the optional callback so operators can detect the
		// silent admit.
		if c.opts.OnUnsupportedResource != nil {
			c.opts.OnUnsupportedResource(resourceName)
		}
		c.logger.Warn("Unsupported resource in CRQ; reporting zero usage",
			zap.Stringer("resource", resourceName),
			zap.String("namespace", ns),
		)
		return resource.MustParse("0"), nil
	}

	calc := c.objectCountCalculator
	if calc == nil {
		calc = objectcount.NewObjectCountCalculator(c.client, c.logger)
	}
	objectCount, err := calc.CalculateUsage(ctx, ns, resourceName)
	if err != nil {
		c.logger.Error("Failed to calculate object count usage",
			zap.Error(err), zap.Stringer("resource", resourceName), zap.String("namespace", ns))
		return resource.Quantity{}, err
	}
	return objectCount, nil
}

// IsComputeResource determines if a resource type should be calculated using
// the compute calculator. This includes standard compute resources and
// extended resources (hugepages, GPUs, etc.).
func (c *Calculator) IsComputeResource(resourceName corev1.ResourceName) bool {
	resourceStr := string(resourceName)

	// Standard compute resources (already handled in the switch above, but
	// included for completeness).
	switch resourceName {
	case corev1.ResourceRequestsCPU, corev1.ResourceRequestsMemory, corev1.ResourceLimitsCPU, corev1.ResourceLimitsMemory,
		corev1.ResourceRequestsEphemeralStorage, corev1.ResourceLimitsEphemeralStorage:
		return true
	}

	// Hugepages resources follow the pattern "hugepages-<size>".
	if strings.HasPrefix(resourceStr, "hugepages-") {
		return true
	}

	// Extended resources start with request.
	if strings.HasPrefix(resourceStr, "requests.") {
		return true
	}

	return false
}
