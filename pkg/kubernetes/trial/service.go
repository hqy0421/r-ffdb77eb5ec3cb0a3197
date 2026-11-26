package trial

import (
	"context"
	"fmt"
	"sort"

	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	quotav1alpha1 "github.com/powerhome/pac-quota-controller/api/v1alpha1"
	"github.com/powerhome/pac-quota-controller/pkg/kubernetes/objectcount"
	"github.com/powerhome/pac-quota-controller/pkg/kubernetes/pod"
	"github.com/powerhome/pac-quota-controller/pkg/kubernetes/quota"
)

// ResourceTrialStatus classifies a single (namespace or aggregate) resource
// measurement against the proposed hard limit.
type ResourceTrialStatus string

const (
	// ResourceTrialOK means usage was read successfully and fits within hard.
	ResourceTrialOK ResourceTrialStatus = "OK"
	// ResourceTrialExceeded means usage was read successfully and is
	// strictly greater than hard. This verdict is certain even when other
	// members' reads failed.
	ResourceTrialExceeded ResourceTrialStatus = "Exceeded"
	// ResourceTrialUnknown means at least one member's usage for this
	// resource could not be read, so an overage cannot be confirmed or ruled
	// out. If the confirmed partial aggregate already exceeds hard, the
	// status is Exceeded instead.
	ResourceTrialUnknown ResourceTrialStatus = "Unknown"
)

// ResourceTrial is the verdict for one resource, either aggregated across all
// selected members or for one member.
type ResourceTrial struct {
	// Resource is the hard-limit key (e.g. pods, requests.cpu, configmaps).
	Resource corev1.ResourceName `json:"resource"`
	// Hard is the proposed limit being evaluated.
	Hard string `json:"hard"`
	// Used is the observed usage. At the member level it is "0" for an
	// Unknown entry because nothing for that member could be counted; at
	// the aggregate level it is the sum of the readable members only.
	Used string `json:"used"`
	// Status is OK, Exceeded, or Unknown (see type docs).
	Status ResourceTrialStatus `json:"status"`
}

// MemberTrial is the verdict for one selected namespace ("member").
type MemberTrial struct {
	// Namespace is the member namespace name.
	Namespace string `json:"namespace"`
	// Resources holds one verdict per proposed hard-limit key.
	Resources []ResourceTrial `json:"resources"`
	// ExceededResources lists the resource keys this member confirmed usage
	// over the proposed limit for. Convenience filter over Resources.
	ExceededResources []corev1.ResourceName `json:"exceededResources,omitempty"`
	// UnknownResources lists the resource keys whose usage for this member
	// could not be read. Convenience filter over Resources.
	UnknownResources []corev1.ResourceName `json:"unknownResources,omitempty"`
	// ReadErrors are the raw read failures that produced Unknown entries.
	ReadErrors []ReadError `json:"readErrors,omitempty"`
}

// ReadError records one failed member read precisely enough to retry or
// investigate without re-running the whole trial.
type ReadError struct {
	// Namespace whose read failed.
	Namespace string `json:"namespace"`
	// Resource is the proposed hard-limit key being calculated when the
	// read failed. A single backing-object list failure (e.g. the Pod list
	// call) is attributed to every resource that depends on it.
	Resource corev1.ResourceName `json:"resource"`
	// Message is the underlying error text.
	Message string `json:"message"`
}

// Result is the complete trial outcome. It never reflects a write: the trial
// does not update CRQ status, change enforced quota, or emit events.
type Result struct {
	// NamespaceSelector is echoed back from the proposed spec for context.
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector,omitempty"`
	// SelectedNamespaces are the members the proposed selector resolves to
	// after exclusions, sorted.
	SelectedNamespaces []string `json:"selectedNamespaces"`
	// Aggregate holds one verdict per proposed hard-limit key across all
	// members. Exceeded entries are the resources that would be over limit
	// if the proposal took effect.
	Aggregate []ResourceTrial `json:"aggregate"`
	// Members holds one verdict per selected namespace, sorted by name.
	Members []MemberTrial `json:"members"`
	// Incomplete is true when at least one member read failed. Exceeded
	// verdicts remain trustworthy; anything reported Unknown could not be
	// assessed and is listed in ReadErrors.
	Incomplete bool `json:"incomplete"`
	// ReadErrors is the deduplicated union of every member read failure.
	ReadErrors []ReadError `json:"readErrors,omitempty"`
}

// ExceededResourceNames returns the proposed hard-limit keys whose aggregate
// usage is confirmed over the new limit.
func (r *Result) ExceededResourceNames() []corev1.ResourceName {
	return resourceNamesByStatus(r.Aggregate, ResourceTrialExceeded)
}

// UnknownResourceNames returns the proposed hard-limit keys whose aggregate
// verdict is Unknown because some member could not be read.
func (r *Result) UnknownResourceNames() []corev1.ResourceName {
	return resourceNamesByStatus(r.Aggregate, ResourceTrialUnknown)
}

// AffectedMembers returns the names of members that confirmed-exceed the
// proposed limit on at least one resource.
func (r *Result) AffectedMembers() []string {
	names := make([]string, 0, len(r.Members))
	for _, m := range r.Members {
		if len(m.ExceededResources) > 0 {
			names = append(names, m.Namespace)
		}
	}
	return names
}

// UnknownMembers returns the names of members with at least one unreadable
// resource.
func (r *Result) UnknownMembers() []string {
	names := make([]string, 0, len(r.Members))
	for _, m := range r.Members {
		if len(m.UnknownResources) > 0 {
			names = append(names, m.Namespace)
		}
	}
	return names
}

func resourceNamesByStatus(trials []ResourceTrial, want ResourceTrialStatus) []corev1.ResourceName {
	names := make([]corev1.ResourceName, 0, len(trials))
	for _, t := range trials {
		if t.Status == want {
			names = append(names, t.Resource)
		}
	}
	return names
}

// Service evaluates a proposed CRQ spec against the live cluster without
// mutating anything.
type Service struct {
	client       client.Client
	calculator   *Calculator
	logger       *zap.Logger
	excluded     map[string]struct{}
	excludeLabel string
}

// NewService builds a trial Service. excluded namespaces and the exclusion
// label key mirror the reconciler's configuration so trials and real
// reconciliation select exactly the same members.
func NewService(
	c client.Client,
	objectCountCalculator *objectcount.ObjectCountCalculator,
	logger *zap.Logger,
	excludedNamespaces []string,
	excludeNamespaceLabelKey string,
) *Service {
	if logger == nil {
		logger = zap.NewNop()
	}
	excluded := make(map[string]struct{}, len(excludedNamespaces))
	for _, ns := range excludedNamespaces {
		excluded[ns] = struct{}{}
	}
	// No metric/event hooks: a trial must be indistinguishable from a pure
	// read to every controller subsystem outside this package. Scope
	// filtering is invoked explicitly in Evaluate so a backing-list failure
	// can be downgraded to per-member Unknown entries instead of failing the
	// whole trial.
	calculator := NewCalculator(c, objectCountCalculator, logger, CalculatorOptions{})
	return &Service{
		client:       c,
		calculator:   calculator,
		logger:       logger.Named("crq-trial"),
		excluded:     excluded,
		excludeLabel: excludeNamespaceLabelKey,
	}
}

// Evaluate runs the trial. Selector/namespace-list errors that prevent member
// resolution are returned; per-member read failures do not fail the call but
// mark the result Incomplete with Unknown entries.
func (s *Service) Evaluate(
	ctx context.Context,
	proposed *quotav1alpha1.ClusterResourceQuota,
) (*Result, error) {
	if proposed == nil {
		return nil, fmt.Errorf("proposed ClusterResourceQuota is nil")
	}
	if proposed.Spec.NamespaceSelector == nil {
		return nil, fmt.Errorf("proposed ClusterResourceQuota %q: spec.namespaceSelector is required", proposed.Name)
	}
	if len(proposed.Spec.Hard) == 0 {
		return nil, fmt.Errorf(
			"proposed ClusterResourceQuota %q: spec.hard must contain at least one resource",
			proposed.Name)
	}

	// Validate scope semantics up front using the same rules as the CRQ
	// admission webhook, so a bad proposal fails loudly instead of producing
	// per-namespace scope errors. FilterInScope only evaluates pods, so on an
	// empty cluster it would never surface an unknown scope.
	if _, err := quota.ValidateScopeSpec(proposed); err != nil {
		return nil, fmt.Errorf("invalid scope selector: %w", err)
	}

	namespaces, err := s.selectNamespaces(ctx, proposed.Spec.NamespaceSelector)
	if err != nil {
		return nil, err
	}

	result := &Result{
		NamespaceSelector:  proposed.Spec.NamespaceSelector,
		SelectedNamespaces: namespaces,
		Aggregate:          make([]ResourceTrial, 0, len(proposed.Spec.Hard)),
		Members:            make([]MemberTrial, 0, len(namespaces)),
	}

	// Deterministic resource ordering for both the aggregate and members.
	resourceNames := make([]corev1.ResourceName, 0, len(proposed.Spec.Hard))
	for name := range proposed.Spec.Hard {
		resourceNames = append(resourceNames, name)
	}
	sort.Slice(resourceNames, func(i, j int) bool { return resourceNames[i] < resourceNames[j] })

	kinds := s.calculator.ClassifyKindsNeeded(proposed.Spec.Hard)

	// confirmedTotal accumulates only what was read successfully.
	confirmedTotal := make(map[corev1.ResourceName]resource.Quantity, len(resourceNames))
	// unknownTotal marks resources with at least one failed member read.
	unknownTotal := make(map[corev1.ResourceName]bool)
	// Error dedup: identical (namespace, resource, message) is reported once.
	seenErrors := map[ReadError]bool{}

	for _, nsName := range namespaces {
		member := MemberTrial{Namespace: nsName, Resources: make([]ResourceTrial, 0, len(resourceNames))}

		// Read each backing kind independently so one unreadable kind only
		// makes the resources derived from it Unknown; object-count resources
		// with their own lazy List stay assessable.
		partial := s.calculator.ListNamespaceResourcesPartial(ctx, nsName, kinds)
		if partial.DependencyError(NamespaceKinds{Pods: true}) == nil {
			// Side-effect-free scope filtering; an invalid scope was already
			// rejected up front by the Evaluate pre-check. A filter failure
			// still keeps whatever pods were returned, but poisons the Pod
			// dependency so every pod-derived resource reports Unknown.
			filteredPods, filterErr := pod.FilterInScope(partial.Pods, proposed.Spec.Scopes, proposed.Spec.ScopeSelector)
			partial.Pods = filteredPods
			if filterErr != nil {
				partial.KindErrors[NamespaceKinds{Pods: true}] = fmt.Errorf(
					"failed to filter pods by scope in namespace %s: %w", nsName, filterErr)
			}
		}
		var pvcsByClass map[string][]corev1.PersistentVolumeClaim
		if depErr := partial.DependencyError(NamespaceKinds{PVCs: true}); depErr == nil && kinds.StorageClasses {
			pvcsByClass = BucketPVCsByStorageClass(partial.PVCs)
		}

		for _, resourceName := range resourceNames {
			hard := proposed.Spec.Hard[resourceName]
			if depErr := partial.DependencyError(s.calculator.KindForResource(resourceName)); depErr != nil {
				// The backing-object list this resource depends on failed, so
				// its usage for this member is unknowable.
				s.markUnknown(&member, result, seenErrors, unknownTotal, nsName, resourceName, hard, depErr)
				continue
			}

			used, err := s.calculator.ComputeNamespaceResourceUsage(
				ctx, nsName, resourceName, partial.Pods, partial.Services, partial.PVCs, pvcsByClass,
			)
			if err != nil {
				s.markUnknown(&member, result, seenErrors, unknownTotal, nsName, resourceName, hard, err)
				continue
			}

			member.Resources = append(member.Resources, ResourceTrial{
				Resource: resourceName,
				Hard:     hard.String(),
				Used:     used.String(),
				Status:   compareUsage(used, hard),
			})
			if member.Resources[len(member.Resources)-1].Status == ResourceTrialExceeded {
				member.ExceededResources = append(member.ExceededResources, resourceName)
			}
			total := confirmedTotal[resourceName]
			total.Add(used)
			confirmedTotal[resourceName] = total
		}

		sort.Slice(member.Resources, func(i, j int) bool {
			return member.Resources[i].Resource < member.Resources[j].Resource
		})
		result.Members = append(result.Members, member)
	}

	for _, resourceName := range resourceNames {
		hard := proposed.Spec.Hard[resourceName]
		used, ok := confirmedTotal[resourceName]
		if !ok {
			// No member contributed a reading (all Unknown or no members):
			// render the zero in hard's format so consumers see a familiar
			// unit rather than the empty string a zero Quantity produces.
			used = zeroInFormat(hard)
		}
		status := ResourceTrialOK
		if unknownTotal[resourceName] {
			status = ResourceTrialUnknown
		}
		// A confirmed overage is certain regardless of unreadable members.
		if used.Cmp(hard) > 0 {
			status = ResourceTrialExceeded
		}
		result.Aggregate = append(result.Aggregate, ResourceTrial{
			Resource: resourceName,
			Hard:     hard.String(),
			Used:     used.String(),
			Status:   status,
		})
	}

	result.Incomplete = len(result.ReadErrors) > 0
	return result, nil
}

// selectNamespaces resolves the proposed selector to the same member set the
// reconciler would reconcile, applying the same exclusions.
func (s *Service) selectNamespaces(
	ctx context.Context,
	selectorSpec *metav1.LabelSelector,
) ([]string, error) {
	selector, err := metav1.LabelSelectorAsSelector(selectorSpec)
	if err != nil {
		return nil, fmt.Errorf("failed to create selector from proposed spec: %w", err)
	}

	namespaceList := &corev1.NamespaceList{}
	if err := s.client.List(ctx, namespaceList, &client.ListOptions{LabelSelector: selector}); err != nil {
		return nil, fmt.Errorf("failed to list namespaces for proposed selector: %w", err)
	}

	selected := make([]string, 0, len(namespaceList.Items))
	for _, ns := range namespaceList.Items {
		if _, excluded := s.excluded[ns.Name]; excluded {
			continue
		}
		if s.excludeLabel != "" {
			if _, hasLabel := ns.Labels[s.excludeLabel]; hasLabel {
				continue
			}
		}
		selected = append(selected, ns.Name)
	}
	sort.Strings(selected)
	return selected, nil
}

func (s *Service) markUnknown(
	member *MemberTrial,
	result *Result,
	seen map[ReadError]bool,
	unknownTotal map[corev1.ResourceName]bool,
	nsName string,
	resourceName corev1.ResourceName,
	hard resource.Quantity,
	err error,
) {
	member.Resources = append(member.Resources, ResourceTrial{
		Resource: resourceName,
		Hard:     hard.String(),
		Used:     "0",
		Status:   ResourceTrialUnknown,
	})
	member.UnknownResources = append(member.UnknownResources, resourceName)
	unknownTotal[resourceName] = true

	readErr := ReadError{Namespace: nsName, Resource: resourceName, Message: err.Error()}
	member.ReadErrors = append(member.ReadErrors, readErr)
	if !seen[readErr] {
		seen[readErr] = true
		result.ReadErrors = append(result.ReadErrors, readErr)
	}
	s.logger.Warn("Trial read failed; reporting Unknown for member resource",
		zap.String("namespace", nsName),
		zap.Stringer("resource", resourceName),
		zap.Error(err))
}

// compareUsage classifies a confirmed usage reading against the proposed hard.
func compareUsage(used, hard resource.Quantity) ResourceTrialStatus {
	if used.Cmp(hard) > 0 {
		return ResourceTrialExceeded
	}
	return ResourceTrialOK
}

// zeroInFormat returns a zero quantity using hard's number format, so a
// missing aggregate renders as "0"/"0Gi" instead of an empty string.
func zeroInFormat(hard resource.Quantity) resource.Quantity {
	q := resource.Quantity{Format: hard.Format}
	return q
}
