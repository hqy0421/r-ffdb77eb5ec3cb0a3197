package trial

import (
	"context"
	"errors"
	"sort"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/zap"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	quotav1alpha1 "github.com/powerhome/pac-quota-controller/api/v1alpha1"
	"github.com/powerhome/pac-quota-controller/pkg/kubernetes/usage"
)

const (
	teamLabel    = "team"
	excludeLabel = "pac-quota-controller.powerapp.cloud/exclude"
)

func trialScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	Expect(corev1.AddToScheme(s)).To(Succeed())
	Expect(appsv1.AddToScheme(s)).To(Succeed())
	Expect(batchv1.AddToScheme(s)).To(Succeed())
	Expect(autoscalingv1.AddToScheme(s)).To(Succeed())
	Expect(networkingv1.AddToScheme(s)).To(Succeed())
	Expect(quotav1alpha1.AddToScheme(s)).To(Succeed())
	return s
}

func newFakeClient(objs ...client.Object) client.Client {
	return fake.NewClientBuilder().WithScheme(trialScheme()).WithObjects(objs...).Build()
}

func nsWithLabels(name string, labels map[string]string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
}

func runningPod(ns, name, cpuReq, memReq string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse(cpuReq),
					corev1.ResourceMemory: resource.MustParse(memReq),
				},
			},
		}}},
	}
}

func proposedCRQ(name string, hard quotav1alpha1.ResourceList) *quotav1alpha1.ClusterResourceQuota {
	return &quotav1alpha1.ClusterResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: quotav1alpha1.ClusterResourceQuotaSpec{
			Hard: hard,
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{teamLabel: "trial"},
			},
		},
	}
}

func newService(c client.Client, excluded ...string) *Service {
	return NewService(c, nil, zap.NewNop(), excluded, excludeLabel)
}

func aggregateByResource(result *Result) map[corev1.ResourceName]ResourceTrial {
	out := make(map[corev1.ResourceName]ResourceTrial, len(result.Aggregate))
	for _, t := range result.Aggregate {
		out[t.Resource] = t
	}
	return out
}

func memberByName(result *Result, name string) MemberTrial {
	for _, m := range result.Members {
		if m.Namespace == name {
			return m
		}
	}
	Fail("member not found: " + name)
	return MemberTrial{}
}

var _ = Describe("Trial Service", func() {
	var ctx context.Context

	BeforeEach(func() {
		ctx = context.Background()
	})

	Describe("Evaluate happy path", func() {
		It("reports OK when all members fit within the proposed limits", func() {
			c := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				nsWithLabels("ns-b", map[string]string{teamLabel: "trial"}),
				runningPod("ns-a", "p1", "250m", "1Gi"),
				runningPod("ns-b", "p2", "250m", "1Gi"),
			)
			svc := newService(c)

			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourcePods:           resource.MustParse("10"),
				corev1.ResourceRequestsCPU:    resource.MustParse("4"),
				corev1.ResourceRequestsMemory: resource.MustParse("8Gi"),
			}))

			Expect(err).NotTo(HaveOccurred())
			Expect(result.Incomplete).To(BeFalse())
			Expect(result.SelectedNamespaces).To(Equal([]string{"ns-a", "ns-b"}))
			agg := aggregateByResource(result)
			Expect(agg[corev1.ResourcePods].Status).To(Equal(ResourceTrialOK))
			Expect(agg[corev1.ResourcePods].Used).To(Equal("2"))
			Expect(agg[corev1.ResourceRequestsCPU].Status).To(Equal(ResourceTrialOK))
			Expect(agg[corev1.ResourceRequestsCPU].Used).To(Equal("500m"))
			Expect(agg[corev1.ResourceRequestsMemory].Used).To(Equal("2Gi"))
			Expect(result.AffectedMembers()).To(BeEmpty())
			Expect(result.ExceededResourceNames()).To(BeEmpty())
		})

		It("flags the over-limit resource and every member individually over limit", func() {
			c := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				nsWithLabels("ns-b", map[string]string{teamLabel: "trial"}),
				runningPod("ns-a", "p1", "1", "1Gi"),
				runningPod("ns-b", "p2", "500m", "1Gi"),
			)
			svc := newService(c)

			// New cpu cap of 1: ns-a alone (1) fits, but the aggregate (1.5) exceeds.
			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourceRequestsCPU: resource.MustParse("1"),
				corev1.ResourcePods:        resource.MustParse("10"),
			}))

			Expect(err).NotTo(HaveOccurred())
			agg := aggregateByResource(result)
			Expect(agg[corev1.ResourceRequestsCPU].Status).To(Equal(ResourceTrialExceeded))
			Expect(agg[corev1.ResourceRequestsCPU].Hard).To(Equal("1"))
			Expect(agg[corev1.ResourceRequestsCPU].Used).To(Equal("1500m"))
			Expect(agg[corev1.ResourcePods].Status).To(Equal(ResourceTrialOK))
			Expect(result.ExceededResourceNames()).To(ContainElement(corev1.ResourceRequestsCPU))

			// Per-member: ns-a's single pod at 1 is at the limit (OK), ns-b at
			// 500m is OK too — the violation only appears at the aggregate.
			Expect(memberByName(result, "ns-a").ExceededResources).To(BeEmpty())
			Expect(memberByName(result, "ns-b").ExceededResources).To(BeEmpty())
		})

		It("flags the individual member whose own usage exceeds the proposed cap", func() {
			c := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				nsWithLabels("ns-b", map[string]string{teamLabel: "trial"}),
				runningPod("ns-a", "p1", "3", "1Gi"),
				runningPod("ns-b", "p2", "100m", "1Gi"),
			)
			svc := newService(c)

			// Per-member cap semantics: the proposed aggregate limit of 2 is
			// exceeded by ns-a (3) even though the aggregate would be 3.1.
			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourceRequestsCPU: resource.MustParse("2"),
			}))

			Expect(err).NotTo(HaveOccurred())
			Expect(result.AffectedMembers()).To(Equal([]string{"ns-a"}))
			memberA := memberByName(result, "ns-a")
			Expect(memberA.ExceededResources).To(ContainElement(corev1.ResourceRequestsCPU))
			Expect(memberA.Resources[0].Status).To(Equal(ResourceTrialExceeded))
			Expect(memberByName(result, "ns-b").ExceededResources).To(BeEmpty())
			Expect(result.ExceededResourceNames()).To(ContainElement(corev1.ResourceRequestsCPU))
		})
	})

	Describe("Evaluate with read failures", func() {
		It("marks the result incomplete and distinguishes confirmed exceed from unknown", func() {
			base := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				nsWithLabels("ns-b", map[string]string{teamLabel: "trial"}),
				nsWithLabels("ns-c", map[string]string{teamLabel: "trial"}),
				runningPod("ns-a", "p1", "3", "1Gi"), // confirmed over the cap of 2
				runningPod("ns-c", "p3", "100m", "1Gi"),
			)
			// ns-b's Pod list always fails.
			c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
				List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*corev1.PodList); ok {
						for _, o := range opts {
							if inNS, ok := o.(client.InNamespace); ok && string(inNS) == "ns-b" {
								return errors.New("apiserver gone fishing")
							}
						}
					}
					return w.List(ctx, list, opts...)
				},
			})
			svc := newService(c)

			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourceRequestsCPU: resource.MustParse("2"),
				corev1.ResourcePods:        resource.MustParse("10"),
			}))

			Expect(err).NotTo(HaveOccurred())
			Expect(result.Incomplete).To(BeTrue())

			// CPU: ns-a confirmed-over at 3, ns-b unknown, ns-c ok at 100m.
			agg := aggregateByResource(result)
			Expect(agg[corev1.ResourceRequestsCPU].Status).To(Equal(ResourceTrialExceeded),
				"a confirmed overage stays Exceeded even with an unreadable member")
			Expect(agg[corev1.ResourceRequestsCPU].Used).To(Equal("3100m"))
			Expect(agg[corev1.ResourcePods].Status).To(Equal(ResourceTrialUnknown),
				"pod count can't be confirmed while ns-b is unreadable")
			Expect(agg[corev1.ResourcePods].Used).To(Equal("2"))

			// Member-level distinction.
			memberB := memberByName(result, "ns-b")
			Expect(memberB.UnknownResources).To(ContainElements(
				corev1.ResourceRequestsCPU, corev1.ResourcePods))
			Expect(memberB.ExceededResources).To(BeEmpty())
			Expect(memberB.ReadErrors).To(HaveLen(2))
			Expect(memberB.ReadErrors[0].Namespace).To(Equal("ns-b"))
			Expect(memberB.ReadErrors[0].Message).To(ContainSubstring("gone fishing"))
			Expect(memberByName(result, "ns-a").UnknownResources).To(BeEmpty())

			Expect(result.UnknownMembers()).To(Equal([]string{"ns-b"}))
			Expect(result.AffectedMembers()).To(Equal([]string{"ns-a"}))
			Expect(result.ReadErrors).To(HaveLen(2))
		})

		It("reports Unknown (not Exceeded) when the only failing member could itself be over limit", func() {
			base := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				nsWithLabels("ns-b", map[string]string{teamLabel: "trial"}),
				runningPod("ns-a", "p1", "500m", "1Gi"),
			)
			c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
				List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*corev1.PodList); ok {
						for _, o := range opts {
							if inNS, ok := o.(client.InNamespace); ok && string(inNS) == "ns-b" {
								return errors.New("boom")
							}
						}
					}
					return w.List(ctx, list, opts...)
				},
			})
			svc := newService(c)

			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourceRequestsCPU: resource.MustParse("1"),
			}))

			Expect(err).NotTo(HaveOccurred())
			agg := aggregateByResource(result)
			Expect(agg[corev1.ResourceRequestsCPU].Status).To(Equal(ResourceTrialUnknown))
			Expect(agg[corev1.ResourceRequestsCPU].Used).To(Equal("500m"))
			Expect(result.ExceededResourceNames()).To(BeEmpty())
			Expect(result.UnknownResourceNames()).To(ContainElement(corev1.ResourceRequestsCPU))
		})

		It("only marks resources dependent on the failed list kind as Unknown", func() {
			base := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cm1", Namespace: "ns-a"}},
				runningPod("ns-a", "p1", "1", "1Gi"),
			)
			// Pod listing fails; configmap listing still works.
			c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
				List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*corev1.PodList); ok {
						return errors.New("pod list denied")
					}
					return w.List(ctx, list, opts...)
				},
			})
			svc := newService(c)

			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourceRequestsCPU: resource.MustParse("4"),
				usage.ResourceConfigMaps:   resource.MustParse("5"),
			}))

			Expect(err).NotTo(HaveOccurred())
			Expect(result.Incomplete).To(BeTrue())
			agg := aggregateByResource(result)
			Expect(agg[corev1.ResourceRequestsCPU].Status).To(Equal(ResourceTrialUnknown))
			Expect(agg[usage.ResourceConfigMaps].Status).To(Equal(ResourceTrialOK))
			Expect(agg[usage.ResourceConfigMaps].Used).To(Equal("1"))
			member := memberByName(result, "ns-a")
			Expect(member.UnknownResources).To(ContainElement(corev1.ResourceRequestsCPU))
			Expect(member.UnknownResources).NotTo(ContainElement(usage.ResourceConfigMaps))
		})

		It("returns an error when namespace resolution itself fails", func() {
			base := newFakeClient()
			c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
				List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
					if _, ok := list.(*corev1.NamespaceList); ok {
						return errors.New("namespace list boom")
					}
					return w.List(ctx, list)
				},
			})
			svc := newService(c)

			_, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourcePods: resource.MustParse("1"),
			}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to list namespaces"))
		})
	})

	Describe("member selection and exclusions", func() {
		It("applies the exclusion label and the static exclusion list exactly like the reconciler", func() {
			c := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				nsWithLabels("ns-b", map[string]string{teamLabel: "trial", excludeLabel: "true"}),
				nsWithLabels("ns-c", map[string]string{teamLabel: "trial"}),
				nsWithLabels("ns-other", map[string]string{teamLabel: "other"}),
				runningPod("ns-a", "p1", "1", "1Gi"),
				runningPod("ns-b", "p2", "1", "1Gi"),
				runningPod("ns-c", "p3", "1", "1Gi"),
			)
			svc := NewService(c, nil, zap.NewNop(), []string{"ns-c"}, excludeLabel)

			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourceRequestsCPU: resource.MustParse("10"),
			}))

			Expect(err).NotTo(HaveOccurred())
			Expect(result.SelectedNamespaces).To(Equal([]string{"ns-a"}))
			Expect(result.Members).To(HaveLen(1))
		})

		It("handles a selector matching no namespaces", func() {
			c := newFakeClient(nsWithLabels("lonely", map[string]string{teamLabel: "other"}))
			svc := newService(c)

			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourcePods: resource.MustParse("1"),
			}))

			Expect(err).NotTo(HaveOccurred())
			Expect(result.SelectedNamespaces).To(BeEmpty())
			Expect(result.Members).To(BeEmpty())
			agg := aggregateByResource(result)
			Expect(agg[corev1.ResourcePods].Status).To(Equal(ResourceTrialOK))
			Expect(agg[corev1.ResourcePods].Used).To(Equal("0"))
		})
	})

	Describe("proposal validation", func() {
		It("rejects a nil proposal", func() {
			svc := newService(newFakeClient())
			_, err := svc.Evaluate(ctx, nil)
			Expect(err).To(MatchError(ContainSubstring("nil")))
		})

		It("rejects a missing namespace selector", func() {
			svc := newService(newFakeClient())
			bad := proposedCRQ("q", quotav1alpha1.ResourceList{corev1.ResourcePods: resource.MustParse("1")})
			bad.Spec.NamespaceSelector = nil
			_, err := svc.Evaluate(ctx, bad)
			Expect(err).To(MatchError(ContainSubstring("namespaceSelector is required")))
		})

		It("rejects empty hard limits", func() {
			svc := newService(newFakeClient())
			bad := proposedCRQ("q", quotav1alpha1.ResourceList{})
			_, err := svc.Evaluate(ctx, bad)
			Expect(err).To(MatchError(ContainSubstring("spec.hard")))
		})

		It("rejects a malformed label selector", func() {
			svc := newService(newFakeClient())
			bad := proposedCRQ("q", quotav1alpha1.ResourceList{corev1.ResourcePods: resource.MustParse("1")})
			bad.Spec.NamespaceSelector = &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: "team", Operator: "NotAnOperator"},
				},
			}
			_, err := svc.Evaluate(ctx, bad)
			Expect(err).To(MatchError(ContainSubstring("failed to create selector")))
		})

		It("rejects an unknown scope even when no pods exist", func() {
			c := newFakeClient(nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}))
			svc := newService(c)
			bad := proposedCRQ("q", quotav1alpha1.ResourceList{corev1.ResourcePods: resource.MustParse("1")})
			bad.Spec.Scopes = []corev1.ResourceQuotaScope{corev1.ResourceQuotaScope("Bogus")}
			_, err := svc.Evaluate(ctx, bad)
			Expect(err).To(MatchError(ContainSubstring("invalid scope selector")))
		})
	})

	Describe("scopes and supported resource kinds", func() {
		It("applies pod scopes when measuring usage", func() {
			ads := int64(300)
			c := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				&corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "terminating", Namespace: "ns-a"},
					Status:     corev1.PodStatus{Phase: corev1.PodRunning},
					Spec: corev1.PodSpec{
						ActiveDeadlineSeconds: &ads,
						Containers: []corev1.Container{{
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
							},
						}},
					},
				},
				runningPod("ns-a", "steady", "1", "1Gi"),
			)
			svc := newService(c)
			proposal := proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourcePods:        resource.MustParse("10"),
				corev1.ResourceRequestsCPU: resource.MustParse("10"),
			})
			proposal.Spec.Scopes = []corev1.ResourceQuotaScope{corev1.ResourceQuotaScopeNotTerminating}

			result, err := svc.Evaluate(ctx, proposal)
			Expect(err).NotTo(HaveOccurred())
			agg := aggregateByResource(result)
			Expect(agg[corev1.ResourcePods].Used).To(Equal("1"))
			Expect(agg[corev1.ResourceRequestsCPU].Used).To(Equal("1"))
		})

		It("counts object-count resources per member", func() {
			c := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cm1", Namespace: "ns-a"}},
				&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cm2", Namespace: "ns-a"}},
			)
			svc := newService(c)

			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				usage.ResourceConfigMaps: resource.MustParse("1"),
			}))

			Expect(err).NotTo(HaveOccurred())
			agg := aggregateByResource(result)
			Expect(agg[usage.ResourceConfigMaps].Status).To(Equal(ResourceTrialExceeded))
			Expect(agg[usage.ResourceConfigMaps].Used).To(Equal("2"))
		})
	})

	Describe("read-only guarantee", func() {
		It("never issues Create, Update, Patch or Delete calls", func() {
			c := newFakeClient(
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				runningPod("ns-a", "p1", "3", "1Gi"),
			)
			var writes int
			guarded := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
				Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
					writes++
					return nil
				},
				Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
					writes++
					return nil
				},
				Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
					writes++
					return nil
				},
				Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
					writes++
					return nil
				},
				DeleteAllOf: func(context.Context, client.WithWatch, client.Object, ...client.DeleteAllOfOption) error {
					writes++
					return nil
				},
			})
			svc := newService(guarded)

			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				corev1.ResourceRequestsCPU: resource.MustParse("1"),
			}))
			Expect(err).NotTo(HaveOccurred())
			Expect(result.Incomplete).To(BeFalse())
			Expect(writes).To(Equal(0))
		})
	})

	Describe("result helpers and ordering", func() {
		It("returns sorted resources and members and working helper accessors", func() {
			c := newFakeClient(
				nsWithLabels("ns-b", map[string]string{teamLabel: "trial"}),
				nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
				runningPod("ns-a", "p1", "1", "1Gi"),
				runningPod("ns-b", "p2", "1", "1Gi"),
			)
			svc := newService(c)

			result, err := svc.Evaluate(ctx, proposedCRQ("q", quotav1alpha1.ResourceList{
				usage.ResourceConfigMaps:      resource.MustParse("10"),
				corev1.ResourceRequestsMemory: resource.MustParse("8Gi"),
				corev1.ResourceRequestsCPU:    resource.MustParse("10"),
			}))
			Expect(err).NotTo(HaveOccurred())

			Expect(result.Members[0].Namespace).To(Equal("ns-a"))
			Expect(result.Members[1].Namespace).To(Equal("ns-b"))
			for _, m := range result.Members {
				names := make([]string, 0, len(m.Resources))
				for _, r := range m.Resources {
					names = append(names, string(r.Resource))
				}
				sorted := append([]string(nil), names...)
				sort.Strings(sorted)
				Expect(names).To(Equal(sorted), "member resources must be sorted")
			}
			Expect(result.Aggregate).To(HaveLen(3))
			aggNames := []string{
				string(result.Aggregate[0].Resource),
				string(result.Aggregate[1].Resource),
				string(result.Aggregate[2].Resource),
			}
			sortedAgg := append([]string(nil), aggNames...)
			sort.Strings(sortedAgg)
			Expect(aggNames).To(Equal(sortedAgg), "aggregate resources must be sorted")
		})
	})
})
