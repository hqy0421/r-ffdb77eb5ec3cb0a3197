package trial

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"

	"github.com/gin-gonic/gin"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	quotav1alpha1 "github.com/powerhome/pac-quota-controller/api/v1alpha1"
)

func trialEngine(svc *Service) *gin.Engine {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.POST(TrialPath, NewHTTPHandler(svc, zap.NewNop()).Handle)
	return engine
}

func postTrial(engine *gin.Engine, body []byte) (int, map[string]any) {
	req := httptest.NewRequest(http.MethodPost, TrialPath, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, req)

	var decoded map[string]any
	if w.Body.Len() > 0 {
		Expect(json.Unmarshal(w.Body.Bytes(), &decoded)).To(Succeed())
	}
	return w.Code, decoded
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	Expect(err).NotTo(HaveOccurred())
	return b
}

var _ = Describe("Trial HTTP handler", func() {
	It("returns 200 with the full trial result on a valid proposal", func() {
		c := newFakeClient(
			nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
			runningPod("ns-a", "p1", "3", "1Gi"),
		)
		engine := trialEngine(newService(c))

		code, body := postTrial(engine, mustJSON(proposedCRQ("q", quotav1alpha1.ResourceList{
			corev1.ResourceRequestsCPU: resource.MustParse("1"),
		})))

		Expect(code).To(Equal(http.StatusOK))
		Expect(body["incomplete"]).To(BeFalse())
		Expect(body["selectedNamespaces"]).To(Equal([]any{"ns-a"}))

		agg, ok := body["aggregate"].([]any)
		Expect(ok).To(BeTrue())
		Expect(agg).To(HaveLen(1))
		entry := agg[0].(map[string]any)
		Expect(entry["status"]).To(Equal(string(ResourceTrialExceeded)))
		Expect(entry["resource"]).To(Equal(string(corev1.ResourceRequestsCPU)))

		members := body["members"].([]any)
		Expect(members).To(HaveLen(1))
		Expect(members[0].(map[string]any)["namespace"]).To(Equal("ns-a"))
	})

	It("returns 200 with incomplete=true when a member read fails", func() {
		base := newFakeClient(
			nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
		)
		c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
			List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*corev1.PodList); ok {
					return errors.New("pod list denied")
				}
				return w.List(ctx, list, opts...)
			},
		})
		engine := trialEngine(newService(c))

		code, body := postTrial(engine, mustJSON(proposedCRQ("q", quotav1alpha1.ResourceList{
			corev1.ResourcePods: resource.MustParse("1"),
		})))

		Expect(code).To(Equal(http.StatusOK))
		Expect(body["incomplete"]).To(BeTrue())
		Expect(body["readErrors"]).To(HaveLen(1))
	})

	It("returns 400 on malformed JSON", func() {
		engine := trialEngine(newService(newFakeClient()))
		code, body := postTrial(engine, []byte("{not-json"))
		Expect(code).To(Equal(http.StatusBadRequest))
		Expect(body["error"].(string)).To(ContainSubstring("invalid ClusterResourceQuota JSON"))
	})

	It("returns 400 when the body carries the wrong Kind", func() {
		engine := trialEngine(newService(newFakeClient()))
		wrong := proposedCRQ("q", quotav1alpha1.ResourceList{corev1.ResourcePods: resource.MustParse("1")})
		wrong.Kind = "ResourceQuota"
		code, body := postTrial(engine, mustJSON(wrong))
		Expect(code).To(Equal(http.StatusBadRequest))
		Expect(body["error"].(string)).To(ContainSubstring("expected kind ClusterResourceQuota"))
	})

	It("returns 400 on a structurally invalid proposal", func() {
		engine := trialEngine(newService(newFakeClient()))
		bad := proposedCRQ("q", quotav1alpha1.ResourceList{})
		code, body := postTrial(engine, mustJSON(bad))
		Expect(code).To(Equal(http.StatusBadRequest))
		Expect(body["error"].(string)).To(ContainSubstring("spec.hard"))
	})

	It("returns 400 on an invalid scope spec", func() {
		engine := trialEngine(newService(newFakeClient(
			nsWithLabels("ns-a", map[string]string{teamLabel: "trial"}),
		)))
		bad := proposedCRQ("q", quotav1alpha1.ResourceList{corev1.ResourcePods: resource.MustParse("1")})
		bad.Spec.Scopes = []corev1.ResourceQuotaScope{corev1.ResourceQuotaScope("Bogus")}
		code, body := postTrial(engine, mustJSON(bad))
		Expect(code).To(Equal(http.StatusBadRequest))
		Expect(body["error"].(string)).To(ContainSubstring("invalid scope selector"))
	})

	It("returns 500 when member resolution fails cluster-side", func() {
		base := newFakeClient()
		c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
			List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
				if _, ok := list.(*corev1.NamespaceList); ok {
					return errors.New("namespace list boom")
				}
				return w.List(ctx, list)
			},
		})
		engine := trialEngine(newService(c))

		code, body := postTrial(engine, mustJSON(proposedCRQ("q", quotav1alpha1.ResourceList{
			corev1.ResourcePods: resource.MustParse("1"),
		})))
		Expect(code).To(Equal(http.StatusInternalServerError))
		Expect(body["error"].(string)).To(ContainSubstring("failed to list namespaces"))
	})

	It("exposes the endpoint under a stable, webhook-style path constant", func() {
		Expect(TrialPath).To(HavePrefix("/trial-quota-powerapp-cloud-v1alpha1-"))
	})
})
