package trial

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	quotav1alpha1 "github.com/powerhome/pac-quota-controller/api/v1alpha1"
)

// TrialPath is the HTTP route at which a proposed ClusterResourceQuota can be
// evaluated without applying it. It lives on the controller's webhook server
// alongside the admission endpoints but is not registered as a webhook, so
// kubectl/server-side flows never invoke it and nothing here can deny an
// admission request.
const TrialPath = "/trial-quota-powerapp-cloud-v1alpha1-clusterresourcequota"

// HTTPHandler exposes the trial Service over HTTP.
type HTTPHandler struct {
	service *Service
	logger  *zap.Logger
}

// NewHTTPHandler builds the trial HTTP handler.
func NewHTTPHandler(service *Service, logger *zap.Logger) *HTTPHandler {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &HTTPHandler{service: service, logger: logger.Named("crq-trial-http")}
}

// Handle accepts a full proposed ClusterResourceQuota object as JSON and
// returns its trial verdict. It never writes: the response is the only output.
//
// Status codes:
//   - 200: trial completed (check body.incomplete for partial-read results)
//   - 400: malformed body or structurally invalid proposal (bad selector,
//     empty hard, invalid scope spec)
//   - 500: cluster read failure that prevents member resolution (e.g. the
//     namespace list call failed)
func (h *HTTPHandler) Handle(c *gin.Context) {
	var proposed quotav1alpha1.ClusterResourceQuota
	if err := c.ShouldBindJSON(&proposed); err != nil {
		h.logger.Warn("Malformed trial request body", zap.Error(err))
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid ClusterResourceQuota JSON: " + err.Error()})
		return
	}

	// Defensive GVK check: the endpoint only understands CRQs. Decode a
	// second time through the universal decoder when TypeMeta is missing,
	// since plain JSON binding leaves TypeMeta populated from apiVersion.
	if proposed.Kind != "" && proposed.Kind != "ClusterResourceQuota" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "expected kind ClusterResourceQuota, got " + proposed.Kind})
		return
	}

	result, err := h.service.Evaluate(c.Request.Context(), &proposed)
	if err != nil {
		// Structural/proposal errors are the caller's fault; everything else
		// (cluster read failure) is a server error. The Service currently
		// returns wrapped errors, so distinguish on the well-known prefixes.
		if isClientError(err) {
			h.logger.Info("Trial rejected invalid proposal", zap.Error(err))
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		h.logger.Error("Trial failed while reading cluster state", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, result)
}

// isClientError reports whether an Evaluate error describes a bad request
// rather than a cluster-side failure.
func isClientError(err error) bool {
	if err == nil {
		return false
	}
	return strings.HasPrefix(err.Error(), "proposed ClusterResourceQuota") ||
		strings.HasPrefix(err.Error(), "failed to create selector") ||
		strings.HasPrefix(err.Error(), "invalid scope selector")
}
