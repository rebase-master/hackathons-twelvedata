package response

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

const internalReason = "internal error"

func Error(c *gin.Context, status int, reason string) {
	c.AbortWithStatusJSON(status, gin.H{"error": reason})
}

func Fail(c *gin.Context, err error) {
	var invalid *rules.InvalidError
	if errors.As(err, &invalid) {
		Error(c, http.StatusBadRequest, invalid.Reason)
		return
	}
	slog.Error("request failed", "method", c.Request.Method, "path", c.Request.URL.Path, "error", err)
	Error(c, http.StatusInternalServerError, internalReason)
}

func Internal(c *gin.Context) {
	Error(c, http.StatusInternalServerError, internalReason)
}

func ReadBody(c *gin.Context, limit int64) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, limit))
	if err == nil {
		return body, true
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		Error(c, http.StatusBadRequest, fmt.Sprintf("body: larger than %d bytes", limit))
		return nil, false
	}
	Fail(c, err)
	return nil, false
}

func RuleNotFound(c *gin.Context, userID, ruleID string) {
	Error(c, http.StatusNotFound,
		fmt.Sprintf("rule_id: no rule %q for user %q; list rules with GET /users/%s/rules", ruleID, userID, userID))
}
