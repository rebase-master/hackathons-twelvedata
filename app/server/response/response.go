package response

import (
	"errors"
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
