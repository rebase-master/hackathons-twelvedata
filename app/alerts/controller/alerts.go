package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/server/response"
)

type Controller struct{ repo *repository.Alerts }

func New(repo *repository.Alerts) *Controller { return &Controller{repo: repo} }

func (h *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", h.list)
}

type alertView struct {
	AlertID     string          `json:"alert_id"`
	RuleID      string          `json:"rule_id"`
	Symbol      string          `json:"symbol"`
	TriggeredAt string          `json:"triggered_at"`
	DetectedAt  string          `json:"detected_at"`
	Values      json.RawMessage `json:"values"`
}

func (h *Controller) list(c *gin.Context) {
	userID := c.Param("user_id")
	if err := rules.ValidateUser(userID); err != nil {
		response.Fail(c, err)
		return
	}
	var since time.Time
	if raw, ok := c.GetQuery("since"); ok {
		parsed, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			response.Fail(c, &rules.InvalidError{Reason: fmt.Sprintf(
				"since: received %q; send an RFC 3339 time such as 2026-12-12T15:00:00Z", raw)})
			return
		}
		since = parsed
	}
	alerts, err := h.repo.List(c.Request.Context(), userID, since)
	if err != nil {
		response.Fail(c, err)
		return
	}
	views := make([]alertView, len(alerts))
	for i, alert := range alerts {
		views[i] = alertView{
			AlertID: strconv.FormatInt(alert.AlertID, 10), RuleID: alert.RuleID, Symbol: alert.Symbol,
			TriggeredAt: alert.TriggeredAt.Format(database.TimeLayout),
			DetectedAt:  alert.DetectedAt.Format(database.TimeLayout),
			Values:      json.RawMessage(alert.Vals),
		}
	}
	c.JSON(http.StatusOK, gin.H{"alerts": views})
}
