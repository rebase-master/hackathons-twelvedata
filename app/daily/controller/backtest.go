package controller

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	daily "github.com/rebase-master/hackathons-twelvedata/app/daily/service"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/server/response"
)

const (
	defaultDays = 30
	maxDays     = 365
)

type Controller struct {
	rules *rules.Service
	daily *daily.Service
}

func New(rulesService *rules.Service, dailyService *daily.Service) *Controller {
	return &Controller{rules: rulesService, daily: dailyService}
}

func (h *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", h.backtest)
}

type alertView struct {
	Symbol      string       `json:"symbol"`
	TriggeredAt string       `json:"triggered_at"`
	Values      rules.Values `json:"values"`
}

func (h *Controller) backtest(c *gin.Context) {
	userID, ruleID := c.Param("user_id"), c.Param("rule_id")
	if err := rules.ValidateUser(userID); err != nil {
		response.Fail(c, err)
		return
	}
	days, err := parseDays(c.Query("days"), c.Request.URL.Query().Has("days"))
	if err != nil {
		response.Fail(c, err)
		return
	}
	rule, err := h.rules.Get(userID, ruleID)
	if errors.Is(err, rules.ErrNotFound) {
		response.RuleNotFound(c, userID, ruleID)
		return
	}
	found, err := h.daily.Backtest(c.Request.Context(), rule, days)
	var upstream *daily.UpstreamError
	if errors.As(err, &upstream) {
		response.Error(c, http.StatusBadGateway, upstream.Error())
		return
	}
	if err != nil {
		response.Fail(c, err)
		return
	}
	views := make([]alertView, len(found))
	for i, a := range found {
		views[i] = alertView{Symbol: a.Symbol, TriggeredAt: a.TriggeredAt, Values: a.Values}
	}
	c.JSON(http.StatusOK, gin.H{"alerts": views})
}

func parseDays(raw string, present bool) (int, error) {
	if !present {
		return defaultDays, nil
	}
	days, err := strconv.Atoi(raw)
	if err != nil || days < 1 || days > maxDays {
		return 0, &rules.InvalidError{Reason: fmt.Sprintf("days: received %q; send an integer from 1 to %d", raw, maxDays)}
	}
	return days, nil
}
