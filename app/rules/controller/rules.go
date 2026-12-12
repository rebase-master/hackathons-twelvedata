package controller

import (
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/server/response"
)

const maxBodyBytes = 1 << 20

type Controller struct{ svc *rules.Service }

func New(svc *rules.Service) *Controller { return &Controller{svc: svc} }

func (h *Controller) Register(r gin.IRouter) {
	r.POST("/users/:user_id/rules", h.create)
	r.GET("/users/:user_id/rules", h.list)
	r.DELETE("/users/:user_id/rules/:rule_id", h.delete)
}

type ruleView struct {
	RuleID    string   `json:"rule_id"`
	Name      string   `json:"name"`
	Symbols   []string `json:"symbols"`
	Condition any      `json:"condition"`
	Mode      string   `json:"mode"`
	CreatedAt string   `json:"created_at"`
}

func (h *Controller) create(c *gin.Context) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, maxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			response.Error(c, http.StatusBadRequest, fmt.Sprintf("body: larger than %d bytes", maxBodyBytes))
			return
		}
		response.Fail(c, err)
		return
	}
	rule, err := h.svc.Create(c.Request.Context(), c.Param("user_id"), body)
	if err != nil {
		response.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"rule_id": rule.RuleID})
}

func (h *Controller) list(c *gin.Context) {
	list, err := h.svc.List(c.Request.Context(), c.Param("user_id"))
	if err != nil {
		response.Fail(c, err)
		return
	}
	views := make([]ruleView, len(list))
	for i, rule := range list {
		views[i] = ruleView{
			RuleID: rule.RuleID, Name: rule.Name, Symbols: rule.Symbols, Condition: rule.Raw,
			Mode: rule.Mode.String(), CreatedAt: rule.CreatedAt.Format(database.TimeLayout),
		}
	}
	c.JSON(http.StatusOK, gin.H{"rules": views})
}

func (h *Controller) delete(c *gin.Context) {
	userID, ruleID := c.Param("user_id"), c.Param("rule_id")
	err := h.svc.Delete(c.Request.Context(), userID, ruleID)
	switch {
	case errors.Is(err, rules.ErrNotFound):
		response.Error(c, http.StatusNotFound,
			fmt.Sprintf("rule_id: no rule %q for user %q; list rules with GET /users/%s/rules", ruleID, userID, userID))
	case err != nil:
		response.Fail(c, err)
	default:
		c.Status(http.StatusNoContent)
	}
}
