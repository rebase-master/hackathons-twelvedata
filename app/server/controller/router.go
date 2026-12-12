package controller

import (
	_ "embed"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rebase-master/hackathons-twelvedata/app/server/response"
)

//go:embed openapi.json
var openAPISpec []byte

//go:embed index.html
var indexPage []byte

func New(logger *slog.Logger, registrars ...func(gin.IRouter)) *gin.Engine {
	engine := gin.New()
	engine.Use(recoverPanics(logger), logRequests(logger))
	engine.GET("/", func(c *gin.Context) {
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, "text/html; charset=utf-8", indexPage)
	})
	engine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	engine.GET("/openapi.json", func(c *gin.Context) {
		c.Data(http.StatusOK, "application/json", openAPISpec)
	})
	for _, register := range registrars {
		register(engine)
	}
	engine.NoRoute(func(c *gin.Context) {
		response.Error(c, http.StatusNotFound,
			fmt.Sprintf("route: no route %s %s; see /openapi.json", c.Request.Method, c.Request.URL.Path))
	})
	return engine
}

func recoverPanics(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.Error("panic", "method", c.Request.Method, "path", c.Request.URL.Path, "panic", recovered)
				response.Internal(c)
			}
		}()
		c.Next()
	}
}

func logRequests(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		logger.Info("request",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"duration", time.Since(start))
	}
}
