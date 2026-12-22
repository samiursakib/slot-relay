package main

import (
	"embed"
	"io/fs"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed web
var dashboardFiles embed.FS

func registerDashboard(router *gin.Engine) {
	assets, err := fs.Sub(dashboardFiles, "web")
	if err != nil {
		panic(err)
	}
	router.GET("/", gin.WrapH(http.FileServer(http.FS(assets))))
	router.StaticFileFS("/dashboard.css", "dashboard.css", http.FS(assets))
	router.StaticFileFS("/dashboard.js", "dashboard.js", http.FS(assets))
}
