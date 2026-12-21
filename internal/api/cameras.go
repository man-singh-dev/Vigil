package api

import (
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/man-singh-dev/vigil/internal/registry"
)

const (
	defaultListLimit = 100
	maxListLimit     = 1000
)

var errInvalidLimit = fmt.Errorf("limit must be a number from 1 to %d", maxListLimit)

type Cameras interface {
	Get(id string, now time.Time) (registry.CameraState, bool)
	List(online bool, now time.Time) []registry.CameraState
}

type cameraResponse struct {
	CameraID string    `json:"camera_id"`
	LastSeen time.Time `json:"last_seen"`
	Online   bool      `json:"online"`
}

type cameraListResponse struct {
	Cameras []cameraResponse `json:"cameras"`
	Count   int              `json:"count"`
	Total   int              `json:"total"`
}

func toResponse(c registry.CameraState) cameraResponse {
	return cameraResponse{CameraID: c.CameraID, LastSeen: c.LastSeen.UTC(), Online: c.Online}
}

func (h *Handler) handleGetCamera(w http.ResponseWriter, r *http.Request) {
	c, ok := h.cameras.Get(r.PathValue("id"), h.now())
	if !ok {
		writeError(w, http.StatusNotFound, "camera not found")
		return
	}
	writeJSON(w, http.StatusOK, toResponse(c))
}

func (h *Handler) handleListCameras(w http.ResponseWriter, r *http.Request) {
	limit, err := parseLimit(r.URL.Query().Get("limit"))
	if err != nil {
		h.invalid.Add(1)
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	now := h.now()
	var found []registry.CameraState
	switch status := r.URL.Query().Get("status"); status {
	case "online":
		found = h.cameras.List(true, now)
	case "offline":
		found = h.cameras.List(false, now)
	case "":
		found = append(h.cameras.List(true, now), h.cameras.List(false, now)...)
	default:
		h.invalid.Add(1)
		writeError(w, http.StatusBadRequest, `status must be "online" or "offline"`)
		return
	}

	slices.SortFunc(found, func(a, b registry.CameraState) int {
		return strings.Compare(a.CameraID, b.CameraID)
	})

	resp := cameraListResponse{Cameras: []cameraResponse{}, Total: len(found)}
	for _, c := range found[:min(limit, len(found))] {
		resp.Cameras = append(resp.Cameras, toResponse(c))
	}
	resp.Count = len(resp.Cameras)
	writeJSON(w, http.StatusOK, resp)
}

func parseLimit(raw string) (int, error) {
	if raw == "" {
		return defaultListLimit, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maxListLimit {
		return 0, errInvalidLimit
	}
	return n, nil
}
