package scheduler

import "time"

const (
	WorkerSlots       = 1
	HeartbeatInterval = 5 * time.Second
	HeartbeatTimeout  = 15 * time.Second
)

type Worker struct {
	ID              string    `json:"id"`
	Slots           int       `json:"slots"`
	LastHeartbeatAt time.Time `json:"last_heartbeat_at"`
	Status          string    `json:"status"`
}
