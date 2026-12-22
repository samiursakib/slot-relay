package scheduler

import "time"

const (
	LeaseDuration      = 15 * time.Second
	LeaseRenewInterval = 5 * time.Second
	MaxAttempts        = 3
)
