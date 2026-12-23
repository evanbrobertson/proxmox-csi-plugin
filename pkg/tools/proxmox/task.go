/*
Copyright 2023 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package proxmox

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/sergelogvinov/go-proxmox-rest/nodes/tasks"
	"github.com/sergelogvinov/go-proxmox-rest/task"
)

const (
	// ServerWait is how many seconds Proxmox may hold the reply to a change until its task
	// ends. The caller then learns of the end at once instead of at its next poll. A held
	// reply occupies one of the few pvedaemon workers (three by default), so keep it short.
	ServerWait = 5

	taskFastPoll = 250 * time.Millisecond
	taskFastTime = 5 * time.Second
)

// IgnoreTaskWarnings returns nil when err is a Proxmox task that ended with warnings,
// which Proxmox itself counts as successful (PVE::UPID::status_is_error).
func IgnoreTaskWarnings(err error) error {
	if failed, ok := errors.AsType[*tasks.FailedError](err); ok && strings.HasPrefix(failed.ExitStatus, "WARNINGS: ") {
		return nil
	}

	return err
}

// WaitTask waits until t ends. Most tasks end within a second, so it polls quickly at first
// and falls back to the library's interval for long ones. Like Proxmox, it counts a task
// that ended with warnings as successful.
func WaitTask(ctx context.Context, t *task.Task, timeout time.Duration) error {
	if timeout <= 0 {
		return context.DeadlineExceeded
	}

	err := t.Wait(ctx, &tasks.WaitOptions{PollInterval: taskFastPoll, Timeout: min(taskFastTime, timeout)})
	if timeout > taskFastTime && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		err = t.Wait(ctx, &tasks.WaitOptions{Timeout: timeout - taskFastTime})
	}

	return IgnoreTaskWarnings(err)
}
