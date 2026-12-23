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

package proxmox_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/sergelogvinov/go-proxmox-rest/nodes/tasks"
	"github.com/sergelogvinov/go-proxmox-rest/task"
	toolsproxmox "github.com/sergelogvinov/proxmox-csi-plugin/pkg/tools/proxmox"
)

func TestIgnoreTaskWarnings(t *testing.T) {
	t.Parallel()

	assert.NoError(t, toolsproxmox.IgnoreTaskWarnings(nil))
	assert.NoError(t, toolsproxmox.IgnoreTaskWarnings(&tasks.FailedError{UPID: "UPID:pve:1", ExitStatus: "WARNINGS: 1"}))
	assert.NoError(t, toolsproxmox.IgnoreTaskWarnings(fmt.Errorf("wrapped: %w", &tasks.FailedError{UPID: "UPID:pve:1", ExitStatus: "WARNINGS: 3"})))

	failed := &tasks.FailedError{UPID: "UPID:pve:2", ExitStatus: "hotplug problem"}
	assert.ErrorIs(t, toolsproxmox.IgnoreTaskWarnings(failed), failed)

	other := errors.New("network error")
	assert.ErrorIs(t, toolsproxmox.IgnoreTaskWarnings(other), other)
}

func TestWaitTaskNonPositiveTimeout(t *testing.T) {
	t.Parallel()

	err := toolsproxmox.WaitTask(t.Context(), task.New(nil, "pve-1", "UPID:pve-1:1"), 0)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}
