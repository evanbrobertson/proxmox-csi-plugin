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

package sim

import (
	"flag"
	"io"
	"os"
	"testing"

	"k8s.io/klog/v2"
)

func TestMain(m *testing.M) {
	// The controller tracks its disk copies only when it knows its namespace.
	_ = os.Setenv("NAMESPACE", "csi-proxmox") //nolint:errcheck

	klog.InitFlags(nil)
	flag.Parse()

	if !testing.Verbose() || os.Getenv("SIM_KLOG") == "" {
		_ = flag.Set("stderrthreshold", "FATAL") //nolint:errcheck

		klog.LogToStderr(false)
		klog.SetOutput(io.Discard)
	}

	os.Exit(m.Run())
}
