/*
Copyright 2024 Flant JSC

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

package snapshots

import (
	"github.com/spf13/cobra"
	"k8s.io/kubectl/pkg/util/templates"

	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/module/cli"
)

func NewCommand() *cobra.Command {
	cmd := cli.NewDumpCommand("snapshots")
	cmd.Short = "Dump module hook snapshots."
	cmd.Long = templates.LongDesc(`
Show cached Kubernetes objects or filter results and operation counters for each hook binding.
Requires create on pods/exec in d8-system. Output may contain sensitive data.

© Flant JSC 2025`)

	return cmd
}
