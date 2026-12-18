/*
Copyright 2026 Flant JSC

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

package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

// bashCompletionCheck runs in the user's shell when the script is loaded. Cobra's script calls
// _get_comp_words_by_ref from the bash-completion package, so without it every Tab fails.
const bashCompletionCheck = `
if ! declare -F _get_comp_words_by_ref >/dev/null 2>&1; then
    echo "d8: bash completion needs the bash-completion package. Install it with your OS package manager and load it before this script." >&2
fi
`

const bashCompletionSaveWarning = `Warning: the saved script needs the bash-completion package: without it, Tab in bash fails
with "_get_comp_words_by_ref: command not found". Install bash-completion with your OS package manager.
`

// addBashCompletionWarning appends bashCompletionCheck to the script printed by `d8 completion bash`
// and, when the script is saved to a file, warns on stderr that it needs bash-completion.
func addBashCompletionWarning(root *cobra.Command) {
	root.InitDefaultCompletionCmd()

	bash, _, err := root.Find([]string{"completion", "bash"})
	if err != nil || bash.Name() != "bash" {
		return
	}

	bash.PreRun = func(cmd *cobra.Command, _ []string) {
		// Only `> file` is a regular file; a terminal and `source <(...)` are warned by the script itself.
		if f, ok := cmd.OutOrStdout().(*os.File); ok {
			if info, err := f.Stat(); err == nil && info.Mode().IsRegular() {
				fmt.Fprint(cmd.ErrOrStderr(), bashCompletionSaveWarning)
			}
		}
	}
	bash.PostRun = func(cmd *cobra.Command, _ []string) {
		fmt.Fprint(cmd.OutOrStdout(), bashCompletionCheck)
	}
}
