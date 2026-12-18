package debugtar

import (
	"sort"
	"strings"
)

// filterAndExpandCommands selects the commands to run: it resolves the
// {module-name} placeholder against the active modules and drops the entries
// excluded on the command line. It reports templates skipped because the
// module list was unavailable.
func filterAndExpandCommands(commands []command, activeModules map[string]bool, modulesKnown bool, excludeSet map[string]bool) ([]command, []string) {
	selected := make([]command, 0, len(commands))

	var skipped []string

	for _, cmd := range commands {
		if excludeSet[trimArchiveExt(excludeBaseName(cmd))] {
			continue
		}

		if cmd.RequiredModule == "" {
			selected = append(selected, cmd)
			continue
		}

		if !modulesKnown {
			if !needsModuleExpansion(cmd) {
				selected = append(selected, cmd)
			} else {
				skipped = append(skipped, cmd.File)
			}

			continue
		}

		if needsModuleExpansion(cmd) {
			matchedModules := matchingModules(activeModules, cmd.RequiredModule)
			for _, moduleName := range matchedModules {
				expanded := cmd
				expanded.File = strings.ReplaceAll(cmd.File, "{module-name}", moduleName)
				expanded.Args = replaceModuleName(cmd.Args, moduleName)

				selected = append(selected, expanded)
			}
		} else {
			for moduleName := range activeModules {
				if isModuleMatch(moduleName, cmd.RequiredModule) {
					selected = append(selected, cmd)
					break
				}
			}
		}
	}

	return selected, skipped
}

func matchingModules(activeModules map[string]bool, required string) []string {
	var matched []string

	for name := range activeModules {
		if isModuleMatch(name, required) {
			matched = append(matched, name)
		}
	}

	sort.Strings(matched)

	return matched
}

func isModuleMatch(moduleName, required string) bool {
	return moduleName == required || strings.HasPrefix(moduleName, required)
}
