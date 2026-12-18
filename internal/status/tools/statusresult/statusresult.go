/*
Copyright 2025 Flant JSC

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

package statusresult

type SummaryState string

const (
	SummaryOK    SummaryState = "OK"
	SummaryWarn  SummaryState = "WARN"
	SummaryInfo  SummaryState = "INFO"
	SummaryEmpty SummaryState = "EMPTY"
)

type WarningTone uint8

const (
	WarningYellow WarningTone = iota + 1
	WarningRed
)

type Summary struct {
	Label       string
	Text        string
	State       SummaryState
	WarningTone WarningTone
}

type StatusResult struct {
	Title  string
	Output string
	Err    error
	// Unavailable leaves an informational section out of the collected count.
	Unavailable bool
	Level       int
	IsWarn      bool
	Summary     Summary
}
