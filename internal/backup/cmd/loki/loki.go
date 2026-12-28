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

package loki

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	_ "k8s.io/client-go/plugin/pkg/client/auth" // Register auth plugins
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/kubectl/pkg/util/templates"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/retry"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/retry/task"
	"github.com/deckhouse/deckhouse-cli/internal/system/flags"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

var lokiLong = templates.LongDesc(`
Dump Loki logs.
		
This command dump all logs from Loki api or in given range timestamps in DKP.

© Flant JSC 2025`)

func NewCommand() *cobra.Command {
	lokiCmd := &cobra.Command{
		Use:           "loki",
		Short:         "Dump logs from Loki api.",
		Long:          lokiLong,
		SilenceErrors: true,
		SilenceUsage:  true,
		PreRunE:       flags.ValidateParameters,
		RunE:          backupLoki,
	}
	addFlags(lokiCmd.Flags())

	return lokiCmd
}

const (
	lokiURL            = "https://loki.d8-monitoring:3100/loki/api/v1"
	namespaceDeckhouse = "d8-system"
	containerName      = "deckhouse"
	namespaceLoki      = "d8-monitoring"
	secretNameLoki     = "loki-api-token"
	templateDate       = time.DateTime
)

var (
	endTimestamp   string
	startTimestamp string
	limitFlag      string
	chunkDaysFlag  int
	Logger         = log.NewSLogger(slog.LevelError)

	// For testing purposes only: getLogWithRetryFunc will be used to mock the getLogWithRetry function
	getLogWithRetryFunc = getLogWithRetry
)

type QueryRange struct {
	Data struct {
		Result []struct {
			Values [][]string `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

type SeriesAPI struct {
	Data []map[string]string `json:"data"`
}

type CurlRequest struct {
	BaseURL   string
	Params    map[string]string
	AuthToken string
}

func backupLoki(cmd *cobra.Command, _ []string) error {
	kubeconfigPath, err := cmd.Flags().GetString("kubeconfig")
	if err != nil {
		return fmt.Errorf("failed to setup Kubernetes client: %w", err)
	}

	contextName, err := cmd.Flags().GetString("context")
	if err != nil {
		return fmt.Errorf("Failed to setup Kubernetes client: %w", err)
	}

	config, kubeCl, err := utilk8s.SetupK8sClientSet(kubeconfigPath, contextName)
	if err != nil {
		return fmt.Errorf("Failed to setup Kubernetes client: %w", err)
	}

	token, err := getTokenLokiSa(kubeCl)
	if err != nil {
		return fmt.Errorf("error get token from secret for loki api: %w", err)
	}

	fmt.Println("Getting logs from Loki api...")

	endDumpTimestamp, err := getEndTimestamp(config, kubeCl, token)
	if err != nil {
		return fmt.Errorf("error get end timestamp for loki: %w", err)
	}

	chunkSize := time.Duration(chunkDaysFlag) * 24 * time.Hour
	for chunkEnd := endDumpTimestamp; chunkEnd > 0; chunkEnd -= chunkSize.Nanoseconds() {
		chunkStart := chunkEnd - chunkSize.Nanoseconds()
		if startTimestamp != "" {
			chunkStart, err = getStartTimestamp()
			if err != nil {
				return err
			}
		}

		curlParamStreamList := CurlRequest{
			BaseURL: "series",
			Params: map[string]string{
				"end":   strconv.FormatInt(chunkEnd, 10),
				"start": strconv.FormatInt(chunkStart, 10),
			},
			AuthToken: token,
		}

		streamListDumpCurl := curlParamStreamList.GenerateCurlCommand()

		_, streamListDumpJSON, err := getLogWithRetry(config, kubeCl, streamListDumpCurl)
		if err != nil {
			return fmt.Errorf("error get stream list JSON from loki: %w", err)
		}

		if len(streamListDumpJSON.Data) == 0 {
			fmt.Printf("No more streams.\nStop...")
			break
		}

		for _, r := range streamListDumpJSON.Data {
			err := fetchLogs(chunkStart, endDumpTimestamp, token, r, config, kubeCl)
			if err != nil {
				return fmt.Errorf("error get logs from loki: %w", err)
			}
		}
	}

	return nil
}

func fetchLogs(chunkStart, endDumpTimestamp int64, token string, r map[string]string, config *rest.Config, kubeCl kubernetes.Interface) error {
	filters := make([]string, 0, len(r))
	for key, value := range r {
		filters = append(filters, fmt.Sprintf(`%s=%q`, key, value))
	}

	q := fmt.Sprintf(`{%s}`, strings.Join(filters, ", "))

	chunkEnd := endDumpTimestamp
	for chunkEnd > chunkStart {
		curlParamDumpLog := CurlRequest{
			BaseURL: "query_range",
			Params: map[string]string{
				"end":       strconv.FormatInt(chunkEnd, 10),
				"start":     strconv.FormatInt(chunkStart, 10),
				"query":     q,
				"limit":     limitFlag,
				"direction": "BACKWARD",
			},
			AuthToken: token,
		}
		dumpLogCurl := curlParamDumpLog.GenerateCurlCommand()

		dumpLogCurlJSON, _, err := getLogWithRetry(config, kubeCl, dumpLogCurl)
		if err != nil {
			return fmt.Errorf("error get JSON from Loki: %w", err)
		}

		if len(dumpLogCurlJSON.Data.Result) == 0 {
			break
		}

		for _, d := range dumpLogCurlJSON.Data.Result {
			for _, entry := range d.Values {
				timestampInt64, err := strconv.ParseInt(entry[0], 10, 64)
				if err != nil {
					return fmt.Errorf("error converting timestamp: %w", err)
				}

				timestampUtc := time.Unix(0, timestampInt64).UTC()
				fmt.Printf("Timestamp: [%v], Log: %s\n", timestampUtc, entry[1])
			}
		}
		// get last timestamp value from stream Loki api response to use pagination and get all log strings.
		lastLog := dumpLogCurlJSON.Data.Result[0].Values[len(dumpLogCurlJSON.Data.Result[0].Values)-1][0]

		lastTimestamp, err := strconv.ParseInt(lastLog, 10, 64)
		if err != nil {
			return fmt.Errorf("error converting timestamp: %w", err)
		}

		chunkEnd = lastTimestamp
	}

	return nil
}

func (c *CurlRequest) GenerateCurlCommand() []string {
	curlParts := []string{"curl", "--insecure", "-v"}

	curlParts = append(curlParts, fmt.Sprintf("%s/%s", lokiURL, c.BaseURL))
	for key, value := range c.Params {
		if value != "" {
			curlParts = append(curlParts, []string{"--data-urlencode", fmt.Sprintf("%s=%s", key, value)}...)
		}
	}

	if c.AuthToken != "" {
		curlParts = append(curlParts, []string{"-H", "Authorization: Bearer " + c.AuthToken}...)
	}

	return curlParts
}

func getLogTimestamp(config *rest.Config, kubeCl kubernetes.Interface, fullCommand []string) (*QueryRange, *SeriesAPI, error) {
	for _, apiURLLoki := range fullCommand {
		var stdout, stderr bytes.Buffer

		podName, err := utilk8s.GetDeckhousePod(kubeCl)
		if err != nil {
			return nil, nil, fmt.Errorf("find Deckhouse pod: %w", err)
		}

		executor, err := utilk8s.ExecInPod(config, kubeCl, fullCommand, podName, namespaceDeckhouse, containerName)
		if err != nil {
			return nil, nil, fmt.Errorf("prepare command in Deckhouse pod: %w", err)
		}

		if err = executor.StreamWithContext(
			context.Background(),
			remotecommand.StreamOptions{
				Stdout: &stdout,
				Stderr: &stderr,
			}); err != nil {
			fmt.Fprint(os.Stderr, strings.Join(fullCommand, " "))
			return nil, nil, fmt.Errorf("stream log timestamp: %w", err)
		}

		switch apiURLLoki {
		case lokiURL + "/series":
			var series SeriesAPI

			if !json.Valid(stdout.Bytes()) {
				return nil, nil, fmt.Errorf("error response from loki api: %s", stdout.String())
			}

			err = json.Unmarshal(stdout.Bytes(), &series)
			if err != nil {
				return nil, nil, fmt.Errorf("failed unmarshal loki response: %w", err)
			}

			return nil, &series, nil
		case lokiURL + "/query_range":
			var queryRange QueryRange

			if !json.Valid(stdout.Bytes()) {
				return nil, nil, fmt.Errorf("error response from loki api: %s", stdout.String())
			}

			err = json.Unmarshal(stdout.Bytes(), &queryRange)
			if err != nil {
				return nil, nil, fmt.Errorf("failed unmarshal loki response: %w", err)
			}

			return &queryRange, nil, nil
		}

		stdout.Reset()
	}

	return nil, nil, nil
}

// parseEndTimestampFromFlag parses date string from the --end flag
func parseEndTimestampFromFlag(dateStr string) (int64, error) {
	end, err := time.Parse(templateDate, dateStr)
	if err != nil {
		return 0, fmt.Errorf("error parsing date: %w, please provide correct date", err)
	}

	return end.UnixNano(), nil
}

// fetchEndTimestampFromLoki retrieves the latest timestamp from Loki API
func fetchEndTimestampFromLoki(config *rest.Config, kubeCl kubernetes.Interface, token string) (int64, error) {
	curlParam := CurlRequest{
		BaseURL: "query_range",
		Params: map[string]string{
			"query":     `{pod=~".+"}`,
			"limit":     "1",
			"direction": "BACKWARD",
		},
		AuthToken: token,
	}

	curlCmd := curlParam.GenerateCurlCommand()

	response, _, err := getLogWithRetryFunc(config, kubeCl, curlCmd)
	if err != nil {
		return 0, fmt.Errorf("error get latest timestamp JSON from loki: %w", err)
	}

	if len(response.Data.Result) == 0 || len(response.Data.Result[0].Values) == 0 {
		return 0, errors.New("no logs found in Loki, cannot determine end timestamp")
	}

	ts, err := strconv.ParseInt(response.Data.Result[0].Values[0][0], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("error converting timestamp: %w", err)
	}

	return ts, nil
}

// getEndTimestamp returns end timestamp from the flag or fetches it from Loki API
func getEndTimestamp(config *rest.Config, kubeCl kubernetes.Interface, token string) (int64, error) {
	if endTimestamp != "" {
		return parseEndTimestampFromFlag(endTimestamp)
	}

	return fetchEndTimestampFromLoki(config, kubeCl, token)
}

func getStartTimestamp() (int64, error) {
	start, err := time.Parse(templateDate, startTimestamp)
	if err != nil {
		return 0, fmt.Errorf("error parsing date: %w, please provide correct date", err)
	}

	startTimestampNanoSec := start.UnixNano()

	return startTimestampNanoSec, nil
}

func getTokenLokiSa(kubeCl kubernetes.Interface) (string, error) {
	secret, err := kubeCl.CoreV1().Secrets(namespaceLoki).Get(context.TODO(), secretNameLoki, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to get secret: %w", err)
	}

	tokenBase64, exists := secret.Data["token"]
	if !exists {
		return "", fmt.Errorf("token not found in secret: %w", err)
	}

	return string(tokenBase64), err
}

func getLogWithRetry(config *rest.Config, kubeCl kubernetes.Interface, fullCommand []string) (*QueryRange, *SeriesAPI, error) {
	var (
		err            error
		QueryRangeDump *QueryRange
		SeriesAPIDump  *SeriesAPI
	)

	err = retry.RunTask(
		context.TODO(),
		Logger,
		"error get json response from Loki",
		task.WithConstantRetries(5, 10*time.Second, func(_ context.Context) error {
			QueryRangeDump, SeriesAPIDump, err = getLogTimestamp(config, kubeCl, fullCommand)
			if err != nil {
				return fmt.Errorf("error get JSON response from loki: %w", err)
			}

			return nil
		}))
	if err != nil {
		return nil, nil, fmt.Errorf("error get JSON from loki: %w", err)
	}

	return QueryRangeDump, SeriesAPIDump, nil
}
