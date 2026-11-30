// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
)

func TestMicroserviceFlagCompatibility(t *testing.T) {
	for _, service := range []struct {
		name    string
		command func() *cobra.Command
	}{
		{"tso", NewTSOServiceCommand}, {"scheduling", NewSchedulingServiceCommand},
	} {
		t.Run(service.name, func(t *testing.T) {
			flags := service.command().Flags()
			expected := []struct{ name, shorthand, kind, defaultValue, usage string }{
				{"name", "", "string", "", "human-readable name for this " + service.name + " member"},
				{"version", "V", "bool", "false", "print version information and exit"},
				{"config", "", "string", "", "config file"},
				{"backend-endpoints", "", "string", "", "url for etcd client"},
				{"listen-addr", "", "string", "", "listen address for tso service"},
				{"advertise-listen-addr", "", "string", "", "advertise urls for listen address (default '${listen-addr}')"},
				{"cacert", "", "string", "", "path of file that contains list of trusted TLS CAs"},
				{"cert", "", "string", "", "path of file that contains X509 certificate in PEM format"},
				{"key", "", "string", "", "path of file that contains X509 key in PEM format"},
				{"log-level", "L", "string", "", "log level: debug, info, warn, error, fatal (default 'info')"},
				{"log-file", "", "string", "", "log file path"},
			}
			count := 0
			flags.VisitAll(func(*pflag.Flag) { count++ })
			require.Equal(t, len(expected), count)
			for _, want := range expected {
				flag := flags.Lookup(want.name)
				require.NotNil(t, flag, want.name)
				require.Equal(t, want.shorthand, flag.Shorthand, want.name)
				require.Equal(t, want.kind, flag.Value.Type(), want.name)
				require.Equal(t, want.defaultValue, flag.DefValue, want.name)
				require.Equal(t, want.usage, flag.Usage, want.name)
			}
			require.NoError(t, flags.Parse([]string{"-V", "-L", "debug", "--listen-addr=http://127.0.0.1:3379"}))
			version, err := flags.GetBool("version")
			require.NoError(t, err)
			require.True(t, version)
			level, err := flags.GetString("log-level")
			require.NoError(t, err)
			require.Equal(t, "debug", level)
		})
	}
}
