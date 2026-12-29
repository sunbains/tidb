// Copyright 2026 PingCAP, Inc.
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

package accord

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStorePath(t *testing.T) {
	got, err := parsePath("distkv://10.0.0.1:7000?client=42")
	require.NoError(t, err)
	require.Equal(t, &target{router: "10.0.0.1:7000", client: 42}, got)
	got, err = parsePath("distkv://r:1?client=3&coord=m1:2379,m2:2379")
	require.NoError(t, err)
	require.Equal(t, &target{router: "r:1", client: 3, coord: []string{"m1:2379", "m2:2379"}}, got)
	_, err = parsePath("DistKV://r:1?client=1")
	require.NoError(t, err, "TiDB lowercases the scheme to pick the driver")

	for path, reason := range map[string]string{
		"tikv://r:1?client=1":               "scheme",
		"distkv://?client=1":                "no router",
		"distkv://a:1,b:2?client=1":         "one router",
		"distkv://r:1":                      "needs client=N",
		"distkv://r:1?pd=m:2379&client=1":   "unknown parameter \"pd\"",
		"distkv://r:1?etcd=e:2379&client=1": "unknown parameter \"etcd\"",
		"distkv://r:1?client=0":             "nonzero",
		"distkv://r:1?client=4294967296":    "nonzero 32-bit",
		"distkv://r:1?client=x":             "nonzero",
	} {
		_, err := parsePath(path)
		require.ErrorContains(t, err, reason, path)
	}
}

func TestOpenNamesTheProcess(t *testing.T) {
	st, err := Driver{}.Open("distkv://127.0.0.1:1?client=9")
	require.NoError(t, err, "dialing is lazy")
	require.Equal(t, "distkv-127.0.0.1:1-9", st.UUID())
	require.Equal(t, "distkv", st.Name())
	require.NoError(t, st.Close())
}
