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
	"time"

	"github.com/pingcap/tidb/pkg/domain"
	tidbsession "github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// sqlStore bootstraps TiDB over the Accord store on an in-memory dist-kv.
func sqlStore(t *testing.T) (*Store, *fakeStore) {
	f := newFakeStore()
	st := NewStore(f, 7, "accord-test", nil)
	vardef.SetSchemaLease(500 * time.Millisecond)
	tidbsession.DisableStats4Test()
	domain.DisablePlanReplayerBackgroundJob4Test()
	dom, err := tidbsession.BootstrapSession(st)
	require.NoError(t, err)
	t.Cleanup(func() {
		dom.Close()
		require.NoError(t, st.Close())
	})
	return st, f
}

func TestSQLOverAccord(t *testing.T) {
	st, _ := sqlStore(t)
	tk := testkit.NewTestKit(t, st)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, v varchar(16), k int, unique key uk (k), key kv (v))")
	tk.MustExec("insert into t values (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)")
	tk.MustQuery("select id, v from t where id >= 2 order by id").Check(testkit.Rows("2 b", "3 c"))
	tk.MustQuery("select count(*), sum(k) from t").Check(testkit.Rows("3 60"))
	tk.MustQuery("select id from t where v = 'b'").Check(testkit.Rows("2"))
	tk.MustQuery("select id from t order by id desc limit 1").Check(testkit.Rows("3"))

	tk.MustExec("update t set v = 'bb' where id = 2")
	tk.MustExec("delete from t where id = 3")
	tk.MustQuery("select id, v from t order by id").Check(testkit.Rows("1 a", "2 bb"))
	tk.MustQuery("select id from t use index (kv) where v = 'bb'").Check(testkit.Rows("2"))
	tk.MustGetErrMsg("insert into t values (4, 'd', 10)", "[kv:1062]Duplicate entry '10' for key 't.uk'")

	// Read-your-writes in an explicit transaction, then a rollback.
	tk.MustExec("begin")
	tk.MustExec("insert into t values (5, 'e', 50)")
	tk.MustQuery("select count(*) from t").Check(testkit.Rows("3"))
	tk.MustExec("rollback")
	tk.MustQuery("select count(*) from t").Check(testkit.Rows("2"))

	// Savepoints restore the buffer.
	tk.MustExec("begin")
	tk.MustExec("insert into t values (6, 'f', 60)")
	tk.MustExec("savepoint s1")
	tk.MustExec("insert into t values (7, 'g', 70)")
	tk.MustExec("rollback to s1")
	tk.MustExec("commit")
	tk.MustQuery("select id from t order by id").Check(testkit.Rows("1", "2", "6"))
}

func TestSQLWriteConflict(t *testing.T) {
	st, _ := sqlStore(t)
	tk1 := testkit.NewTestKit(t, st)
	tk2 := testkit.NewTestKit(t, st)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	tk1.MustExec("create table c (id int primary key, n int)")
	tk1.MustExec("insert into c values (1, 0)")
	tk1.MustExec("set @@tidb_disable_txn_auto_retry = 1")
	tk1.MustExec("begin optimistic")
	tk1.MustExec("update c set n = n + 1 where id = 1")
	tk2.MustExec("update c set n = n + 10 where id = 1")
	err := tk1.ExecToErr("commit")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Write conflict")
	tk1.MustQuery("select n from c").Check(testkit.Rows("10"))
}
