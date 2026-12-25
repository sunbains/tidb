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
	"context"
	"fmt"
	"os"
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
	return sqlStoreWith(t, nil)
}

// sqlStoreWith bootstraps it with md-server as PD when meta is non-nil.
func sqlStoreWith(t *testing.T, meta *pdServices) (*Store, *fakeStore) {
	f := newFakeStore()
	client := uint32(7)
	if meta != nil {
		var err error
		client, err = meta.allocClient(context.Background())
		require.NoError(t, err)
	}
	st := NewStore(f, client, "accord-test", nil)
	st.meta = meta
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

func TestSQLAnalyzeAndAdminCheck(t *testing.T) {
	old := pageRows
	pageRows = 3 // every scan resumes across pages
	t.Cleanup(func() { pageRows = old })
	st, _ := sqlStore(t)
	tk := testkit.NewTestKit(t, st)
	tk.MustExec("use test")
	tk.MustExec("create table a (id int primary key, v int, s varchar(8), key iv (v), unique key us (s))")
	for i := 1; i <= 50; i++ {
		tk.MustExec("insert into a values (?, ?, ?)", i, i%7, fmt.Sprintf("s%02d", i))
	}
	tk.MustExec("admin check table a")
	tk.MustExec("admin check index a iv")
	tk.MustQuery("admin checksum table a").CheckAt([]int{0, 1}, testkit.Rows("test a"))
	tk.MustExec("analyze table a")
	tk.MustQuery("select count(*) from mysql.stats_histograms where table_id = (select tidb_table_id from information_schema.tables where table_name = 'a' and table_schema = 'test')").Check(testkit.Rows("5"))

	// Reads a pushed-down plan must agree with: filters, grouping, ordering
	// in both directions, limits and index lookups.
	tk.MustQuery("select v, count(*) from a group by v order by v").Check(testkit.Rows(
		"0 7", "1 8", "2 7", "3 7", "4 7", "5 7", "6 7"))
	tk.MustQuery("select id from a where v = 3 order by id desc limit 2").Check(testkit.Rows("45", "38"))
	tk.MustQuery("select id from a use index (iv) where v between 5 and 6 and id < 14 order by id").Check(testkit.Rows("5", "6", "12", "13"))
	tk.MustQuery("select s from a where id > 47 order by id desc").Check(testkit.Rows("s50", "s49", "s48"))
	tk.MustQuery("select max(id), min(s) from a where v <> 0").Check(testkit.Rows("50 s01"))

	// Add an index over existing rows, then check it.
	tk.MustExec("alter table a add index ivs (v, s)")
	tk.MustExec("admin check index a ivs")
	tk.MustQuery("select count(*) from a use index (ivs) where v = 1").Check(testkit.Rows("8"))
	tk.MustExec("drop table a")
	tk.MustGetErrCode("select * from a", 1146)
}

// TestLiveSQLWithMdServer bootstraps TiDB with md-server, named by
// ACCORD_LIVE_PD, as its PD, over the in-memory dist-kv.
func TestLiveSQLWithMdServer(t *testing.T) {
	pdAddr := os.Getenv("ACCORD_LIVE_PD")
	if pdAddr == "" {
		t.Skip("ACCORD_LIVE_PD names no md-server")
	}
	meta, err := dialPD(context.Background(), []string{pdAddr})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, meta.close()) })
	st, _ := sqlStoreWith(t, meta)
	require.NotNil(t, st.GetPDClient())
	tk := testkit.NewTestKit(t, st)
	tk.MustExec("use test")
	tk.MustExec("create table m (id int primary key, v int)")
	tk.MustExec("insert into m values (1, 1), (2, 4)")
	tk.MustQuery("select sum(v) from m").Check(testkit.Rows("5"))
	tk.MustExec("create resource group rg1 ru_per_sec = 1000")
	tk.MustQuery("select name, ru_per_sec from information_schema.resource_groups where name = 'rg1'").Check(testkit.Rows("rg1 1000"))
	tk.MustExec("drop resource group rg1")
}
