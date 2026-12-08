// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mariadb_test

import (
	"fmt"
	"strconv"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
)

// slowJoin produces 10^12 rows, so it never finishes within a test run. The
// sequence engine cannot push the join down, so the server really executes it.
const slowJoin = "seq_1_to_1000000 a JOIN seq_1_to_1000000 b"

const cancelTimeout = 30 * time.Second

// queryScalar runs a query on cnxn and returns the first column of the first
// row as text.
func (s *MariaDBTestSuite) queryScalar(cnxn adbc.ConnectionWithContext, query string) string {
	stmt, err := cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, query))
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()

	s.Require().Truef(rdr.Next(), "no rows for %q: %v", query, rdr.Err())
	return rdr.RecordBatch().Column(0).ValueStr(0)
}

func (s *MariaDBTestSuite) connectionID(cnxn adbc.ConnectionWithContext) uint64 {
	id, err := strconv.ParseUint(s.queryScalar(cnxn, "SELECT CONNECTION_ID()"), 10, 64)
	s.Require().NoError(err)
	return id
}

// waitForRunningQuery waits until the server reports a statement running on
// the given connection, so Cancel targets a query that has really started.
func (s *MariaDBTestSuite) waitForRunningQuery(monitor adbc.ConnectionWithContext, id uint64) {
	query := fmt.Sprintf(
		"SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = %d AND COMMAND = 'Query'", id)
	deadline := time.Now().Add(cancelTimeout)
	for time.Now().Before(deadline) {
		if s.queryScalar(monitor, query) == "1" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	s.FailNow("query never started on the server")
}

func (s *MariaDBTestSuite) requireCancelled(err error) {
	var adbcErr adbc.Error
	s.Require().ErrorAs(err, &adbcErr)
	s.Equal(adbc.StatusCancelled, adbcErr.Code, "unexpected error: %v", err)
}

// cancelSetup opens a connection whose session is observed from a second
// connection, and returns a statement on the first.
func (s *MariaDBTestSuite) cancelSetup() (cnxn adbc.ConnectionWithContext, stmt adbc.StatementWithContext, id uint64, monitor adbc.ConnectionWithContext) {
	cnxn, err := s.db.Open(s.ctx)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(cnxn.Close(s.ctx)) })

	monitor, err = s.db.Open(s.ctx)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(monitor.Close(s.ctx)) })

	id = s.connectionID(cnxn)

	stmt, err = cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(stmt.Close(s.ctx)) })
	return cnxn, stmt, id, monitor
}

// TestCancelRunningQuery cancels a query while the server is still executing
// it, before any result set has been returned.
func (s *MariaDBTestSuite) TestCancelRunningQuery() {
	cnxn, stmt, id, monitor := s.cancelSetup()
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT COUNT(*) FROM "+slowJoin))

	done := make(chan error, 1)
	go func() {
		rdr, _, err := stmt.ExecuteQuery(s.ctx)
		if rdr != nil {
			for rdr.Next() {
			}
			err = rdr.Err()
			rdr.Release()
		}
		done <- err
	}()

	s.waitForRunningQuery(monitor, id)
	s.Require().NoError(stmt.(driverbase.StatementCanceler).Cancel(s.ctx))

	select {
	case err := <-done:
		s.requireCancelled(err)
	case <-time.After(cancelTimeout):
		s.FailNow("query was not cancelled")
	}

	// The session survives: same server connection, still usable.
	s.Equal(id, s.connectionID(cnxn))
}

// TestCancelWhileReading cancels a query whose result set is being streamed.
func (s *MariaDBTestSuite) TestCancelWhileReading() {
	cnxn, stmt, id, _ := s.cancelSetup()
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT a.seq FROM "+slowJoin))

	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()
	s.Require().True(rdr.Next(), "expected a first batch: %v", rdr.Err())

	s.Require().NoError(stmt.(driverbase.StatementCanceler).Cancel(s.ctx))

	done := make(chan error, 1)
	go func() {
		for rdr.Next() {
		}
		done <- rdr.Err()
	}()
	select {
	case err := <-done:
		s.requireCancelled(err)
	case <-time.After(cancelTimeout):
		s.FailNow("reader was not cancelled")
	}

	s.Equal(id, s.connectionID(cnxn))
}

// TestCancelWithoutActiveQuery reports INVALID_STATE when nothing runs.
func (s *MariaDBTestSuite) TestCancelWithoutActiveQuery() {
	_, stmt, _, _ := s.cancelSetup()
	err := stmt.(driverbase.StatementCanceler).Cancel(s.ctx)
	var adbcErr adbc.Error
	s.Require().ErrorAs(err, &adbcErr)
	s.Equal(adbc.StatusInvalidState, adbcErr.Code)
}
