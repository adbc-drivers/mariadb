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

package mariadb

import (
	"context"
	"strconv"
	"time"

	sqlwrapper "github.com/adbc-drivers/driverbase-go/sqlwrapper"
)

// killQueryTimeout bounds how long Cancel waits for KILL QUERY when the
// caller's context has no deadline.
const killQueryTimeout = 10 * time.Second

var _ sqlwrapper.QueryInterrupter = (*mariadbStatement)(nil)

// InterruptQuery stops the statement's running query with KILL QUERY, sent
// over a separate connection from the pool.
//
// It deliberately does not cancel the query context: go-sql-driver/mysql
// closes the network connection when a context is cancelled while a query or
// its result set is open, which would leave the ADBC connection unusable.
// KILL QUERY aborts only the statement; the server reports
// ER_QUERY_INTERRUPTED to the reader, which is mapped to ADBC CANCELLED, and
// the session stays open.
//
// If KILL QUERY cannot be sent, it falls back to cancelling the context so
// the operation still stops, at the cost of the connection.
func (s *mariadbStatement) InterruptQuery(ctx context.Context, cancelQuery context.CancelFunc) error {
	conn := s.Conn.Derived.(*mariadbConnectionImpl)

	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, killQueryTimeout)
		defer cancel()
	}

	// The ID comes from the server as an integer, so formatting it into the
	// statement is safe; KILL does not accept placeholders.
	_, err := s.Conn.Db.ExecContext(ctx, "KILL QUERY "+strconv.FormatUint(conn.connectionID, 10))
	if err != nil {
		conn.Logger.Warn("KILL QUERY failed, closing connection to cancel query",
			"connection_id", conn.connectionID, "error", err)
		cancelQuery()
	}
	return nil
}
