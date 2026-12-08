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
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	sqlwrapper "github.com/adbc-drivers/driverbase-go/sqlwrapper"
	mariadbwire "github.com/go-sql-driver/mysql"
)

// killQueryTimeout bounds how long Cancel waits for KILL QUERY when the
// caller's context has no deadline. The C API cancels with
// context.Background(), and Cancel holds the statement's execution lock.
const killQueryTimeout = 10 * time.Second

var _ sqlwrapper.QueryInterrupter = (*mariadbStatement)(nil)

// InterruptQuery stops the statement's running query with KILL QUERY, sent
// over a control connection that bypasses the pool.
//
// It does not cancel the query context when KILL QUERY succeeds:
// go-sql-driver/mysql closes the network connection when a context is
// cancelled while a query or its result set is open, which would leave the
// ADBC connection unusable. KILL QUERY aborts only the statement; the server
// reports ER_QUERY_INTERRUPTED, which is mapped to ADBC CANCELLED.
//
// If the server identity is unknown or KILL QUERY fails, the query context is
// cancelled instead, so the client is unblocked at the cost of the connection.
func (s *mariadbStatement) InterruptQuery(ctx context.Context, cancelQuery context.CancelFunc) error {
	c := s.Conn.Derived.(*mariadbConnectionImpl)
	if c.serverUID == "" {
		// Server doesn't support SERVER_UID, unblock the client by canceling the reader context
		cancelQuery()
		return nil
	}

	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, killQueryTimeout)
		defer cancel()
	}

	// Bypass the connection pool
	control, err := c.Db.Driver().(databaseConnector).Connect(ctx)
	if err != nil {
		// Unblock the client (albeit this closes the socket, and makes the connection unusable)
		cancelQuery()
		return err
	}
	// Check the backend identity in the same command as KILL so a routed
	// control connection cannot interrupt a session on a different server.
	query := fmt.Sprintf("IF BINARY @@GLOBAL.server_uid = X'%x' THEN KILL QUERY %d; ELSE SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'server UID mismatch'; END IF", c.serverUID, c.sessionID)
	_, err = control.(driver.ExecerContext).ExecContext(ctx, query, nil)
	closeErr := control.Close()
	if err != nil {
		// Ditto here
		cancelQuery()
	}
	var wireErr *mariadbwire.MySQLError
	if errors.As(err, &wireErr) && wireErr.Number == 1644 {
		return s.Base().ErrorHelper.InvalidState("control connection reached a different MariaDB server")
	}
	return errors.Join(err, closeErr)
}
