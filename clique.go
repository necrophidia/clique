// Package clique provides a type-safe, generic wrapper around Oracle Database.
// It simplifies common operations like querying, inserting, updating, and deleting
// while providing a fluent API for building queries with parameterized statements.
//
// Example usage:
//
//	// Connect to Oracle
//	db, err := clique.Connect("oracle://user:pass@host:1521/service")
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer db.Close()
//
//	// Query entities
//	users, err := clique.Query[User](db, "users").
//	    WithFilter("status", clique.OpEqual, "active").
//	    WithOrderDesc("created_at").
//	    WithLimit(50).
//	    Select()
//
//	// Insert an entity
//	id, err := clique.Query[User](db, "users").Insert(&user)
package clique

import (
	"database/sql"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"

	_ "github.com/godror/godror"
)

// identifierPattern matches valid SQL identifiers: alphanumeric, underscores,
// dots (for schema.table or table.column), and optional star (*) for SELECT *.
// This prevents SQL injection through identifier interpolation.
var identifierPattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_.]*\*?$`)

// dangerousPattern detects SQL injection attempts in select expressions.
var dangerousPattern = regexp.MustCompile(`(?i)(;|--|\b(union|select|insert|update|delete|drop|alter|truncate|create|merge|grant|revoke|exec|execute)\b)`)

// validateExpression checks that a SQL expression does not contain injection patterns.
func validateExpression(expr string) error {
	if dangerousPattern.MatchString(expr) {
		return fmt.Errorf("clique: potentially unsafe SQL expression %q", expr)
	}
	return nil
}

// validOperators contains all allowed filter operators.
var validOperators = map[FilterOperator]bool{
	OpEqual:      true,
	OpNotEqual:   true,
	OpGreaterEqual: true,
	OpGreater:    true,
	OpLessEqual:  true,
	OpLess:       true,
	OpLike:       true,
	OpIn:         true,
	OpNotIn:      true,
	OpIsNull:     true,
	OpIsNotNull:  true,
}

// validJoinTypes contains all allowed join types.
var validJoinTypes = map[JoinType]bool{
	JoinLeft:  true,
	JoinInner: true,
	JoinRight: true,
}

// validateIdentifier checks that a string is a safe SQL identifier.
func validateIdentifier(name string) error {
	if !identifierPattern.MatchString(name) {
		return fmt.Errorf("clique: invalid identifier %q", name)
	}
	return nil
}

// validateIdentifiers checks that all strings are safe SQL identifiers.
func validateIdentifiers(names ...string) error {
	for _, name := range names {
		if err := validateIdentifier(name); err != nil {
			return err
		}
	}
	return nil
}

type (
	// DB represents a connection to an Oracle database.
	// It wraps the sql.DB and stores connection metadata.
	DB struct {
		conn *sql.DB
	}

	// QueryBuilder provides a fluent interface for constructing and executing
	// Oracle queries. It is generic over T, the entity type being queried.
	QueryBuilder[T any] struct {
		db      *DB
		table   string
		columns []string
		filters []filter
		joins   []join
		orderBy []orderClause
		groupBy []string
		limit   int
		offset  int
		scanner func(*sql.Rows) (T, error)
		err     error
	}

	filter struct {
		column   string
		operator FilterOperator
		value    interface{}
		isOr     bool
	}

	join struct {
		joinType       JoinType
		table          string
		sourceColumn   string
		foreignColumn  string
	}

	orderClause struct {
		column string
		desc   bool
	}

	// FilterOperator represents valid comparison operators for queries.
	// Use the predefined constants (OpEqual, OpGreater, etc.) for type safety.
	FilterOperator string

	// JoinType represents valid SQL JOIN types.
	JoinType string
)

const (
	// OpEqual filters for equality (=)
	OpEqual FilterOperator = "="
	// OpNotEqual filters for inequality (!=)
	OpNotEqual FilterOperator = "!="
	// OpGreaterEqual filters for greater than or equal (>=)
	OpGreaterEqual FilterOperator = ">="
	// OpGreater filters for strictly greater than (>)
	OpGreater FilterOperator = ">"
	// OpLessEqual filters for less than or equal (<=)
	OpLessEqual FilterOperator = "<="
	// OpLess filters for strictly less than (<)
	OpLess FilterOperator = "<"
	// OpLike filters using pattern matching (LIKE)
	OpLike FilterOperator = "LIKE"
	// OpIn filters for membership in a list (IN)
	// Value must be a slice, e.g., []string{"a", "b", "c"}
	OpIn FilterOperator = "IN"
	// OpNotIn filters for non-membership in a list (NOT IN)
	// Value must be a slice
	OpNotIn FilterOperator = "NOT IN"
	// OpIsNull filters for NULL values (IS NULL)
	// Value is ignored when using this operator
	OpIsNull FilterOperator = "IS NULL"
	// OpIsNotNull filters for non-NULL values (IS NOT NULL)
	// Value is ignored when using this operator
	OpIsNotNull FilterOperator = "IS NOT NULL"

	// JoinLeft represents a LEFT JOIN
	JoinLeft JoinType = "LEFT JOIN"
	// JoinInner represents an INNER JOIN
	JoinInner JoinType = "INNER JOIN"
	// JoinRight represents a RIGHT JOIN
	JoinRight JoinType = "RIGHT JOIN"
)

// Connect establishes a connection to an Oracle database using the godror driver.
//
// The connection string should follow the godror format:
//
//	oracle://user:password@host:port/service_name
//	user/password@host:port/service_name
//
// Returns a DB instance and any connection error.
//
// Example:
//
//	db, err := clique.Connect("oracle://admin:secret@localhost:1521/ORCL")
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer db.Close()
func Connect(connectionString string) (*DB, error) {
	conn, err := sql.Open("godror", connectionString)
	if err != nil {
		return nil, fmt.Errorf("clique: failed to open connection: %w", err)
	}
	if err = conn.Ping(); err != nil {
		conn.Close()
		return nil, fmt.Errorf("clique: failed to ping database: %w", err)
	}
	return &DB{conn: conn}, nil
}

// Close closes the database connection.
func (db *DB) Close() error {
	return db.conn.Close()
}

// Conn returns the underlying *sql.DB for advanced operations
// not covered by this wrapper.
func (db *DB) Conn() *sql.DB {
	return db.conn
}

// Execute runs a raw SQL statement with parameterized arguments.
// Returns the number of rows affected.
//
// Example:
//
//	affected, err := db.Execute("UPDATE users SET status = :1 WHERE id = :2", "inactive", 42)
func (db *DB) Execute(query string, args ...interface{}) (int64, error) {
	tx, err := db.conn.Begin()
	if err != nil {
		return 0, fmt.Errorf("clique: begin transaction: %w", err)
	}

	result, err := tx.Exec(query, args...)
	if err != nil {
		tx.Rollback()
		log.Println("clique", "execute", "error", err)
		return 0, err
	}

	if err = tx.Commit(); err != nil {
		return 0, fmt.Errorf("clique: commit: %w", err)
	}

	return result.RowsAffected()
}

// Query creates a new QueryBuilder for the specified table.
// The type parameter T specifies the Go struct type that rows will be
// scanned into. A scanner function must be provided via WithScanner
// before calling Select or Get.
//
// Example:
//
//	type User struct {
//	    ID     int
//	    Name   string
//	    Email  string
//	    Status string
//	}
//
//	users, err := clique.Query[User](db, "users").
//	    WithScanner(func(rows *sql.Rows) (User, error) {
//	        var u User
//	        err := rows.Scan(&u.ID, &u.Name, &u.Email, &u.Status)
//	        return u, err
//	    }).
//	    WithFilter("status", clique.OpEqual, "active").
//	    Select()
func Query[T any](db *DB, table string) *QueryBuilder[T] {
	return &QueryBuilder[T]{
		db:    db,
		table: table,
		err:   validateIdentifier(table),
	}
}

// WithScanner sets the row scanner function used to map database rows
// to the target struct type T. This must be called before Select or Get.
//
// The scanner receives a *sql.Rows positioned at the current row and
// should call rows.Scan() to populate the struct fields.
//
// Returns the QueryBuilder for method chaining.
func (qb *QueryBuilder[T]) WithScanner(scanner func(*sql.Rows) (T, error)) *QueryBuilder[T] {
	qb.scanner = scanner
	return qb
}

// WithColumns specifies which columns to select. If not called,
// SELECT * is used.
//
// Returns the QueryBuilder for method chaining.
//
// Example:
//
//	users, err := clique.Query[User](db, "users").
//	    WithColumns("id", "name", "email").
//	    WithScanner(scanUser).
//	    Select()
func (qb *QueryBuilder[T]) WithColumns(columns ...string) *QueryBuilder[T] {
	if qb.err == nil {
		for _, col := range columns {
			if err := validateExpression(col); err != nil {
				qb.err = err
				break
			}
		}
	}
	qb.columns = columns
	return qb
}

// WithFilter adds a filter condition to the query.
// Can be called multiple times to add multiple filters (AND logic by default).
//
// For OpIn/OpNotIn, pass a slice as the value.
// For OpIsNull/OpIsNotNull, the value is ignored.
//
// Returns the QueryBuilder for method chaining.
//
// Example:
//
//	users, err := clique.Query[User](db, "users").
//	    WithFilter("status", clique.OpEqual, "active").
//	    WithFilter("age", clique.OpGreaterEqual, 18).
//	    WithScanner(scanUser).
//	    Select()
func (qb *QueryBuilder[T]) WithFilter(column string, operator FilterOperator, value interface{}) *QueryBuilder[T] {
	if qb.err == nil {
		if err := validateIdentifier(column); err != nil {
			qb.err = err
		} else if !validOperators[operator] {
			qb.err = fmt.Errorf("clique: invalid operator %q", string(operator))
		}
	}
	qb.filters = append(qb.filters, filter{
		column:   column,
		operator: operator,
		value:    value,
		isOr:     false,
	})
	return qb
}

// WithOrFilter adds a filter condition joined with OR instead of AND.
//
// Returns the QueryBuilder for method chaining.
//
// Example:
//
//	users, err := clique.Query[User](db, "users").
//	    WithFilter("status", clique.OpEqual, "active").
//	    WithOrFilter("role", clique.OpEqual, "admin").
//	    WithScanner(scanUser).
//	    Select()
func (qb *QueryBuilder[T]) WithOrFilter(column string, operator FilterOperator, value interface{}) *QueryBuilder[T] {
	if qb.err == nil {
		if err := validateIdentifier(column); err != nil {
			qb.err = err
		} else if !validOperators[operator] {
			qb.err = fmt.Errorf("clique: invalid operator %q", string(operator))
		}
	}
	qb.filters = append(qb.filters, filter{
		column:   column,
		operator: operator,
		value:    value,
		isOr:     true,
	})
	return qb
}

// WithJoin adds a JOIN clause to the query. Defaults to LEFT JOIN if
// JoinLeft is specified.
//
// Parameters:
//   - joinType: Type of join (JoinLeft, JoinInner, JoinRight)
//   - table: Table to join
//   - sourceColumn: Column from the source/joined table (format: "table.column")
//   - foreignColumn: Column to match against (format: "table.column")
//
// Returns the QueryBuilder for method chaining.
//
// Example:
//
//	results, err := clique.Query[UserOrder](db, "users").
//	    WithJoin(clique.JoinLeft, "orders", "orders.user_id", "users.id").
//	    WithColumns("users.name", "orders.total").
//	    WithScanner(scanUserOrder).
//	    Select()
func (qb *QueryBuilder[T]) WithJoin(joinType JoinType, table, sourceColumn, foreignColumn string) *QueryBuilder[T] {
	if qb.err == nil {
		if !validJoinTypes[joinType] {
			qb.err = fmt.Errorf("clique: invalid join type %q", string(joinType))
		} else if err := validateIdentifiers(table, sourceColumn, foreignColumn); err != nil {
			qb.err = err
		}
	}
	qb.joins = append(qb.joins, join{
		joinType:      joinType,
		table:         table,
		sourceColumn:  sourceColumn,
		foreignColumn: foreignColumn,
	})
	return qb
}

// WithOrder adds an ascending sort order on the specified column.
// Can be called multiple times to sort by multiple columns.
//
// Returns the QueryBuilder for method chaining.
//
// Example:
//
//	users, err := clique.Query[User](db, "users").
//	    WithOrder("name").
//	    WithScanner(scanUser).
//	    Select()
func (qb *QueryBuilder[T]) WithOrder(column string) *QueryBuilder[T] {
	if qb.err == nil {
		qb.err = validateIdentifier(column)
	}
	qb.orderBy = append(qb.orderBy, orderClause{column: column, desc: false})
	return qb
}

// WithOrderDesc adds a descending sort order on the specified column.
// Can be called multiple times to sort by multiple columns.
//
// Returns the QueryBuilder for method chaining.
//
// Example:
//
//	users, err := clique.Query[User](db, "users").
//	    WithOrderDesc("created_at").
//	    WithScanner(scanUser).
//	    Select()
func (qb *QueryBuilder[T]) WithOrderDesc(column string) *QueryBuilder[T] {
	if qb.err == nil {
		qb.err = validateIdentifier(column)
	}
	qb.orderBy = append(qb.orderBy, orderClause{column: column, desc: true})
	return qb
}

// WithGroupBy adds GROUP BY columns to the query.
//
// Returns the QueryBuilder for method chaining.
//
// Example:
//
//	results, err := clique.Query[StatusCount](db, "users").
//	    WithColumns("status", "COUNT(*) as total").
//	    WithGroupBy("status").
//	    WithScanner(scanStatusCount).
//	    Select()
func (qb *QueryBuilder[T]) WithGroupBy(columns ...string) *QueryBuilder[T] {
	if qb.err == nil {
		qb.err = validateIdentifiers(columns...)
	}
	qb.groupBy = append(qb.groupBy, columns...)
	return qb
}

// WithLimit sets the maximum number of rows to return.
// Uses Oracle's FETCH FIRST N ROWS ONLY syntax (Oracle 12c+).
// A limit of 0 or negative is ignored.
//
// Returns the QueryBuilder for method chaining.
//
// Example:
//
//	users, err := clique.Query[User](db, "users").
//	    WithLimit(10).
//	    WithScanner(scanUser).
//	    Select()
func (qb *QueryBuilder[T]) WithLimit(limit int) *QueryBuilder[T] {
	if limit > 0 {
		qb.limit = limit
	}
	return qb
}

// WithOffset sets the number of rows to skip before returning results.
// Uses Oracle's OFFSET N ROWS syntax (Oracle 12c+).
// An offset of 0 or negative is ignored.
//
// Returns the QueryBuilder for method chaining.
//
// Example:
//
//	// Page 3 with 10 items per page
//	users, err := clique.Query[User](db, "users").
//	    WithOffset(20).
//	    WithLimit(10).
//	    WithScanner(scanUser).
//	    Select()
func (qb *QueryBuilder[T]) WithOffset(offset int) *QueryBuilder[T] {
	if offset > 0 {
		qb.offset = offset
	}
	return qb
}

// Select executes the query and returns all matching rows.
//
// Returns an error if no scanner has been set via WithScanner.
//
// Example:
//
//	users, err := clique.Query[User](db, "users").
//	    WithFilter("status", clique.OpEqual, "active").
//	    WithOrderDesc("created_at").
//	    WithLimit(50).
//	    WithScanner(scanUser).
//	    Select()
func (qb *QueryBuilder[T]) Select() ([]T, error) {
	if qb.err != nil {
		return nil, qb.err
	}
	if qb.scanner == nil {
		return nil, errors.New("clique: scanner is required, call WithScanner first")
	}

	query, args := qb.buildSelect()

	rows, err := qb.db.conn.Query(query, args...)
	if err != nil {
		log.Println("clique", qb.table, "select-error", err)
		return nil, err
	}
	defer rows.Close()

	var result []T
	for rows.Next() {
		entity, err := qb.scanner(rows)
		if err != nil {
			log.Println("clique", qb.table, "scan-error", err)
			return nil, err
		}
		result = append(result, entity)
	}

	if err = rows.Err(); err != nil {
		return nil, err
	}

	return result, nil
}

// Get executes the query and returns the first matching row.
// Returns nil (not an error) if no rows match.
//
// Returns an error if no scanner has been set via WithScanner.
//
// Example:
//
//	user, err := clique.Query[User](db, "users").
//	    WithFilter("email", clique.OpEqual, "john@example.com").
//	    WithLimit(1).
//	    WithScanner(scanUser).
//	    Get()
//	if user == nil {
//	    // not found
//	}
func (qb *QueryBuilder[T]) Get() (*T, error) {
	if qb.limit == 0 {
		qb.limit = 1
	}

	result, err := qb.Select()
	if err != nil {
		return nil, err
	}

	if len(result) > 0 {
		return &result[0], nil
	}

	return nil, nil
}

// Count returns the count of rows matching the current query filters.
//
// Example:
//
//	count, err := clique.Query[User](db, "users").
//	    WithFilter("status", clique.OpEqual, "active").
//	    Count()
func (qb *QueryBuilder[T]) Count() (int64, error) {
	if qb.err != nil {
		return 0, qb.err
	}

	var sb strings.Builder
	var args []interface{}
	paramIdx := 1

	sb.WriteString("SELECT COUNT(*) FROM ")
	sb.WriteString(qb.table)

	qb.writeJoins(&sb)
	paramIdx = qb.writeWhere(&sb, &args, paramIdx)
	_ = paramIdx

	var count int64
	err := qb.db.conn.QueryRow(sb.String(), args...).Scan(&count)
	if err != nil {
		log.Println("clique", qb.table, "count-error", err)
		return 0, err
	}

	return count, nil
}

// Insert inserts a new row into the table. The columns and values maps
// specify the data to insert. Returns the generated ID if returningColumn
// is specified (using Oracle's RETURNING INTO clause).
//
// Parameters:
//   - data: Map of column name to value
//   - returningColumn: Column whose value to return after insert (e.g., "id").
//     Pass empty string to skip RETURNING clause.
//
// Example:
//
//	id, err := clique.Query[User](db, "users").Insert(map[string]interface{}{
//	    "name":   "John Doe",
//	    "email":  "john@example.com",
//	    "status": "active",
//	}, "id")
func (qb *QueryBuilder[T]) Insert(data map[string]interface{}, returningColumn string) (interface{}, error) {
	if qb.err != nil {
		return nil, qb.err
	}
	if len(data) == 0 {
		return nil, errors.New("clique: no data provided for insert")
	}
	for col := range data {
		if err := validateIdentifier(col); err != nil {
			return nil, err
		}
	}
	if returningColumn != "" {
		if err := validateIdentifier(returningColumn); err != nil {
			return nil, err
		}
	}

	var sb strings.Builder
	columns := make([]string, 0, len(data))
	placeholders := make([]string, 0, len(data))
	args := make([]interface{}, 0, len(data))
	paramIdx := 1

	for col, val := range data {
		columns = append(columns, col)
		placeholders = append(placeholders, fmt.Sprintf(":%d", paramIdx))
		args = append(args, val)
		paramIdx++
	}

	sb.WriteString("INSERT INTO ")
	sb.WriteString(qb.table)
	sb.WriteString(" (")
	sb.WriteString(strings.Join(columns, ", "))
	sb.WriteString(") VALUES (")
	sb.WriteString(strings.Join(placeholders, ", "))
	sb.WriteString(")")

	if returningColumn != "" {
		sb.WriteString(" RETURNING ")
		sb.WriteString(returningColumn)
		sb.WriteString(" INTO :")
		sb.WriteString(fmt.Sprintf("%d", paramIdx))

		var returnedID interface{}
		args = append(args, sql.Named(fmt.Sprintf("%d", paramIdx), sql.Out{Dest: &returnedID}))

		tx, err := qb.db.conn.Begin()
		if err != nil {
			return nil, fmt.Errorf("clique: begin transaction: %w", err)
		}

		_, err = tx.Exec(sb.String(), args...)
		if err != nil {
			tx.Rollback()
			log.Println("clique", qb.table, "insert-error", err)
			return nil, err
		}

		if err = tx.Commit(); err != nil {
			return nil, fmt.Errorf("clique: commit: %w", err)
		}

		return returnedID, nil
	}

	tx, err := qb.db.conn.Begin()
	if err != nil {
		return nil, fmt.Errorf("clique: begin transaction: %w", err)
	}

	_, err = tx.Exec(sb.String(), args...)
	if err != nil {
		tx.Rollback()
		log.Println("clique", qb.table, "insert-error", err)
		return nil, err
	}

	if err = tx.Commit(); err != nil {
		return nil, fmt.Errorf("clique: commit: %w", err)
	}

	return nil, nil
}

// Update updates rows matching the current query filters.
// Returns the number of rows affected.
//
// Example:
//
//	affected, err := clique.Query[User](db, "users").
//	    WithFilter("id", clique.OpEqual, 42).
//	    Update(map[string]interface{}{
//	        "status": "inactive",
//	        "name":   "Updated Name",
//	    })
func (qb *QueryBuilder[T]) Update(data map[string]interface{}) (int64, error) {
	if qb.err != nil {
		return 0, qb.err
	}
	if len(data) == 0 {
		return 0, errors.New("clique: no data provided for update")
	}
	for col := range data {
		if err := validateIdentifier(col); err != nil {
			return 0, err
		}
	}

	var sb strings.Builder
	args := make([]interface{}, 0, len(data)+len(qb.filters))
	paramIdx := 1

	sb.WriteString("UPDATE ")
	sb.WriteString(qb.table)
	sb.WriteString(" SET ")

	setClauses := make([]string, 0, len(data))
	for col, val := range data {
		setClauses = append(setClauses, fmt.Sprintf("%s = :%d", col, paramIdx))
		args = append(args, val)
		paramIdx++
	}
	sb.WriteString(strings.Join(setClauses, ", "))

	paramIdx = qb.writeWhere(&sb, &args, paramIdx)
	_ = paramIdx

	tx, err := qb.db.conn.Begin()
	if err != nil {
		return 0, fmt.Errorf("clique: begin transaction: %w", err)
	}

	result, err := tx.Exec(sb.String(), args...)
	if err != nil {
		tx.Rollback()
		log.Println("clique", qb.table, "update-error", err)
		return 0, err
	}

	if err = tx.Commit(); err != nil {
		return 0, fmt.Errorf("clique: commit: %w", err)
	}

	return result.RowsAffected()
}

// Delete removes all rows matching the current query filters.
// Returns the number of rows affected.
//
// Warning: Without filters, this will delete ALL rows in the table.
//
// Example:
//
//	// Delete inactive users
//	affected, err := clique.Query[User](db, "users").
//	    WithFilter("status", clique.OpEqual, "inactive").
//	    Delete()
//
//	// Delete a specific user
//	affected, err := clique.Query[User](db, "users").
//	    WithFilter("id", clique.OpEqual, 42).
//	    Delete()
func (qb *QueryBuilder[T]) Delete() (int64, error) {
	if qb.err != nil {
		return 0, qb.err
	}

	var sb strings.Builder
	var args []interface{}
	paramIdx := 1

	sb.WriteString("DELETE FROM ")
	sb.WriteString(qb.table)

	paramIdx = qb.writeWhere(&sb, &args, paramIdx)
	_ = paramIdx

	tx, err := qb.db.conn.Begin()
	if err != nil {
		return 0, fmt.Errorf("clique: begin transaction: %w", err)
	}

	result, err := tx.Exec(sb.String(), args...)
	if err != nil {
		tx.Rollback()
		log.Println("clique", qb.table, "delete-error", err)
		return 0, err
	}

	if err = tx.Commit(); err != nil {
		return 0, fmt.Errorf("clique: commit: %w", err)
	}

	return result.RowsAffected()
}

// buildSelect constructs the full SELECT query string and argument list.
func (qb *QueryBuilder[T]) buildSelect() (string, []interface{}) {
	var sb strings.Builder
	var args []interface{}
	paramIdx := 1

	sb.WriteString("SELECT ")

	if len(qb.columns) > 0 {
		sb.WriteString(strings.Join(qb.columns, ", "))
	} else {
		sb.WriteString("*")
	}

	sb.WriteString(" FROM ")
	sb.WriteString(qb.table)

	qb.writeJoins(&sb)
	paramIdx = qb.writeWhere(&sb, &args, paramIdx)
	_ = paramIdx
	qb.writeGroupBy(&sb)
	qb.writeOrderBy(&sb)
	qb.writePagination(&sb)

	return sb.String(), args
}

// writeJoins appends JOIN clauses to the query builder.
func (qb *QueryBuilder[T]) writeJoins(sb *strings.Builder) {
	for _, j := range qb.joins {
		sb.WriteString(" ")
		sb.WriteString(string(j.joinType))
		sb.WriteString(" ")
		sb.WriteString(j.table)
		sb.WriteString(" ON ")
		sb.WriteString(j.sourceColumn)
		sb.WriteString(" = ")
		sb.WriteString(j.foreignColumn)
	}
}

// writeWhere appends WHERE clauses with parameterized placeholders.
func (qb *QueryBuilder[T]) writeWhere(sb *strings.Builder, args *[]interface{}, paramIdx int) int {
	if len(qb.filters) == 0 {
		return paramIdx
	}

	sb.WriteString(" WHERE ")

	for i, f := range qb.filters {
		if i > 0 {
			if f.isOr {
				sb.WriteString(" OR ")
			} else {
				sb.WriteString(" AND ")
			}
		}

		switch f.operator {
		case OpIsNull, OpIsNotNull:
			sb.WriteString(f.column)
			sb.WriteString(" ")
			sb.WriteString(string(f.operator))

		case OpIn, OpNotIn:
			sb.WriteString(f.column)
			sb.WriteString(" ")
			sb.WriteString(string(f.operator))
			sb.WriteString(" (")

			values := toSlice(f.value)
			placeholders := make([]string, 0, len(values))
			for _, v := range values {
				placeholders = append(placeholders, fmt.Sprintf(":%d", paramIdx))
				*args = append(*args, v)
				paramIdx++
			}
			sb.WriteString(strings.Join(placeholders, ", "))
			sb.WriteString(")")

		default:
			sb.WriteString(f.column)
			sb.WriteString(" ")
			sb.WriteString(string(f.operator))
			sb.WriteString(fmt.Sprintf(" :%d", paramIdx))
			*args = append(*args, f.value)
			paramIdx++
		}
	}

	return paramIdx
}

// writeGroupBy appends GROUP BY clause.
func (qb *QueryBuilder[T]) writeGroupBy(sb *strings.Builder) {
	if len(qb.groupBy) > 0 {
		sb.WriteString(" GROUP BY ")
		sb.WriteString(strings.Join(qb.groupBy, ", "))
	}
}

// writeOrderBy appends ORDER BY clause.
func (qb *QueryBuilder[T]) writeOrderBy(sb *strings.Builder) {
	if len(qb.orderBy) == 0 {
		return
	}

	sb.WriteString(" ORDER BY ")
	clauses := make([]string, 0, len(qb.orderBy))
	for _, o := range qb.orderBy {
		clause := o.column
		if o.desc {
			clause += " DESC"
		} else {
			clause += " ASC"
		}
		clauses = append(clauses, clause)
	}
	sb.WriteString(strings.Join(clauses, ", "))
}

// writePagination appends Oracle 12c+ OFFSET/FETCH pagination.
func (qb *QueryBuilder[T]) writePagination(sb *strings.Builder) {
	if qb.offset > 0 {
		sb.WriteString(fmt.Sprintf(" OFFSET %d ROWS", qb.offset))
	}
	if qb.limit > 0 {
		if qb.offset == 0 {
			sb.WriteString(" OFFSET 0 ROWS")
		}
		sb.WriteString(fmt.Sprintf(" FETCH FIRST %d ROWS ONLY", qb.limit))
	}
}

// toSlice converts an interface{} to []interface{}.
// Supports []string, []int, []int64, []float64, and []interface{}.
func toSlice(value interface{}) []interface{} {
	switch v := value.(type) {
	case []interface{}:
		return v
	case []string:
		result := make([]interface{}, len(v))
		for i, s := range v {
			result[i] = s
		}
		return result
	case []int:
		result := make([]interface{}, len(v))
		for i, n := range v {
			result[i] = n
		}
		return result
	case []int64:
		result := make([]interface{}, len(v))
		for i, n := range v {
			result[i] = n
		}
		return result
	case []float64:
		result := make([]interface{}, len(v))
		for i, n := range v {
			result[i] = n
		}
		return result
	default:
		return []interface{}{value}
	}
}
