# clique - Oracle Database Extended

A type-safe, generic wrapper for Oracle Database. Provides a fluent API for building queries and performing CRUD operations with parameterized statements.

Available for both **Go** and **.NET 8**.

## Features

- **Type-safe generics** - Compile-time type checking for all operations
- **Fluent API** - Chainable methods for building queries
- **Parameterized queries** - All values use bind parameters, never string concatenation
- **Identifier validation** - Table names, columns, operators, and join types are validated against injection
- **Pagination support** - Oracle 12c+ OFFSET/FETCH syntax
- **JOIN support** - LEFT, INNER, and RIGHT joins
- **Filter operators** - Type-safe operators (=, !=, >, <, IN, LIKE, IS NULL, etc.)
- **Transaction safety** - All mutations wrapped in transactions with rollback

## Installation

### Go

```bash
go get github.com/pfrfrfr/clique
```

Requires the [godror](https://github.com/godror/godror) Oracle driver and Oracle Client libraries.

### .NET

```bash
dotnet add package Clique
```

Requires [Oracle.ManagedDataAccess.Core](https://www.nuget.org/packages/Oracle.ManagedDataAccess.Core).

## Quick Start

### Go

```go
package main

import (
    "database/sql"
    "log"

    "github.com/pfrfrfr/clique"
)

type User struct {
    ID     int
    Name   string
    Email  string
    Status string
}

func scanUser(rows *sql.Rows) (User, error) {
    var u User
    err := rows.Scan(&u.ID, &u.Name, &u.Email, &u.Status)
    return u, err
}

func main() {
    db, err := clique.Connect("oracle://admin:secret@localhost:1521/ORCL")
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    users, err := clique.Query[User](db, "users").
        WithColumns("id", "name", "email", "status").
        WithFilter("status", clique.OpEqual, "active").
        WithOrderDesc("created_at").
        WithLimit(10).
        WithScanner(scanUser).
        Select()
    if err != nil {
        log.Fatal(err)
    }

    for _, user := range users {
        log.Printf("User: %s (%s)", user.Name, user.Email)
    }
}
```

### .NET

```csharp
using Clique;
using Oracle.ManagedDataAccess.Client;

var db = DB.Connect("User Id=admin;Password=secret;Data Source=localhost:1521/ORCL");

var users = Query<User>.From(db, "users")
    .WithColumns("id", "name", "email", "status")
    .WithFilter("status", Op.Equal, "active")
    .WithOrderDesc("created_at")
    .WithLimit(10)
    .Select(reader => new User
    {
        Id = reader.GetInt32(0),
        Name = reader.GetString(1),
        Email = reader.GetString(2),
        Status = reader.GetString(3)
    });
```

## API Reference

### Connecting

**Go:**
```go
db, err := clique.Connect("oracle://user:password@host:1521/service_name")
defer db.Close()
conn := db.Conn() // underlying *sql.DB
```

**C#:**
```csharp
using var db = DB.Connect("User Id=user;Password=pass;Data Source=host:1521/service");
var conn = db.Connection; // underlying OracleConnection
```

### Select

**Go:**
```go
users, err := clique.Query[User](db, "users").
    WithFilter("status", clique.OpEqual, "active").
    WithScanner(scanUser).
    Select()
```

**C#:**
```csharp
var users = Query<User>.From(db, "users")
    .WithFilter("status", Op.Equal, "active")
    .Select(User.FromReader);
```

### Filters

Multiple filters use AND logic by default. Use `WithOrFilter` for OR.

**Go:**
```go
// AND
.WithFilter("status", clique.OpEqual, "active").
.WithFilter("age", clique.OpGreaterEqual, 18)

// OR
.WithFilter("status", clique.OpEqual, "active").
.WithOrFilter("role", clique.OpEqual, "admin")

// IN
.WithFilter("status", clique.OpIn, []string{"active", "pending"})

// NULL check
.WithFilter("deleted_at", clique.OpIsNull, nil)

// LIKE
.WithFilter("name", clique.OpLike, "%john%")
```

**C#:**
```csharp
.WithFilter("status", Op.Equal, "active")
.WithFilter("age", Op.GreaterEqual, 18)
.WithOrFilter("role", Op.Equal, "admin")
.WithFilter("status", Op.In, new[] { "active", "pending" })
.WithFilter("deleted_at", Op.IsNull)
.WithFilter("name", Op.Like, "%john%")
```

#### Available Operators

| Go | C# | SQL |
|----|-----|-----|
| `OpEqual` | `Op.Equal` | `=` |
| `OpNotEqual` | `Op.NotEqual` | `!=` |
| `OpGreater` | `Op.Greater` | `>` |
| `OpGreaterEqual` | `Op.GreaterEqual` | `>=` |
| `OpLess` | `Op.Less` | `<` |
| `OpLessEqual` | `Op.LessEqual` | `<=` |
| `OpLike` | `Op.Like` | `LIKE` |
| `OpIn` | `Op.In` | `IN` |
| `OpNotIn` | `Op.NotIn` | `NOT IN` |
| `OpIsNull` | `Op.IsNull` | `IS NULL` |
| `OpIsNotNull` | `Op.IsNotNull` | `IS NOT NULL` |

### Get Single Row

**Go:**
```go
user, err := clique.Query[User](db, "users").
    WithFilter("email", clique.OpEqual, "john@example.com").
    WithScanner(scanUser).
    Get()
// user is nil if not found
```

**C#:**
```csharp
var user = Query<User>.From(db, "users")
    .WithFilter("email", Op.Equal, "john@example.com")
    .Get(User.FromReader);
// user is default(T) if not found
```

### Count

**Go:**
```go
count, err := clique.Query[User](db, "users").
    WithFilter("status", clique.OpEqual, "active").
    Count()
```

**C#:**
```csharp
var count = Query<User>.From(db, "users")
    .WithFilter("status", Op.Equal, "active")
    .Count();
```

### Ordering

```go
.WithOrder("name")           // ASC
.WithOrderDesc("created_at") // DESC
```

### Pagination

```go
.WithOffset(100).WithLimit(50) // skip 100, take 50
```

### Joins

**Go:**
```go
clique.Query[UserOrder](db, "users").
    WithJoin(clique.JoinLeft, "orders", "orders.user_id", "users.id").
    WithColumns("users.name", "orders.total").
    WithScanner(scanUserOrder).
    Select()
```

**C#:**
```csharp
Query<UserOrder>.From(db, "users")
    .WithJoin(JoinType.Left, "orders", "orders.user_id", "users.id")
    .WithColumns("users.name", "orders.total")
    .Select(UserOrder.FromReader);
```

| Go | C# | SQL |
|----|-----|-----|
| `JoinLeft` | `JoinType.Left` | `LEFT JOIN` |
| `JoinInner` | `JoinType.Inner` | `INNER JOIN` |
| `JoinRight` | `JoinType.Right` | `RIGHT JOIN` |

### Insert

**Go:**
```go
id, err := clique.Query[User](db, "users").Insert(map[string]interface{}{
    "name":  "John Doe",
    "email": "john@example.com",
}, "id") // "id" = RETURNING column, "" to skip
```

**C#:**
```csharp
var id = Query<User>.From(db, "users").Insert(new Dictionary<string, object?>
{
    ["name"] = "John Doe",
    ["email"] = "john@example.com",
}, "id");
```

### Update

**Go:**
```go
affected, err := clique.Query[User](db, "users").
    WithFilter("id", clique.OpEqual, 42).
    Update(map[string]interface{}{"status": "inactive"})
```

**C#:**
```csharp
var affected = Query<User>.From(db, "users")
    .WithFilter("id", Op.Equal, 42)
    .Update(new Dictionary<string, object?> { ["status"] = "inactive" });
```

### Delete

**Go:**
```go
affected, err := clique.Query[User](db, "users").
    WithFilter("status", clique.OpEqual, "inactive").
    Delete()
```

**C#:**
```csharp
var affected = Query<User>.From(db, "users")
    .WithFilter("status", Op.Equal, "inactive")
    .Delete();
```

### Raw SQL

**Go:**
```go
affected, err := db.Execute("UPDATE users SET status = :1 WHERE id = :2", "inactive", 42)
```

**C#:**
```csharp
var affected = db.Execute("UPDATE users SET status = :1 WHERE id = :2", "inactive", 42);
```

## Requirements

- **Go:** 1.21+ and [Oracle Instant Client](https://www.oracle.com/database/technologies/instant-client.html)
- **.NET:** 8.0+
- **Oracle:** 12c+ (for OFFSET/FETCH pagination)

## License

MIT License - see LICENSE file for details.
