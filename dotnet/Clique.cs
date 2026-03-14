// Clique provides a type-safe, generic wrapper around Oracle Database for .NET.
// It simplifies common operations like querying, inserting, updating, and deleting
// while providing a fluent API for building queries with parameterized statements.
//
// Example usage:
//
//     // Connect to Oracle
//     using var db = Clique.DB.Connect("User Id=admin;Password=secret;Data Source=localhost:1521/ORCL");
//
//     // Query entities
//     var users = Clique.Query<User>.From(db, "users")
//         .WithFilter("status", Clique.Op.Equal, "active")
//         .WithOrderDesc("created_at")
//         .WithLimit(50)
//         .Select(User.FromReader);
//
//     // Insert an entity
//     var id = Clique.Query<User>.From(db, "users")
//         .Insert(new Dictionary<string, object?> { ["name"] = "John", ["status"] = "active" }, "id");

using System.Data;
using System.Text.RegularExpressions;
using Oracle.ManagedDataAccess.Client;

namespace Clique;

/// <summary>
/// Represents a connection to an Oracle database.
/// </summary>
public sealed class DB : IDisposable
{
    private readonly OracleConnection _connection;

    private DB(OracleConnection connection)
    {
        _connection = connection;
    }

    /// <summary>
    /// Establishes a connection to an Oracle database.
    /// </summary>
    /// <param name="connectionString">Oracle connection string
    /// (e.g., "User Id=admin;Password=secret;Data Source=localhost:1521/ORCL")</param>
    /// <returns>A connected DB instance.</returns>
    public static DB Connect(string connectionString)
    {
        var connection = new OracleConnection(connectionString);
        connection.Open();
        return new DB(connection);
    }

    /// <summary>
    /// Returns the underlying OracleConnection for advanced operations.
    /// </summary>
    public OracleConnection Connection => _connection;

    /// <summary>
    /// Executes a raw SQL statement with parameterized arguments.
    /// Returns the number of rows affected.
    /// </summary>
    /// <param name="sql">SQL statement with :1, :2, ... placeholders.</param>
    /// <param name="args">Parameter values in order.</param>
    public int Execute(string sql, params object[] args)
    {
        using var command = _connection.CreateCommand();
        command.CommandText = sql;
        command.BindByName = false;
        for (var i = 0; i < args.Length; i++)
        {
            command.Parameters.Add(new OracleParameter($"p{i}", args[i] ?? DBNull.Value));
        }

        using var tx = _connection.BeginTransaction(IsolationLevel.ReadCommitted);
        command.Transaction = tx;
        try
        {
            var result = command.ExecuteNonQuery();
            tx.Commit();
            return result;
        }
        catch
        {
            tx.Rollback();
            throw;
        }
    }

    public void Dispose()
    {
        _connection.Close();
        _connection.Dispose();
    }
}

/// <summary>
/// Valid comparison operators for query filters.
/// </summary>
public static class Op
{
    public const string Equal = "=";
    public const string NotEqual = "!=";
    public const string Greater = ">";
    public const string GreaterEqual = ">=";
    public const string Less = "<";
    public const string LessEqual = "<=";
    public const string Like = "LIKE";
    public const string In = "IN";
    public const string NotIn = "NOT IN";
    public const string IsNull = "IS NULL";
    public const string IsNotNull = "IS NOT NULL";

    private static readonly HashSet<string> ValidOperators =
    [
        Equal, NotEqual, Greater, GreaterEqual, Less, LessEqual,
        Like, In, NotIn, IsNull, IsNotNull
    ];

    internal static void Validate(string op)
    {
        if (!ValidOperators.Contains(op))
            throw new ArgumentException($"Invalid operator: \"{op}\"");
    }
}

/// <summary>
/// Valid SQL JOIN types.
/// </summary>
public static class JoinType
{
    public const string Left = "LEFT JOIN";
    public const string Inner = "INNER JOIN";
    public const string Right = "RIGHT JOIN";

    private static readonly HashSet<string> ValidTypes = [Left, Inner, Right];

    internal static void Validate(string joinType)
    {
        if (!ValidTypes.Contains(joinType))
            throw new ArgumentException($"Invalid join type: \"{joinType}\"");
    }
}

/// <summary>
/// SQL identifier validation utilities.
/// </summary>
internal static partial class SqlSafe
{
    // Matches valid SQL identifiers: alphanumeric, underscores, dots (for schema.table),
    // and optional star (*) for SELECT *. Prevents SQL injection via identifier interpolation.
    [GeneratedRegex(@"^[a-zA-Z_][a-zA-Z0-9_.]*\*?$")]
    private static partial Regex IdentifierPattern();

    // Detects SQL injection attempts in select expressions.
    [GeneratedRegex(@"(?i)(;|--|\b(union|drop|alter|truncate|exec|execute)\b)")]
    private static partial Regex DangerousPattern();

    internal static void ValidateIdentifier(string name)
    {
        if (!IdentifierPattern().IsMatch(name))
            throw new ArgumentException($"Invalid SQL identifier: \"{name}\"");
    }

    internal static void ValidateIdentifiers(params string[] names)
    {
        foreach (var name in names)
            ValidateIdentifier(name);
    }

    internal static void ValidateExpression(string expr)
    {
        if (DangerousPattern().IsMatch(expr))
            throw new ArgumentException($"Potentially unsafe SQL expression: \"{expr}\"");
    }
}

/// <summary>
/// Fluent query builder for Oracle database operations.
/// Generic over T, the entity type being queried.
/// </summary>
/// <typeparam name="T">The entity type that rows will be mapped to.</typeparam>
public class Query<T>
{
    private readonly DB _db;
    private readonly string _table;
    private readonly List<string> _columns = [];
    private readonly List<FilterClause> _filters = [];
    private readonly List<JoinClause> _joins = [];
    private readonly List<OrderClause> _orderBy = [];
    private readonly List<string> _groupBy = [];
    private int _limit;
    private int _offset;

    private Query(DB db, string table)
    {
        _db = db;
        _table = table;
    }

    /// <summary>
    /// Creates a new QueryBuilder for the specified table.
    /// </summary>
    /// <param name="db">Database connection.</param>
    /// <param name="table">Table name.</param>
    /// <returns>A new QueryBuilder instance.</returns>
    ///
    /// <example>
    /// var users = Query&lt;User&gt;.From(db, "users")
    ///     .WithFilter("status", Op.Equal, "active")
    ///     .Select(User.FromReader);
    /// </example>
    public static Query<T> From(DB db, string table)
    {
        SqlSafe.ValidateIdentifier(table);
        return new Query<T>(db, table);
    }

    /// <summary>
    /// Specifies which columns to select. If not called, SELECT * is used.
    /// </summary>
    public Query<T> WithColumns(params string[] columns)
    {
        foreach (var col in columns) SqlSafe.ValidateExpression(col);
        _columns.AddRange(columns);
        return this;
    }

    /// <summary>
    /// Adds a filter condition (AND logic) to the query.
    /// For OpIn/OpNotIn, pass an IEnumerable as the value.
    /// For OpIsNull/OpIsNotNull, value is ignored.
    /// </summary>
    /// <param name="column">Column name.</param>
    /// <param name="op">Filter operator (use Op constants).</param>
    /// <param name="value">Value to compare against.</param>
    public Query<T> WithFilter(string column, string op, object? value = null)
    {
        SqlSafe.ValidateIdentifier(column);
        Op.Validate(op);
        _filters.Add(new FilterClause(column, op, value, false));
        return this;
    }

    /// <summary>
    /// Adds a filter condition joined with OR instead of AND.
    /// </summary>
    public Query<T> WithOrFilter(string column, string op, object? value = null)
    {
        SqlSafe.ValidateIdentifier(column);
        Op.Validate(op);
        _filters.Add(new FilterClause(column, op, value, true));
        return this;
    }

    /// <summary>
    /// Adds a JOIN clause to the query.
    /// </summary>
    /// <param name="joinType">Type of join (use JoinType constants).</param>
    /// <param name="table">Table to join.</param>
    /// <param name="sourceColumn">Column from joined table (format: "table.column").</param>
    /// <param name="foreignColumn">Column to match against (format: "table.column").</param>
    public Query<T> WithJoin(string joinType, string table, string sourceColumn, string foreignColumn)
    {
        JoinType.Validate(joinType);
        SqlSafe.ValidateIdentifiers(table, sourceColumn, foreignColumn);
        _joins.Add(new JoinClause(joinType, table, sourceColumn, foreignColumn));
        return this;
    }

    /// <summary>
    /// Adds an ascending sort order on the specified column.
    /// </summary>
    public Query<T> WithOrder(string column)
    {
        SqlSafe.ValidateIdentifier(column);
        _orderBy.Add(new OrderClause(column, false));
        return this;
    }

    /// <summary>
    /// Adds a descending sort order on the specified column.
    /// </summary>
    public Query<T> WithOrderDesc(string column)
    {
        SqlSafe.ValidateIdentifier(column);
        _orderBy.Add(new OrderClause(column, true));
        return this;
    }

    /// <summary>
    /// Adds GROUP BY columns to the query.
    /// </summary>
    public Query<T> WithGroupBy(params string[] columns)
    {
        SqlSafe.ValidateIdentifiers(columns);
        _groupBy.AddRange(columns);
        return this;
    }

    /// <summary>
    /// Sets the maximum number of rows to return.
    /// Uses Oracle 12c+ FETCH FIRST N ROWS ONLY.
    /// </summary>
    public Query<T> WithLimit(int limit)
    {
        if (limit > 0) _limit = limit;
        return this;
    }

    /// <summary>
    /// Sets the number of rows to skip before returning results.
    /// Uses Oracle 12c+ OFFSET N ROWS.
    /// </summary>
    public Query<T> WithOffset(int offset)
    {
        if (offset > 0) _offset = offset;
        return this;
    }

    /// <summary>
    /// Executes the query and returns all matching rows.
    /// </summary>
    /// <param name="mapper">Function to map an OracleDataReader row to T.</param>
    /// <returns>List of matched entities.</returns>
    ///
    /// <example>
    /// var users = Query&lt;User&gt;.From(db, "users")
    ///     .WithFilter("status", Op.Equal, "active")
    ///     .WithOrderDesc("created_at")
    ///     .WithLimit(50)
    ///     .Select(reader => new User
    ///     {
    ///         Id = reader.GetInt32(0),
    ///         Name = reader.GetString(1),
    ///         Email = reader.GetString(2),
    ///         Status = reader.GetString(3)
    ///     });
    /// </example>
    public List<T> Select(Func<OracleDataReader, T> mapper)
    {
        var (sql, parameters) = BuildSelect();

        using var command = _db.Connection.CreateCommand();
        command.CommandText = sql;
        command.BindByName = true;
        command.Parameters.AddRange(parameters.ToArray());

        using var reader = command.ExecuteReader();
        var result = new List<T>();
        while (reader.Read())
        {
            result.Add(mapper(reader));
        }

        return result;
    }

    /// <summary>
    /// Executes the query and returns the first matching row, or default if none.
    /// Automatically applies LIMIT 1 if no limit is set.
    /// </summary>
    /// <param name="mapper">Function to map an OracleDataReader row to T.</param>
    /// <returns>The first matched entity, or default(T).</returns>
    public T? Get(Func<OracleDataReader, T> mapper)
    {
        if (_limit == 0) _limit = 1;

        var result = Select(mapper);
        return result.Count > 0 ? result[0] : default;
    }

    /// <summary>
    /// Returns the count of rows matching the current query filters.
    /// </summary>
    public long Count()
    {
        var (whereClause, parameters) = BuildWhere();

        var sql = $"SELECT COUNT(*) FROM {_table}";
        sql += BuildJoins();
        sql += whereClause;

        using var command = _db.Connection.CreateCommand();
        command.CommandText = sql;
        command.BindByName = true;
        command.Parameters.AddRange(parameters.ToArray());

        var result = command.ExecuteScalar();
        return Convert.ToInt64(result);
    }

    /// <summary>
    /// Inserts a new row into the table.
    /// </summary>
    /// <param name="data">Column name to value mapping.</param>
    /// <param name="returningColumn">Column whose value to return after insert
    /// (uses Oracle RETURNING INTO). Pass null or empty to skip.</param>
    /// <returns>The returned column value, or null if not requested.</returns>
    ///
    /// <example>
    /// var id = Query&lt;User&gt;.From(db, "users").Insert(
    ///     new Dictionary&lt;string, object?&gt;
    ///     {
    ///         ["name"] = "John Doe",
    ///         ["email"] = "john@example.com",
    ///         ["status"] = "active"
    ///     }, "id");
    /// </example>
    public object? Insert(Dictionary<string, object?> data, string? returningColumn = null)
    {
        if (data.Count == 0) throw new ArgumentException("No data provided for insert.");
        SqlSafe.ValidateIdentifiers(data.Keys.ToArray());
        if (!string.IsNullOrEmpty(returningColumn)) SqlSafe.ValidateIdentifier(returningColumn);

        var columns = new List<string>();
        var placeholders = new List<string>();
        var parameters = new List<OracleParameter>();
        var idx = 0;

        foreach (var (col, val) in data)
        {
            columns.Add(col);
            var paramName = $"p{idx}";
            placeholders.Add($":{paramName}");
            parameters.Add(new OracleParameter(paramName, val ?? DBNull.Value));
            idx++;
        }

        var sql = $"INSERT INTO {_table} ({string.Join(", ", columns)}) VALUES ({string.Join(", ", placeholders)})";

        OracleParameter? returnParam = null;
        if (!string.IsNullOrEmpty(returningColumn))
        {
            var returnParamName = $"p{idx}";
            sql += $" RETURNING {returningColumn} INTO :{returnParamName}";
            returnParam = new OracleParameter(returnParamName, OracleDbType.Varchar2, 200, DBNull.Value, ParameterDirection.Output);
            parameters.Add(returnParam);
        }

        using var command = _db.Connection.CreateCommand();
        command.CommandText = sql;
        command.BindByName = true;
        command.Parameters.AddRange(parameters.ToArray());

        using var tx = _db.Connection.BeginTransaction(IsolationLevel.ReadCommitted);
        command.Transaction = tx;
        try
        {
            command.ExecuteNonQuery();
            tx.Commit();
            return returnParam?.Value is DBNull ? null : returnParam?.Value;
        }
        catch
        {
            tx.Rollback();
            throw;
        }
    }

    /// <summary>
    /// Updates rows matching the current query filters.
    /// Returns the number of rows affected.
    /// </summary>
    /// <param name="data">Column name to new value mapping.</param>
    ///
    /// <example>
    /// var affected = Query&lt;User&gt;.From(db, "users")
    ///     .WithFilter("id", Op.Equal, 42)
    ///     .Update(new Dictionary&lt;string, object?&gt;
    ///     {
    ///         ["status"] = "inactive",
    ///         ["name"] = "Updated Name"
    ///     });
    /// </example>
    public int Update(Dictionary<string, object?> data)
    {
        if (data.Count == 0) throw new ArgumentException("No data provided for update.");
        SqlSafe.ValidateIdentifiers(data.Keys.ToArray());

        var setClauses = new List<string>();
        var parameters = new List<OracleParameter>();
        var idx = 0;

        foreach (var (col, val) in data)
        {
            var paramName = $"s{idx}";
            setClauses.Add($"{col} = :{paramName}");
            parameters.Add(new OracleParameter(paramName, val ?? DBNull.Value));
            idx++;
        }

        var (whereClause, whereParams) = BuildWhere("w");
        parameters.AddRange(whereParams);

        var sql = $"UPDATE {_table} SET {string.Join(", ", setClauses)}{whereClause}";

        using var command = _db.Connection.CreateCommand();
        command.CommandText = sql;
        command.BindByName = true;
        command.Parameters.AddRange(parameters.ToArray());

        using var tx = _db.Connection.BeginTransaction(IsolationLevel.ReadCommitted);
        command.Transaction = tx;
        try
        {
            var result = command.ExecuteNonQuery();
            tx.Commit();
            return result;
        }
        catch
        {
            tx.Rollback();
            throw;
        }
    }

    /// <summary>
    /// Deletes all rows matching the current query filters.
    /// Returns the number of rows affected.
    /// Warning: Without filters, this will delete ALL rows in the table.
    /// </summary>
    public int Delete()
    {
        var (whereClause, parameters) = BuildWhere();

        var sql = $"DELETE FROM {_table}{whereClause}";

        using var command = _db.Connection.CreateCommand();
        command.CommandText = sql;
        command.BindByName = true;
        command.Parameters.AddRange(parameters.ToArray());

        using var tx = _db.Connection.BeginTransaction(IsolationLevel.ReadCommitted);
        command.Transaction = tx;
        try
        {
            var result = command.ExecuteNonQuery();
            tx.Commit();
            return result;
        }
        catch
        {
            tx.Rollback();
            throw;
        }
    }

    // --- Internal query building ---

    private (string Sql, List<OracleParameter> Parameters) BuildSelect()
    {
        var cols = _columns.Count > 0 ? string.Join(", ", _columns) : "*";
        var sql = $"SELECT {cols} FROM {_table}";

        sql += BuildJoins();

        var (whereClause, parameters) = BuildWhere();
        sql += whereClause;

        if (_groupBy.Count > 0)
            sql += $" GROUP BY {string.Join(", ", _groupBy)}";

        if (_orderBy.Count > 0)
        {
            var clauses = _orderBy.Select(o => o.Desc ? $"{o.Column} DESC" : $"{o.Column} ASC");
            sql += $" ORDER BY {string.Join(", ", clauses)}";
        }

        if (_offset > 0 || _limit > 0)
        {
            sql += $" OFFSET {_offset} ROWS";
            if (_limit > 0)
                sql += $" FETCH FIRST {_limit} ROWS ONLY";
        }

        return (sql, parameters);
    }

    private string BuildJoins()
    {
        if (_joins.Count == 0) return "";

        return string.Concat(_joins.Select(j =>
            $" {j.Type} {j.Table} ON {j.SourceColumn} = {j.ForeignColumn}"));
    }

    private (string Clause, List<OracleParameter> Parameters) BuildWhere(string prefix = "p")
    {
        if (_filters.Count == 0) return ("", []);

        var parts = new List<string>();
        var parameters = new List<OracleParameter>();
        var idx = 0;

        foreach (var f in _filters)
        {
            var connector = parts.Count == 0 ? "" : (f.IsOr ? " OR " : " AND ");

            switch (f.Operator)
            {
                case Op.IsNull:
                case Op.IsNotNull:
                    parts.Add($"{connector}{f.Column} {f.Operator}");
                    break;

                case Op.In:
                case Op.NotIn:
                {
                    var values = ToList(f.Value);
                    var paramNames = new List<string>();
                    foreach (var v in values)
                    {
                        var paramName = $"{prefix}{idx}";
                        paramNames.Add($":{paramName}");
                        parameters.Add(new OracleParameter(paramName, v ?? DBNull.Value));
                        idx++;
                    }

                    parts.Add($"{connector}{f.Column} {f.Operator} ({string.Join(", ", paramNames)})");
                    break;
                }

                default:
                {
                    var paramName = $"{prefix}{idx}";
                    parts.Add($"{connector}{f.Column} {f.Operator} :{paramName}");
                    parameters.Add(new OracleParameter(paramName, f.Value ?? DBNull.Value));
                    idx++;
                    break;
                }
            }
        }

        return ($" WHERE {string.Concat(parts)}", parameters);
    }

    private static List<object?> ToList(object? value)
    {
        if (value is IEnumerable<object?> enumerable)
            return enumerable.ToList();

        if (value is IEnumerable<string> strings)
            return strings.Cast<object?>().ToList();

        if (value is IEnumerable<int> ints)
            return ints.Cast<object?>().ToList();

        if (value is IEnumerable<long> longs)
            return longs.Cast<object?>().ToList();

        return [value];
    }

    // --- Internal records ---

    private record FilterClause(string Column, string Operator, object? Value, bool IsOr);
    private record JoinClause(string Type, string Table, string SourceColumn, string ForeignColumn);
    private record OrderClause(string Column, bool Desc);
}
