using System.Buffers.Binary;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Bit.Infrastructure.EntityFramework.Repositories;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;

#nullable enable

namespace Bit.Infrastructure.EntityFramework.Pam.Repositories;

/// <summary>
/// Acquires a provider-native exclusive lock keyed by a logical resource name inside an open transaction, mirroring
/// SQL Server's <c>sp_getapplock</c>. Replaces <c>IsolationLevel.Serializable</c> predicate/gap locks on PostgreSQL,
/// MySQL, and MariaDB so concurrent writes for unrelated keys never abort or deadlock each other.
/// </summary>
internal sealed class PamAdvisoryLock : IAsyncDisposable
{
    private const int LockTimeoutSeconds = 10;

    private readonly DatabaseContext? _mySqlDbContext;
    private readonly DbConnection? _mySqlConnection;
    private readonly string? _mySqlLockName;
    private bool _released;

    private PamAdvisoryLock(DatabaseContext? mySqlDbContext, DbConnection? mySqlConnection, string? mySqlLockName)
    {
        _mySqlDbContext = mySqlDbContext;
        _mySqlConnection = mySqlConnection;
        _mySqlLockName = mySqlLockName;
    }

    public static async Task<PamAdvisoryLock> AcquireAsync(DatabaseContext dbContext, string resource)
    {
        var transaction = dbContext.Database.CurrentTransaction
            ?? throw new InvalidOperationException("PamAdvisoryLock must be acquired inside an open transaction.");
        var connection = dbContext.Database.GetDbConnection();
        var dbTransaction = transaction.GetDbTransaction();

        if (dbContext.Database.IsNpgsql())
        {
            var key = ComputePostgresKey(resource);
            await using var command = connection.CreateCommand();
            command.Transaction = dbTransaction;
            command.CommandText = "SELECT pg_advisory_xact_lock(@key)";
            AddParameter(command, "@key", key);
            await command.ExecuteNonQueryAsync();
            // Transaction-scoped: released automatically on commit or rollback.
            return new PamAdvisoryLock(null, null, null);
        }

        if (dbContext.Database.IsMySql())
        {
            var name = ComputeMySqlName(resource);
            // Increment EF's open count so Commit/Rollback does not return the connection to the pool before RELEASE_LOCK runs.
            await dbContext.Database.OpenConnectionAsync();
            try
            {
                await using var command = connection.CreateCommand();
                command.Transaction = dbTransaction;
                command.CommandText = "SELECT GET_LOCK(@name, @timeout)";
                AddParameter(command, "@name", name);
                AddParameter(command, "@timeout", LockTimeoutSeconds);
                var result = await command.ExecuteScalarAsync();
                if (result is null or DBNull || Convert.ToInt32(result, CultureInfo.InvariantCulture) != 1)
                {
                    throw new TimeoutException($"Could not acquire MySQL advisory lock '{name}' within {LockTimeoutSeconds}s.");
                }
            }
            catch
            {
                await dbContext.Database.CloseConnectionAsync();
                throw;
            }

            // Session-scoped on MySQL/MariaDB: must be explicitly released after commit or rollback.
            return new PamAdvisoryLock(dbContext, connection, name);
        }

        if (dbContext.Database.IsSqlServer())
        {
            await using var command = connection.CreateCommand();
            command.Transaction = dbTransaction;
            command.CommandText = """
                DECLARE @Lock INT;
                EXEC @Lock = sp_getapplock @Resource = @resource, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = @timeoutMs;
                SELECT @Lock;
                """;
            AddParameter(command, "@resource", resource);
            AddParameter(command, "@timeoutMs", LockTimeoutSeconds * 1000);
            var result = await command.ExecuteScalarAsync();
            if (result is null or DBNull || Convert.ToInt32(result, CultureInfo.InvariantCulture) < 0)
            {
                throw new TimeoutException($"Could not acquire SQL Server application lock '{resource}'.");
            }

            // Transaction-scoped: released automatically on commit or rollback.
            return new PamAdvisoryLock(null, null, null);
        }

        // SQLite serializes all writers at the database level.
        return new PamAdvisoryLock(null, null, null);
    }

    public async ValueTask DisposeAsync()
    {
        if (_released || _mySqlDbContext is null || _mySqlConnection is null || _mySqlLockName is null)
        {
            return;
        }

        _released = true;
        try
        {
            if (_mySqlConnection.State == ConnectionState.Open)
            {
                // MySQL/MariaDB GET_LOCK is session-scoped, so always release even after cancellation or error.
                await using var command = _mySqlConnection.CreateCommand();
                command.CommandText = "SELECT RELEASE_LOCK(@name)";
                AddParameter(command, "@name", _mySqlLockName);
                await command.ExecuteScalarAsync(CancellationToken.None);
            }
        }
        finally
        {
            await _mySqlDbContext.Database.CloseConnectionAsync();
        }
    }

    private static long ComputePostgresKey(string resource)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(Encoding.UTF8.GetBytes(resource), hash);
        return BinaryPrimitives.ReadInt64LittleEndian(hash);
    }

    private static string ComputeMySqlName(string resource)
    {
        // MySQL limits GET_LOCK names to 64 characters.
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(Encoding.UTF8.GetBytes(resource), hash);
        return $"bw_pam_{Convert.ToHexStringLower(hash[..24])}";
    }

    private static void AddParameter(DbCommand command, string name, object value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.Value = value;
        command.Parameters.Add(parameter);
    }
}
