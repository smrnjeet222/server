using AutoMapper;
using Bit.Infrastructure.EntityFramework.Repositories;
using Bit.Pam.Repositories;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using CoreEntity = Bit.Pam.Entities.PamTargetSystem;
using EfModel = Bit.Infrastructure.EntityFramework.Pam.Models.PamTargetSystem;

#nullable enable

namespace Bit.Infrastructure.EntityFramework.Pam.Repositories;

public class PamTargetSystemRepository : Repository<CoreEntity, EfModel, Guid>, IPamTargetSystemRepository
{
    public PamTargetSystemRepository(IServiceScopeFactory serviceScopeFactory, IMapper mapper)
        : base(serviceScopeFactory, mapper, context => context.PamTargetSystems)
    { }

    public async Task<ICollection<CoreEntity>> GetManyByOrganizationIdAsync(Guid organizationId)
    {
        using var scope = ServiceScopeFactory.CreateScope();
        var dbContext = GetDatabaseContext(scope);
        // Unordered, as in PamTargetSystem_ReadByOrganizationId; callers sort for display.
        var targets = await dbContext.PamTargetSystems
            .Where(t => t.OrganizationId == organizationId)
            .AsNoTracking()
            .ToListAsync();
        return Mapper.Map<List<CoreEntity>>(targets);
    }

    /// <remarks>
    /// Mirrors PamTargetSystem_DeleteWithAssignments: assignments go first (NO ACTION FK), and a config naming the
    /// target refuses the delete, since it configures a credential rather than linking two rows.
    /// </remarks>
    public async Task<bool> DeleteWithAssignmentsAsync(Guid targetSystemId)
        => await SerializableRetry.RunAsync(() => DeleteWithAssignmentsInternalAsync(targetSystemId));

    private async Task<bool> DeleteWithAssignmentsInternalAsync(Guid targetSystemId)
    {
        using var scope = ServiceScopeFactory.CreateScope();
        var dbContext = GetDatabaseContext(scope);

        // Read Committed plus an explicit FOR UPDATE lock on the target row (not a no-op UPDATE, which on PostgreSQL
        // only takes FOR NO KEY UPDATE and does not block concurrent FK INSERTs' FOR KEY SHARE lock).
        await using var transaction = await dbContext.Database.BeginTransactionAsync(
            System.Data.IsolationLevel.ReadCommitted);

        await LockTargetSystemRowAsync(dbContext, targetSystemId);

        var hasConfig = await dbContext.PamRotationConfigs.AnyAsync(c => c.TargetSystemId == targetSystemId);
        if (hasConfig)
        {
            await transaction.RollbackAsync();
            return false;
        }

        await dbContext.PamAccessConnectorTargetAssignments
            .Where(a => a.TargetSystemId == targetSystemId)
            .ExecuteDeleteAsync();

        await dbContext.PamTargetSystems.Where(t => t.Id == targetSystemId).ExecuteDeleteAsync();

        await transaction.CommitAsync();
        return true;
    }

    private static async Task LockTargetSystemRowAsync(DatabaseContext dbContext, Guid targetSystemId)
    {
        if (dbContext.Database.IsNpgsql())
        {
            await dbContext.Database.ExecuteSqlInterpolatedAsync(
                $"SELECT 1 FROM \"PamTargetSystem\" WHERE \"Id\" = {targetSystemId} FOR UPDATE");
        }
        else if (dbContext.Database.IsMySql())
        {
            await dbContext.Database.ExecuteSqlInterpolatedAsync(
                $"SELECT 1 FROM `PamTargetSystem` WHERE `Id` = {targetSystemId} FOR UPDATE");
        }
        else if (dbContext.Database.IsSqlServer())
        {
            await dbContext.Database.ExecuteSqlInterpolatedAsync(
                $"SELECT 1 FROM [dbo].[PamTargetSystem] WITH (UPDLOCK, HOLDLOCK) WHERE [Id] = {targetSystemId}");
        }
    }
}
