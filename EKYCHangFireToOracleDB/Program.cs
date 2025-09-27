using EKYCHangFireToOracleDB.Services;
using EKYCHangFireToOracleDB;
using Hangfire;
using Hangfire.Dashboard;
using Hangfire.SqlServer;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container
builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

// Register repositories
builder.Services.AddScoped<IPostgreSQLRepository, PostgreSQLRepository>();
builder.Services.AddScoped<IOracleRepository, OracleRepository>();

// Register services
builder.Services.AddScoped<IDataSyncService, DataSyncService>();
builder.Services.AddScoped<DataSyncJob>();
builder.Services.AddScoped<HighPerformanceMigrationService>();

// Add Hangfire services
builder.Services.AddHangfire(configuration => configuration
    .SetDataCompatibilityLevel(CompatibilityLevel.Version_170)
    .UseSimpleAssemblyNameTypeSerializer()
    .UseRecommendedSerializerSettings()
    .UseSqlServerStorage(builder.Configuration.GetConnectionString("HangfireConnection"), new SqlServerStorageOptions
    {
        CommandBatchMaxTimeout = TimeSpan.FromMinutes(5),
        SlidingInvisibilityTimeout = TimeSpan.FromMinutes(5),
        QueuePollInterval = TimeSpan.Zero,
        UseRecommendedIsolationLevel = true,
        DisableGlobalLocks = true
    }));

builder.Services.AddHangfireServer();

// Add logging
builder.Services.AddLogging(builder =>
{
    builder.AddConsole();
    builder.AddDebug();
});

var app = builder.Build();

// Configure the HTTP request pipeline
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();
app.UseAuthorization();
app.MapControllers();

// Configure Hangfire Dashboard
app.UseHangfireDashboard("/hangfire", new DashboardOptions
{
    // For development - allow all access
    // In production, implement proper authentication
    Authorization = new[] { new HangfireAuthorizationFilter() }
});

// Schedule recurring jobs
// Schedule recurring jobs
using (var scope = app.Services.CreateScope())
{
    var backgroundJobClient = scope.ServiceProvider.GetRequiredService<IBackgroundJobClient>();
    var recurringJobManager = scope.ServiceProvider.GetRequiredService<IRecurringJobManager>();

    // Schedule full sync daily at 2 AM only
    recurringJobManager.AddOrUpdate<DataSyncJob>(
        "full-data-sync",
        job => job.SyncAllDataAsync(),
        "0 2 * * *", // Daily at 2 AM
        TimeZoneInfo.Local);
}

app.Run();


// Authorization filter for Hangfire Dashboard
public class HangfireAuthorizationFilter : IDashboardAuthorizationFilter
{
    public bool Authorize(DashboardContext context)
    {
        // In production, implement proper authentication
        // For development, allow all
        return true;
    }
}
