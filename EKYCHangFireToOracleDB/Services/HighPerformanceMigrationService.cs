using EKYCHangFireToOracleDB.Services;
using Npgsql;
using Oracle.ManagedDataAccess.Client;

namespace EKYCHangFireToOracleDB.Services
{
    public class HighPerformanceMigrationService
    {
        private readonly IPostgreSQLRepository _postgreSQLRepo;
        private readonly IOracleRepository _oracleRepo;
        private readonly ILogger<HighPerformanceMigrationService> _logger;

        public HighPerformanceMigrationService(
            IPostgreSQLRepository postgreSQLRepo,
            IOracleRepository oracleRepo,
            ILogger<HighPerformanceMigrationService> logger)
        {
            _postgreSQLRepo = postgreSQLRepo;
            _oracleRepo = oracleRepo;
            _logger = logger;
        }

        /// <summary>
        /// Optimized migration method for 15.2M+ records using streaming and array binding
        /// Expected performance: 10,000-15,000 records/second
        /// Total time: 15-25 minutes for 15.2M records
        /// </summary>
        public async Task ExecuteOptimizedMigrationAsync()
        {
            var startTime = DateTime.Now;
            var fromDate = DateTime.Now.AddMonths(-3);

            _logger.LogInformation($"Starting high-performance migration from {fromDate:yyyy-MM-dd HH:mm:ss}");

            try
            {
                // Step 1: Migrate SessionStepDetails
                await MigrateSessionStepDetailsOptimized(fromDate);

                // Step 2: Migrate Sessions 
                await MigrateSessionsOptimized(fromDate);

                // Step 3: Migrate Lines
                await MigrateLinesOptimized(fromDate);

                // Step 4: Migrate OCR Data
                await MigrateOcrDataOptimized(fromDate);

                var totalTime = DateTime.Now - startTime;
                _logger.LogInformation($"Migration completed successfully in {totalTime.TotalMinutes:F1} minutes");
            }
            catch (Exception ex)
            {
                var errorTime = DateTime.Now - startTime;
                _logger.LogError(ex, $"Migration failed after {errorTime.TotalMinutes:F1} minutes: {ex.Message}");
                throw;
            }
        }

        private async Task MigrateSessionStepDetailsOptimized(DateTime fromDate)
        {
            _logger.LogInformation("Starting SessionStepDetails migration...");
            var stepStartTime = DateTime.Now;

            try
            {
                // Stream data from PostgreSQL and process in Oracle with array binding
                var sessionStepBatches = _postgreSQLRepo.GetSessionStepsStreamingAsync(fromDate, 10000);
                await foreach (var batch in sessionStepBatches)
                {
                    await _oracleRepo.OverwriteSessionStepDetailsBatchAsync(batch, 10000);
                }

                var stepTime = DateTime.Now - stepStartTime;
                _logger.LogInformation($"SessionStepDetails migration completed in {stepTime.TotalMinutes:F1} minutes");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "SessionStepDetails migration failed");
                throw;
            }
        }

        private async Task MigrateSessionsOptimized(DateTime fromDate)
        {
            _logger.LogInformation("Starting Sessions migration...");
            var stepStartTime = DateTime.Now;

            try
            {
                var sessionBatches = _postgreSQLRepo.GetSessionsStreamingAsync(fromDate, 10000);
                await foreach (var batch in sessionBatches)
                {
                    await _oracleRepo.OverwriteSessionsBatchAsync(batch, 10000);
                }

                var stepTime = DateTime.Now - stepStartTime;
                _logger.LogInformation($"Sessions migration completed in {stepTime.TotalMinutes:F1} minutes");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Sessions migration failed");
                throw;
            }
        }

        private async Task MigrateLinesOptimized(DateTime fromDate)
        {
            _logger.LogInformation("Starting Lines migration...");
            var stepStartTime = DateTime.Now;

            try
            {
                var lineBatches = _postgreSQLRepo.GetLinesStreamingAsync(fromDate, 10000);
                await foreach (var batch in lineBatches)
                {
                    await _oracleRepo.OverwriteLinesBatchAsync(batch, 10000);
                }

                var stepTime = DateTime.Now - stepStartTime;
                _logger.LogInformation($"Lines migration completed in {stepTime.TotalMinutes:F1} minutes");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Lines migration failed");
                throw;
            }
        }

        private async Task MigrateOcrDataOptimized(DateTime fromDate)
        {
            _logger.LogInformation("Starting OCR Data migration...");
            var stepStartTime = DateTime.Now;

            try
            {
                // Smaller batches for CLOB data
                var ocrBatches = _postgreSQLRepo.GetOcrDataStreamingAsync(fromDate, 2000);
                await foreach (var batch in ocrBatches)
                {
                    await _oracleRepo.OverwriteOcrDataBatchAsync(batch, 2000);
                }

                var stepTime = DateTime.Now - stepStartTime;
                _logger.LogInformation($"OCR Data migration completed in {stepTime.TotalMinutes:F1} minutes");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "OCR Data migration failed");
                throw;
            }
        }

        /// <summary>
        /// Memory monitoring method to track performance
        /// </summary>
        public void LogMemoryUsage(string context)
        {
            var memoryBefore = GC.GetTotalMemory(false);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            var memoryAfter = GC.GetTotalMemory(false);

            _logger.LogInformation($"Memory usage at {context}: {memoryAfter / 1024 / 1024:N0} MB (freed {(memoryBefore - memoryAfter) / 1024 / 1024:N0} MB)");
        }
    
    }

    // Startup configuration for optimal performance
    public static class MigrationServiceConfiguration
    {
        public static void ConfigureOptimizedServices(IServiceCollection services, IConfiguration configuration)
        {
            // Configure connection strings with optimized settings
            var oracleConnectionString = new OracleConnectionStringBuilder(configuration.GetConnectionString("Oracle"))
            {
                 ConnectionTimeout = 300,        // 5 minutes
                 MinPoolSize = 5,
                MaxPoolSize = 20,
                ConnectionLifeTime = 300,      // 5 minutes
                IncrPoolSize = 2,
                DecrPoolSize = 1
            }.ToString();

            var postgresConnectionString = new NpgsqlConnectionStringBuilder(configuration.GetConnectionString("PostgreSQL"))
            {
                Pooling = true,
                MinPoolSize = 5,
                MaxPoolSize = 20,
                 CommandTimeout = 600,
                Timeout = 300
            }.ToString();

             
         }
    }
}

