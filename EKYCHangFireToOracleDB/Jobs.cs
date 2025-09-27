using EKYCHangFireToOracleDB.Services;
using Hangfire;

namespace EKYCHangFireToOracleDB
{
    public class DataSyncJob
    {
        private readonly IDataSyncService _dataSyncService;
        private readonly ILogger<DataSyncJob> _logger;
        private readonly HighPerformanceMigrationService _migrationService;


        public DataSyncJob(IDataSyncService dataSyncService, HighPerformanceMigrationService migrationService, ILogger<DataSyncJob> logger)
        {
            _dataSyncService = dataSyncService;
            _logger = logger;
        }

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncAllDataAsync()
        {
            try
            {
                _logger.LogInformation("Starting scheduled data sync job at {Time}", DateTime.Now);
                await _dataSyncService.ExecuteOptimizedMigrationAsync();

                _logger.LogInformation("Completed scheduled data sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in scheduled data sync job");
                throw;
            }
        }

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncSessionStepsAsync()
        {
            try
            {
                _logger.LogInformation("Starting SessionSteps sync job at {Time}", DateTime.Now);
                await _dataSyncService.SyncSessionStepDetailsAsync();
                _logger.LogInformation("Completed SessionSteps sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in SessionSteps sync job");
                throw;
            }
        }

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncSessionsAsync()
        {
            try
            {
                _logger.LogInformation("Starting Sessions sync job at {Time}", DateTime.Now);
                await _dataSyncService.SyncSessionsAsync();
                _logger.LogInformation("Completed Sessions sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in Sessions sync job");
                throw;
            }
        }

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncLinesAsync()
        {
            try
            {
                _logger.LogInformation("Starting Lines sync job at {Time}", DateTime.Now);
                await _dataSyncService.SyncLinesAsync();
                _logger.LogInformation("Completed Lines sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in Lines sync job");
                throw;
            }
        }
        #region New Batch Job Methods

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncAllDataBatchAsync(int batchSize = 1000)
        {
            try
            {
                _logger.LogInformation("Starting scheduled batch data sync job with batch size {BatchSize} at {Time}", batchSize, DateTime.Now);
                await _dataSyncService.SyncAllDataBatchAsync(batchSize);
                _logger.LogInformation("Completed scheduled batch data sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in scheduled batch data sync job");
                throw;
            }
        }

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncSessionStepsBatchAsync(int batchSize = 1000)
        {
            try
            {
                _logger.LogInformation("Starting SessionSteps batch sync job with batch size {BatchSize} at {Time}", batchSize, DateTime.Now);
                await _dataSyncService.SyncSessionStepDetailsBatchAsync(batchSize);
                _logger.LogInformation("Completed SessionSteps batch sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in SessionSteps batch sync job");
                throw;
            }
        }

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncSessionsBatchAsync(int batchSize = 1000)
        {
            try
            {
                _logger.LogInformation("Starting Sessions batch sync job with batch size {BatchSize} at {Time}", batchSize, DateTime.Now);
                await _dataSyncService.SyncSessionsBatchAsync(batchSize);
                _logger.LogInformation("Completed Sessions batch sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in Sessions batch sync job");
                throw;
            }
        }

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncLinesBatchAsync(int batchSize = 1000)
        {
            try
            {
                _logger.LogInformation("Starting Lines batch sync job with batch size {BatchSize} at {Time}", batchSize, DateTime.Now);
                await _dataSyncService.SyncLinesBatchAsync(batchSize);
                _logger.LogInformation("Completed Lines batch sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in Lines batch sync job");
                throw;
            }
        }

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncOcrDataBatchAsync(int batchSize = 1000)
        {
            try
            {
                _logger.LogInformation("Starting OCR Data batch sync job with batch size {BatchSize} at {Time}", batchSize, DateTime.Now);
                await _dataSyncService.SyncOcrDataBatchAsync(batchSize);
                _logger.LogInformation("Completed OCR Data batch sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in OCR Data batch sync job");
                throw;
            }
        }

        #endregion
        #region Memory-Optimized Job Methods

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncAllDataMemoryOptimizedAsync()
        {
            try
            {
                _logger.LogInformation("Starting memory-optimized data sync job at {Time}", DateTime.Now);

                // Use smaller batch sizes for memory optimization
                await _dataSyncService.SyncAllDataBatchAsync(500);

                // Force garbage collection after sync
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();

                _logger.LogInformation("Completed memory-optimized data sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in memory-optimized data sync job");
                throw;
            }
        }

        [AutomaticRetry(Attempts = 3)]
        public async Task SyncLargeDatasetAsync()
        {
            try
            {
                _logger.LogInformation("Starting large dataset sync job at {Time}", DateTime.Now);

                // Use very small batch sizes for very large datasets
                await _dataSyncService.SyncAllDataBatchAsync(250);

                _logger.LogInformation("Completed large dataset sync job at {Time}", DateTime.Now);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in large dataset sync job");
                throw;
            }
        }

        #endregion
    }
}
