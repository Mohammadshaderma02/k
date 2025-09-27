namespace EKYCHangFireToOracleDB.Services
{
    public interface IDataSyncService
    {
        Task SyncSessionStepDetailsAsync();
        Task SyncSessionsAsync();
        Task SyncLinesAsync();
        Task SyncAllDataAsync();
        Task SyncAllDataBatchAsync(int batchSize = 1000);
        Task SyncSessionStepDetailsBatchAsync(int batchSize = 1000);
        Task SyncSessionsBatchAsync(int batchSize = 1000);
        Task SyncLinesBatchAsync(int batchSize = 1000);
        Task SyncOcrDataBatchAsync(int batchSize = 1000);
        Task ExecuteOptimizedMigrationAsync();
    }
    public class DataSyncService : IDataSyncService
    {
        private readonly IPostgreSQLRepository _postgreSQLRepository;
        private readonly IOracleRepository _oracleRepository;
        private readonly ILogger<DataSyncService> _logger;

        public DataSyncService(
            IPostgreSQLRepository postgreSQLRepository,
            IOracleRepository oracleRepository,
            ILogger<DataSyncService> logger)
        {
            _postgreSQLRepository = postgreSQLRepository;
            _oracleRepository = oracleRepository;
            _logger = logger;
        }
        #region New Batch Methods

        public async Task SyncAllDataBatchAsync(int batchSize = 1000)
        {
            var fromDate = DateTime.Now.AddMonths(-3);
            _logger.LogInformation("Starting batch data sync with batch size {BatchSize} from {FromDate}", batchSize, fromDate);

            try
            {
                await SyncSessionStepDetailsBatchAsync(batchSize);
                await SyncSessionsBatchAsync(batchSize);
                await SyncLinesBatchAsync(batchSize);
                await SyncOcrDataBatchAsync(batchSize);

                _logger.LogInformation("Completed all batch data sync successfully");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during batch data sync");
                throw;
            }
        }

        public async Task SyncSessionStepDetailsBatchAsync(int batchSize = 1000)
        {
            var fromDate = DateTime.Now.AddMonths(-3);
            _logger.LogInformation("Starting SessionStepDetails batch sync with batch size {BatchSize}", batchSize);

            try
            {
                var sessionSteps = await _postgreSQLRepository.GetSessionStepsFromLastThreeMonthsBatchAsync(fromDate, batchSize);
                await _oracleRepository.OverwriteSessionStepDetailsBatchAsync(sessionSteps, batchSize);

                _logger.LogInformation("Completed SessionStepDetails batch sync with {Count} records", sessionSteps.Count);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during SessionStepDetails batch sync");
                throw;
            }
        }

        public async Task SyncSessionsBatchAsync(int batchSize = 1000)
        {
            var fromDate = DateTime.Now.AddMonths(-3);
            _logger.LogInformation("Starting Sessions batch sync with batch size {BatchSize}", batchSize);

            try
            {
                var sessions = await _postgreSQLRepository.GetSessionsFromLastThreeMonthsBatchAsync(fromDate, batchSize);
                await _oracleRepository.OverwriteSessionsBatchAsync(sessions, batchSize);

                _logger.LogInformation("Completed Sessions batch sync with {Count} records", sessions.Count);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during Sessions batch sync");
                throw;
            }
        }

        public async Task SyncLinesBatchAsync(int batchSize = 1000)
        {
            var fromDate = DateTime.Now.AddMonths(-3);
            _logger.LogInformation("Starting Lines batch sync with batch size {BatchSize}", batchSize);

            try
            {
                var lines = await _postgreSQLRepository.GetLinesFromLastThreeMonthsBatchAsync(fromDate, batchSize);
                await _oracleRepository.OverwriteLinesBatchAsync(lines, batchSize);

                _logger.LogInformation("Completed Lines batch sync with {Count} records", lines.Count);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during Lines batch sync");
                throw;
            }
        }

        public async Task SyncOcrDataBatchAsync(int batchSize = 1000)
        {
            var fromDate = DateTime.Now.AddMonths(-3);
            _logger.LogInformation("Starting OCR Data batch sync from {FromDate} with batch size {BatchSize}", fromDate, batchSize);

            try
            {
                // Get sessions in batches to reduce memory usage
                var sessions = await _postgreSQLRepository.GetSessionsFromLastThreeMonthsBatchAsync(fromDate, batchSize);
                var sessionIds = sessions.Select(s => s.ID).ToList();

                if (sessionIds.Any())
                {
                    // Process OCR data in chunks of session IDs
                    for (int i = 0; i < sessionIds.Count; i += batchSize)
                    {
                        var sessionIdBatch = sessionIds.Skip(i).Take(batchSize).ToList();
                        var ocrData = await _postgreSQLRepository.GetOcrDataBySessionIdsAsync(sessionIdBatch);

                        if (ocrData.Any())
                        {
                            await _oracleRepository.OverwriteOcrDataBatchAsync(ocrData, batchSize);
                            _logger.LogInformation("Processed OCR data batch {BatchNumber} ({Count} records)",
                                (i / batchSize) + 1, ocrData.Count);
                        }
                    }

                    _logger.LogInformation("Completed OCR Data batch sync for {TotalSessions} sessions", sessionIds.Count);
                }
                else
                {
                    _logger.LogInformation("No sessions found, skipping OCR Data batch sync");
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during OCR Data batch sync");
                throw;
            }
        }

        #endregion
        public async Task SyncSessionStepDetailsAsync()
        {
            try
            {
                _logger.LogInformation("Starting SessionStepDetails sync...");

                var threeMonthsAgo = DateTime.Now.AddMonths(-3);
                var sessionSteps = await _postgreSQLRepository.GetSessionStepsFromLastThreeMonthsAsync(threeMonthsAgo);

                await _oracleRepository.OverwriteSessionStepDetailsAsync(sessionSteps);

                _logger.LogInformation($"Successfully synced {sessionSteps.Count} SessionStepDetails records");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error syncing SessionStepDetails");
                throw;
            }
        }

        public async Task SyncSessionsAsync()
        {
            try
            {
                _logger.LogInformation("Starting Sessions sync...");

                var threeMonthsAgo = DateTime.Now.AddMonths(-3);
                var sessions = await _postgreSQLRepository.GetSessionsFromLastThreeMonthsAsync(threeMonthsAgo);

                // Get OCR data for sessions
                var sessionIds = sessions.Select(s => s.ID).ToList();
                var ocrDataList = await _postgreSQLRepository.GetOcrDataBySessionIdsAsync(sessionIds);

                await _oracleRepository.OverwriteSessionsAsync(sessions);
                await _oracleRepository.OverwriteOcrDataAsync(ocrDataList);

                _logger.LogInformation($"Successfully synced {sessions.Count} Sessions and {ocrDataList.Count} OCR data records");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error syncing Sessions");
                throw;
            }
        }

        public async Task SyncLinesAsync()
        {
            try
            {
                _logger.LogInformation("Starting Lines sync...");

                var threeMonthsAgo = DateTime.Now.AddMonths(-3);
                var lines = await _postgreSQLRepository.GetLinesFromLastThreeMonthsAsync(threeMonthsAgo);

                await _oracleRepository.OverwriteLinesAsync(lines);

                _logger.LogInformation($"Successfully synced {lines.Count} Line records");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error syncing Lines");
                throw;
            }
        }

        public async Task SyncAllDataAsync()
        {
            try
            {
                _logger.LogInformation("Starting full data sync...");

                await SyncSessionStepDetailsAsync();
                await SyncSessionsAsync();
                await SyncLinesAsync();

                _logger.LogInformation("Full data sync completed successfully");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during full data sync");
                throw;
            }
        }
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
                var sessionStepBatches = _postgreSQLRepository.GetSessionStepsStreamingAsync(fromDate, 10000);
                await foreach (var batch in sessionStepBatches)
                {
                    await _oracleRepository.OverwriteSessionStepDetailsBatchAsync(batch, 10000);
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
                var sessionBatches = _postgreSQLRepository.GetSessionsStreamingAsync(fromDate, 10000);
                await foreach (var batch in sessionBatches)
                {
                    await _oracleRepository.OverwriteSessionsBatchAsync(batch, 10000);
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
                var lineBatches = _postgreSQLRepository.GetLinesStreamingAsync(fromDate, 10000);
                await foreach (var batch in lineBatches)
                {
                    await _oracleRepository.OverwriteLinesBatchAsync(batch, 10000);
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
                var ocrBatches = _postgreSQLRepository.GetOcrDataStreamingAsync(fromDate, 2000);
                await foreach (var batch in ocrBatches)
                {
                    await _oracleRepository.OverwriteOcrDataBatchAsync(batch, 2000);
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
}
