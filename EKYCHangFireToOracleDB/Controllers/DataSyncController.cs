using Microsoft.AspNetCore.Mvc;
using Hangfire;
using EKYCHangFireToOracleDB.Services;

namespace EKYCHangFireToOracleDB.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    public class DataSyncController : ControllerBase
    {
        private readonly IDataSyncService _dataSyncService;
        private readonly ILogger<DataSyncController> _logger;

        public DataSyncController(
            IDataSyncService dataSyncService,
            ILogger<DataSyncController> logger)
        {
            _dataSyncService = dataSyncService;
            _logger = logger;
        }

        #region Original Sync Endpoints

        /// <summary>
        /// Triggers a complete data synchronization job
        /// </summary>
        [HttpPost("sync-all")]
        public IActionResult SyncAllData()
        {
            try
            {
                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncAllDataAsync());

                _logger.LogInformation("Triggered complete data sync job with ID: {JobId}", jobId);

                return Ok(new
                {
                    JobId = jobId,
                    Message = "Complete data synchronization job has been queued",
                    Type = "Full Sync"
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger complete data sync");
                return StatusCode(500, new { Error = "Failed to start synchronization", Details = ex.Message });
            }
        }

        /// <summary>
        /// Triggers synchronization of session step details only
        /// </summary>
        [HttpPost("sync-session-steps")]
        public IActionResult SyncSessionSteps()
        {
            try
            {
                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncSessionStepsAsync());

                _logger.LogInformation("Triggered session steps sync job with ID: {JobId}", jobId);

                return Ok(new
                {
                    JobId = jobId,
                    Message = "Session steps synchronization job has been queued",
                    Type = "Session Steps Sync"
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger session steps sync");
                return StatusCode(500, new { Error = "Failed to start session steps synchronization", Details = ex.Message });
            }
        }

        /// <summary>
        /// Triggers synchronization of sessions only
        /// </summary>
        [HttpPost("sync-sessions")]
        public IActionResult SyncSessions()
        {
            try
            {
                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncSessionsAsync());

                _logger.LogInformation("Triggered sessions sync job with ID: {JobId}", jobId);

                return Ok(new
                {
                    JobId = jobId,
                    Message = "Sessions synchronization job has been queued",
                    Type = "Sessions Sync"
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger sessions sync");
                return StatusCode(500, new { Error = "Failed to start sessions synchronization", Details = ex.Message });
            }
        }

        /// <summary>
        /// Triggers synchronization of lines only
        /// </summary>
        [HttpPost("sync-lines")]
        public IActionResult SyncLines()
        {
            try
            {
                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncLinesAsync());

                _logger.LogInformation("Triggered lines sync job with ID: {JobId}", jobId);

                return Ok(new
                {
                    JobId = jobId,
                    Message = "Lines synchronization job has been queued",
                    Type = "Lines Sync"
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger lines sync");
                return StatusCode(500, new { Error = "Failed to start lines synchronization", Details = ex.Message });
            }
        }

        #endregion

        #region Batch Sync Endpoints

        /// <summary>
        /// Triggers a batch data synchronization job with configurable batch size
        /// </summary>
        /// <param name="batchSize">Number of records to process per batch (default: 1000, max: 5000)</param>
        [HttpPost("sync-all-batch")]
        public IActionResult SyncAllDataBatch([FromQuery] int batchSize = 1000)
        {
            try
            {
                // Validate batch size
                if (batchSize < 100 || batchSize > 5000)
                {
                    return BadRequest(new { Error = "Batch size must be between 100 and 5000" });
                }

                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncAllDataBatchAsync(batchSize));

                _logger.LogInformation("Triggered batch data sync job with ID: {JobId}, batch size: {BatchSize}", jobId, batchSize);

                return Ok(new
                {
                    JobId = jobId,
                    Message = $"Batch data synchronization job has been queued with batch size {batchSize}",
                    Type = "Batch Full Sync",
                    BatchSize = batchSize
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger batch data sync with batch size {BatchSize}", batchSize);
                return StatusCode(500, new { Error = "Failed to start batch synchronization", Details = ex.Message });
            }
        }

        /// <summary>
        /// Triggers batch synchronization of session step details
        /// </summary>
        /// <param name="batchSize">Number of records to process per batch (default: 1000)</param>
        [HttpPost("sync-session-steps-batch")]
        public IActionResult SyncSessionStepsBatch([FromQuery] int batchSize = 1000)
        {
            try
            {
                if (batchSize < 100 || batchSize > 5000)
                {
                    return BadRequest(new { Error = "Batch size must be between 100 and 5000" });
                }

                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncSessionStepsBatchAsync(batchSize));

                _logger.LogInformation("Triggered session steps batch sync job with ID: {JobId}, batch size: {BatchSize}", jobId, batchSize);

                return Ok(new
                {
                    JobId = jobId,
                    Message = $"Session steps batch synchronization job has been queued with batch size {batchSize}",
                    Type = "Session Steps Batch Sync",
                    BatchSize = batchSize
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger session steps batch sync");
                return StatusCode(500, new { Error = "Failed to start session steps batch synchronization", Details = ex.Message });
            }
        }

        /// <summary>
        /// Triggers batch synchronization of sessions
        /// </summary>
        /// <param name="batchSize">Number of records to process per batch (default: 1000)</param>
        [HttpPost("sync-sessions-batch")]
        public IActionResult SyncSessionsBatch([FromQuery] int batchSize = 1000)
        {
            try
            {
                if (batchSize < 100 || batchSize > 5000)
                {
                    return BadRequest(new { Error = "Batch size must be between 100 and 5000" });
                }

                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncSessionsBatchAsync(batchSize));

                _logger.LogInformation("Triggered sessions batch sync job with ID: {JobId}, batch size: {BatchSize}", jobId, batchSize);

                return Ok(new
                {
                    JobId = jobId,
                    Message = $"Sessions batch synchronization job has been queued with batch size {batchSize}",
                    Type = "Sessions Batch Sync",
                    BatchSize = batchSize
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger sessions batch sync");
                return StatusCode(500, new { Error = "Failed to start sessions batch synchronization", Details = ex.Message });
            }
        }

        /// <summary>
        /// Triggers batch synchronization of lines
        /// </summary>
        /// <param name="batchSize">Number of records to process per batch (default: 1000)</param>
        [HttpPost("sync-lines-batch")]
        public IActionResult SyncLinesBatch([FromQuery] int batchSize = 1000)
        {
            try
            {
                if (batchSize < 100 || batchSize > 5000)
                {
                    return BadRequest(new { Error = "Batch size must be between 100 and 5000" });
                }

                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncLinesBatchAsync(batchSize));

                _logger.LogInformation("Triggered lines batch sync job with ID: {JobId}, batch size: {BatchSize}", jobId, batchSize);

                return Ok(new
                {
                    JobId = jobId,
                    Message = $"Lines batch synchronization job has been queued with batch size {batchSize}",
                    Type = "Lines Batch Sync",
                    BatchSize = batchSize
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger lines batch sync");
                return StatusCode(500, new { Error = "Failed to start lines batch synchronization", Details = ex.Message });
            }
        }

        /// <summary>
        /// Triggers batch synchronization of OCR data
        /// </summary>
        /// <param name="batchSize">Number of records to process per batch (default: 1000)</param>
        [HttpPost("sync-ocr-batch")]
        public IActionResult SyncOcrDataBatch([FromQuery] int batchSize = 1000)
        {
            try
            {
                if (batchSize < 100 || batchSize > 5000)
                {
                    return BadRequest(new { Error = "Batch size must be between 100 and 5000" });
                }

                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncOcrDataBatchAsync(batchSize));

                _logger.LogInformation("Triggered OCR data batch sync job with ID: {JobId}, batch size: {BatchSize}", jobId, batchSize);

                return Ok(new
                {
                    JobId = jobId,
                    Message = $"OCR data batch synchronization job has been queued with batch size {batchSize}",
                    Type = "OCR Data Batch Sync",
                    BatchSize = batchSize
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger OCR data batch sync");
                return StatusCode(500, new { Error = "Failed to start OCR data batch synchronization", Details = ex.Message });
            }
        }

        #endregion

        #region Memory-Optimized Sync Endpoints

        /// <summary>
        /// Triggers memory-optimized synchronization for large datasets
        /// </summary>
        [HttpPost("sync-memory-optimized")]
        public IActionResult SyncMemoryOptimized()
        {
            try
            {
                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncAllDataMemoryOptimizedAsync());

                _logger.LogInformation("Triggered memory-optimized sync job with ID: {JobId}", jobId);

                return Ok(new
                {
                    JobId = jobId,
                    Message = "Memory-optimized synchronization job has been queued (batch size: 500 + garbage collection)",
                    Type = "Memory Optimized Sync",
                    BatchSize = 500,
                    Features = new[] { "Small batch size", "Garbage collection", "Memory monitoring" }
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger memory-optimized sync");
                return StatusCode(500, new { Error = "Failed to start memory-optimized synchronization", Details = ex.Message });
            }
        }

        /// <summary>
        /// Triggers synchronization optimized for very large datasets
        /// </summary>
        [HttpPost("sync-large-dataset")]
        public IActionResult SyncLargeDataset()
        {
            try
            {
                var jobId = BackgroundJob.Enqueue<DataSyncJob>(job => job.SyncLargeDatasetAsync());

                _logger.LogInformation("Triggered large dataset sync job with ID: {JobId}", jobId);

                return Ok(new
                {
                    JobId = jobId,
                    Message = "Large dataset synchronization job has been queued (batch size: 250)",
                    Type = "Large Dataset Sync",
                    BatchSize = 250,
                    Features = new[] { "Very small batch size", "Optimized for millions of records" }
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to trigger large dataset sync");
                return StatusCode(500, new { Error = "Failed to start large dataset synchronization", Details = ex.Message });
            }
        }

        #endregion

        #region Job Status and Management

        /// <summary>
        /// Gets the status of a specific synchronization job
        /// </summary>
        /// <param name="jobId">The job ID returned when the job was queued</param>
        [HttpGet("job-status/{jobId}")]
        public IActionResult GetJobStatus(string jobId)
        {
            try
            {
                var monitoringApi = JobStorage.Current.GetMonitoringApi();
                var jobDetails = monitoringApi.JobDetails(jobId);

                if (jobDetails == null)
                {
                    return NotFound(new { Error = "Job not found", JobId = jobId });
                }

                var currentState = jobDetails.History.FirstOrDefault();

                return Ok(new
                {
                    JobId = jobId,
                    State = currentState?.StateName ?? "Unknown",
                    CreatedAt = jobDetails.CreatedAt,
                    Properties = jobDetails.Properties,
                    History = jobDetails.History.Take(5).Select(h => new
                    {
                        State = h.StateName,
                        CreatedAt = h.CreatedAt,
                        Reason = h.Reason
                    })
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to get job status for {JobId}", jobId);
                return StatusCode(500, new { Error = "Failed to get job status", Details = ex.Message });
            }
        }

        /// <summary>
        /// Gets a list of recent synchronization jobs
        /// </summary>
        [HttpGet("recent-jobs")]
        public IActionResult GetRecentJobs([FromQuery] int limit = 10)
        {
            try
            {
                var monitoringApi = JobStorage.Current.GetMonitoringApi();

                // Get recent jobs from different states
                var processingJobs = monitoringApi.ProcessingJobs(0, limit / 4);
                var enqueuedJobs = monitoringApi.EnqueuedJobs("default", 0, limit / 4);
                var succeededJobs = monitoringApi.SucceededJobs(0, limit / 2);
                var failedJobs = monitoringApi.FailedJobs(0, limit / 4);

                var recentJobs = new List<object>();

                // Add processing jobs
                recentJobs.AddRange(processingJobs.Select(job => new
                {
                    JobId = job.Key,
                    State = "Processing",
                    Method = job.Value.Job.Method.Name,
                    StartedAt = job.Value.StartedAt
                }));

                // Add enqueued jobs
                recentJobs.AddRange(enqueuedJobs.Select(job => new
                {
                    JobId = job.Key,
                    State = "Enqueued",
                    Method = job.Value.Job.Method.Name,
                    EnqueuedAt = job.Value.EnqueuedAt
                }));

                // Add succeeded jobs
                recentJobs.AddRange(succeededJobs.Select(job => new
                {
                    JobId = job.Key,
                    State = "Succeeded",
                    Method = job.Value.Job.Method.Name,
                    SucceededAt = job.Value.SucceededAt
                }));

                // Add failed jobs
                recentJobs.AddRange(failedJobs.Select(job => new
                {
                    JobId = job.Key,
                    State = "Failed",
                    Method = job.Value.Job.Method.Name,
                    FailedAt = job.Value.FailedAt,
                    ExceptionMessage = job.Value.ExceptionMessage
                }));

                return Ok(new
                {
                    TotalJobs = recentJobs.Count,
                    Jobs = recentJobs.Take(limit).OrderByDescending(j =>
                        j.GetType().GetProperty("StartedAt")?.GetValue(j) ??
                        j.GetType().GetProperty("EnqueuedAt")?.GetValue(j) ??
                        j.GetType().GetProperty("SucceededAt")?.GetValue(j) ??
                        j.GetType().GetProperty("FailedAt")?.GetValue(j))
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to get recent jobs");
                return StatusCode(500, new { Error = "Failed to get recent jobs", Details = ex.Message });
            }
        }

        /// <summary>
        /// Cancels a specific job if it's still in queue
        /// </summary>
        /// <param name="jobId">The job ID to cancel</param>
        [HttpDelete("cancel-job/{jobId}")]
        public IActionResult CancelJob(string jobId)
        {
            try
            {
                var result = BackgroundJob.Delete(jobId);

                if (result)
                {
                    _logger.LogInformation("Successfully cancelled job {JobId}", jobId);
                    return Ok(new { Message = "Job cancelled successfully", JobId = jobId });
                }
                else
                {
                    return BadRequest(new { Error = "Job could not be cancelled (may already be running or completed)", JobId = jobId });
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to cancel job {JobId}", jobId);
                return StatusCode(500, new { Error = "Failed to cancel job", Details = ex.Message });
            }
        }

        #endregion

        #region Health Check

        /// <summary>
        /// Health check endpoint for the data sync service
        /// </summary>
        [HttpGet("health")]
        public IActionResult HealthCheck()
        {
            try
            {
                return Ok(new
                {
                    Status = "Healthy",
                    Timestamp = DateTime.UtcNow,
                    Service = "DataSync API",
                    Version = "1.0.0",
                    AvailableEndpoints = new[]
                    {
                        "POST /api/datasync/sync-all - Full synchronization",
                        "POST /api/datasync/sync-all-batch?batchSize=1000 - Batch synchronization",
                        "POST /api/datasync/sync-memory-optimized - Memory optimized sync",
                        "GET /api/datasync/job-status/{jobId} - Check job status",
                        "GET /api/datasync/recent-jobs - Get recent jobs"
                    }
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Health check failed");
                return StatusCode(500, new { Status = "Unhealthy", Error = ex.Message });
            }
        }

        #endregion
    }
}