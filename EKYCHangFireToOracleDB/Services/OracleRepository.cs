using EKYCHangFireToOracleDB.Models;
using Oracle.ManagedDataAccess.Client;
using System.Data;

namespace EKYCHangFireToOracleDB.Services
{
    public interface IOracleRepository
    {
        Task OverwriteSessionStepDetailsAsync(List<SessionStepDetails> sessionSteps);
        Task OverwriteSessionsAsync(List<Session> sessions);
        Task OverwriteOcrDataAsync(List<OcrData> ocrDataList);
        Task OverwriteLinesAsync(List<LineDetails> lines);
        Task OverwriteSessionStepDetailsBatchAsync(IEnumerable<SessionStepDetails> sessionSteps, int batchSize = 1000);
        Task OverwriteSessionsBatchAsync(IEnumerable<Session> sessions, int batchSize = 1000);
        Task OverwriteOcrDataBatchAsync(IEnumerable<OcrData> ocrDataList, int batchSize = 1000);
        Task OverwriteLinesBatchAsync(IEnumerable<LineDetails> lines, int batchSize = 1000);
    }
    public class OracleRepository : IOracleRepository
    {
        private readonly string _connectionString;
         private const int OPTIMAL_BATCH_SIZE = 10000; // Increased for better performance
        private const int CLOB_BATCH_SIZE = 2000; // Smaller for CLOB data
        public OracleRepository(IConfiguration configuration)
        {
            _connectionString = configuration.GetConnectionString("Oracle");
        }

        public async Task OverwriteSessionStepDetailsAsync(List<SessionStepDetails> sessionSteps)
        {
            using var connection = new OracleConnection(_connectionString);
            await connection.OpenAsync();
            using var transaction = connection.BeginTransaction();

            try
            {
                // Delete existing data from the last 3 months
                var deleteQuery = @"
            DELETE FROM datausr.E_KYC_SESSIONSTEP_DETAILS 
            WHERE CREATIONTIME >= :p_fromDate";

                using var deleteCommand = new OracleCommand(deleteQuery, connection);
                deleteCommand.Transaction = transaction;
                deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.Date).Value = DateTime.Now.AddMonths(-3);
                await deleteCommand.ExecuteNonQueryAsync();

                // Insert new data
                var insertQuery = @"
            INSERT INTO datausr.E_KYC_SESSIONSTEP_DETAILS 
            (ID, UUID, UIDS, IDX, WORKFLOWTYPE, ROUTE, TITLE, DESCRIPTION, ICON, RESUME, 
             COMPLETED, DISABLED, REVIEW, SKIP, ACTIVE, SESSIONWORKFLOWID, CREATIONTIME, 
             MODIFICATIONTIME, DELETETIME, DELETED, COMPLETEDTIME)
            VALUES 
            (SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_uuid, :p_uid, :p_idx, :p_workflowtype, :p_route, :p_title, :p_description, :p_icon, :p_resume,
             :p_completed, :p_disabled, :p_review, :p_skip, :p_active, :p_sessionworkflowid, :p_creationtime,
             :p_modificationtime, :p_deletetime, :p_deleted, :p_completedtime)";

                using var insertCommand = new OracleCommand(insertQuery, connection);
                insertCommand.Transaction = transaction;
                insertCommand.BindByName = true;

                foreach (var sessionStep in sessionSteps)
                {
                    insertCommand.Parameters.Clear();
                    insertCommand.Parameters.Add(":p_uuid", OracleDbType.Varchar2).Value = sessionStep.UUID;
                    insertCommand.Parameters.Add(":p_uid", OracleDbType.Varchar2).Value = sessionStep.UID;
                    insertCommand.Parameters.Add(":p_idx", OracleDbType.Int32).Value = sessionStep.IDX;
                    insertCommand.Parameters.Add(":p_workflowtype", OracleDbType.Varchar2).Value = sessionStep.WORKFLOWTYPE ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_route", OracleDbType.Varchar2).Value = sessionStep.ROUTE;
                    insertCommand.Parameters.Add(":p_title", OracleDbType.Varchar2).Value = sessionStep.TITLE;
                    insertCommand.Parameters.Add(":p_description", OracleDbType.Varchar2).Value = sessionStep.DESCRIPTION ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_icon", OracleDbType.Varchar2).Value = sessionStep.ICON;
                    insertCommand.Parameters.Add(":p_resume", OracleDbType.Char).Value = sessionStep.RESUME ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_completed", OracleDbType.Char).Value = sessionStep.COMPLETED;
                    insertCommand.Parameters.Add(":p_disabled", OracleDbType.Char).Value = sessionStep.DISABLED;
                    insertCommand.Parameters.Add(":p_review", OracleDbType.Char).Value = sessionStep.REVIEW;
                    insertCommand.Parameters.Add(":p_skip", OracleDbType.Char).Value = sessionStep.SKIP;
                    insertCommand.Parameters.Add(":p_active", OracleDbType.Char).Value = sessionStep.ACTIVE;
                    insertCommand.Parameters.Add(":p_sessionworkflowid", OracleDbType.Int32).Value = sessionStep.SESSIONWORKFLOWID;
                    insertCommand.Parameters.Add(":p_creationtime", OracleDbType.TimeStamp).Value = sessionStep.CREATIONTIME;
                    insertCommand.Parameters.Add(":p_modificationtime", OracleDbType.TimeStamp).Value = sessionStep.MODIFICATIONTIME ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_deletetime", OracleDbType.TimeStamp).Value = sessionStep.DELETETIME ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_deleted", OracleDbType.Char).Value = sessionStep.DELETED;
                    insertCommand.Parameters.Add(":p_completedtime", OracleDbType.TimeStamp).Value = sessionStep.COMPLETEDTIME ?? (object)DBNull.Value;

                    await insertCommand.ExecuteNonQueryAsync();
                }

                await transaction.CommitAsync();
            }
            catch
            {
                await transaction.RollbackAsync();
                throw;
            }
        }
        public async Task OverwriteSessionsAsync(List<Session> sessions)
        {
            using var connection = new OracleConnection(_connectionString);
            await connection.OpenAsync();
            using var transaction = connection.BeginTransaction();

            try
            {
                // Delete existing data from the last 3 months
                var deleteQuery = @"
            DELETE FROM datausr.E_KYC_SESSION 
            WHERE CREATIONTIME >= :p_fromDate";

                using var deleteCommand = new OracleCommand(deleteQuery, connection);
                deleteCommand.Transaction = transaction;
                deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.Date).Value = DateTime.Now.AddMonths(-3);
                await deleteCommand.ExecuteNonQueryAsync();

                // Insert new data
                var insertQuery = @"
            INSERT INTO datausr.E_KYC_SESSION 
            (ID, UIDS, STATUS, EMAILCONFIRMED, PHONECONFIRMED, POLICYACCEPTED, OTPPHONE, OTPEMAIL, 
             FACEMATCHTHRESHOLD, LIVENESSTHRESHOLD, TOKENID, DOCUMENTACCEPTED, LIVENESSACCEPTED, 
             OCRDATAACCEPTED, SOCKETID, CREATIONTIME, MODIFICATIONTIME, DOSSIERSHAREUID, DELETETIME, 
             DELETED, ARCHIVEATTEMPTS, IDENTIFICATIONATTEMPTS, CHECKARCHIVEATTEMPTS, TSA, TSATIME, 
             OCRATTEMPTS, LOCKED, LOCKEDBY, LOCKEDON, ARCHIVEDATTEMPTTIME, SENTTOARCHIVEATTEMPTTIME)
            VALUES 
            (SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_uid, :p_status, :p_emailconfirmed, :p_phoneconfirmed, :p_policyaccepted, :p_otpphone, :p_otpemail,
             :p_facematchthreshold, :p_livenessthreshold, :p_tokenid, :p_documentaccepted, :p_livenessaccepted,
             :p_ocrdataaccepted, :p_socketid, :p_creationtime, :p_modificationtime, :p_dossiershareuid, :p_deletetime,
             :p_deleted, :p_archiveattempts, :p_identificationattempts, :p_checkarchiveattempts, :p_tsa, :p_tsatime,
             :p_ocrattempts, :p_locked, :p_lockedby, :p_lockedon, :p_archivedattempttime, :p_senttoarchiveattempttime)";

                using var insertCommand = new OracleCommand(insertQuery, connection);
                insertCommand.Transaction = transaction;
                insertCommand.BindByName = true;

                foreach (var session in sessions)
                {
                    insertCommand.Parameters.Clear();
                    insertCommand.Parameters.Add(":p_uid", OracleDbType.Varchar2).Value = session.UID;
                    insertCommand.Parameters.Add(":p_status", OracleDbType.Varchar2).Value = session.STATUS;
                    insertCommand.Parameters.Add(":p_emailconfirmed", OracleDbType.Char).Value = session.EMAILCONFIRMED;
                    insertCommand.Parameters.Add(":p_phoneconfirmed", OracleDbType.Char).Value = session.PHONECONFIRMED;
                    insertCommand.Parameters.Add(":p_policyaccepted", OracleDbType.Char).Value = session.POLICYACCEPTED;
                    insertCommand.Parameters.Add(":p_otpphone", OracleDbType.Varchar2).Value = session.OTPPHONE ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_otpemail", OracleDbType.Varchar2).Value = session.OTPEMAIL ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_facematchthreshold", OracleDbType.Varchar2).Value = session.FACEMATCHTHRESHOLD ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_livenessthreshold", OracleDbType.Varchar2).Value = session.LIVENESSTHRESHOLD ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_tokenid", OracleDbType.Int32).Value = session.TOKENID;
                    insertCommand.Parameters.Add(":p_documentaccepted", OracleDbType.Char).Value = session.DOCUMENTACCEPTED;
                    insertCommand.Parameters.Add(":p_livenessaccepted", OracleDbType.Char).Value = session.LIVENESSACCEPTED;
                    insertCommand.Parameters.Add(":p_ocrdataaccepted", OracleDbType.Char).Value = session.OCRDATAACCEPTED;
                    insertCommand.Parameters.Add(":p_socketid", OracleDbType.Varchar2).Value = session.SOCKETID ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_creationtime", OracleDbType.TimeStamp).Value = session.CREATIONTIME;
                    insertCommand.Parameters.Add(":p_modificationtime", OracleDbType.TimeStamp).Value = session.MODIFICATIONTIME ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_dossiershareuid", OracleDbType.Varchar2).Value = session.DOSSIERSHAREUID ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_deletetime", OracleDbType.TimeStamp).Value = session.DELETETIME ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_deleted", OracleDbType.Char).Value = session.DELETED;
                    insertCommand.Parameters.Add(":p_archiveattempts", OracleDbType.Int32).Value = session.ARCHIVEATTEMPTS;
                    insertCommand.Parameters.Add(":p_identificationattempts", OracleDbType.Int32).Value = session.IDENTIFICATIONATTEMPTS;
                    insertCommand.Parameters.Add(":p_checkarchiveattempts", OracleDbType.Int32).Value = session.CHECKARCHIVEATTEMPTS;
                    insertCommand.Parameters.Add(":p_tsa", OracleDbType.Char).Value = session.TSA;
                    insertCommand.Parameters.Add(":p_tsatime", OracleDbType.TimeStamp).Value = session.TSATIME ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_ocrattempts", OracleDbType.Int32).Value = session.OCRATTEMPTS;
                    insertCommand.Parameters.Add(":p_locked", OracleDbType.Char).Value = session.LOCKED;
                    insertCommand.Parameters.Add(":p_lockedby", OracleDbType.Varchar2).Value = session.LOCKEDBY ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_lockedon", OracleDbType.TimeStamp).Value = session.LOCKEDON ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_archivedattempttime", OracleDbType.TimeStamp).Value = session.ARCHIVEDATTEMPTTIME ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_senttoarchiveattempttime", OracleDbType.TimeStamp).Value = session.SENTTOARCHIVEATTEMPTTIME ?? (object)DBNull.Value;

                    await insertCommand.ExecuteNonQueryAsync();
                }

                await transaction.CommitAsync();
            }
            catch
            {
                await transaction.RollbackAsync();
                throw;
            }
        }
        public async Task OverwriteOcrDataAsync(List<OcrData> ocrDataList)
        {
            using var connection = new OracleConnection(_connectionString);
            await connection.OpenAsync();
            using var transaction = connection.BeginTransaction();

            try
            {
                // Delete existing OCR data for sessions from the last 3 months
                var deleteQuery = @"
            DELETE FROM datausr.E_KYC_OCR_DATA 
            WHERE SESSIONID IN (
                SELECT ID FROM E_KYC_SESSION 
                WHERE CREATIONTIME >= :p_fromDate
            )";

                using var deleteCommand = new OracleCommand(deleteQuery, connection);
                deleteCommand.Transaction = transaction;
                deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.Date).Value = DateTime.Now.AddMonths(-3);
                await deleteCommand.ExecuteNonQueryAsync();

                // Insert new OCR data
                var insertQuery = @"
            INSERT INTO datausr.E_KYC_OCR_DATA 
            (ID, SESSIONID, OCR_JSON, ADAPTED_OCR_JSON, FACE_TEMPLATES, LIVENESS_OUTPUT, REJECT_MOTIVATION)
            VALUES 
            (SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_sessionid, :p_ocr_json, :p_adapted_ocr_json, :p_face_templates, :p_liveness_output, :p_reject_motivation)";

                using var insertCommand = new OracleCommand(insertQuery, connection);
                insertCommand.Transaction = transaction;
                insertCommand.BindByName = true;

                foreach (var ocrData in ocrDataList)
                {
                    insertCommand.Parameters.Clear();
                    insertCommand.Parameters.Add(":p_sessionid", OracleDbType.Int32).Value = ocrData.SESSIONID;
                    insertCommand.Parameters.Add(":p_ocr_json", OracleDbType.Clob).Value = ocrData.OCR_JSON ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_adapted_ocr_json", OracleDbType.Clob).Value = ocrData.ADAPTED_OCR_JSON ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_face_templates", OracleDbType.Clob).Value = ocrData.FACE_TEMPLATES ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_liveness_output", OracleDbType.Clob).Value = ocrData.LIVENESS_OUTPUT ?? (object)DBNull.Value;
                    insertCommand.Parameters.Add(":p_reject_motivation", OracleDbType.Clob).Value = ocrData.REJECT_MOTIVATION ?? (object)DBNull.Value;

                    await insertCommand.ExecuteNonQueryAsync();
                }

                await transaction.CommitAsync();
            }
            catch
            {
                await transaction.RollbackAsync();
                throw;
            }
        }
        public async Task OverwriteLinesAsync(List<LineDetails> lines)
        {
            using var connection = new OracleConnection(_connectionString);
            await connection.OpenAsync();
            using var transaction = connection.BeginTransaction();

            try
            {
                // Delete existing data from the last 3 months
                var deleteQuery = @"
            DELETE FROM datausr.eKyc_LINE_details 
            WHERE CREATIONTIME >= :p_fromDate";

                using var deleteCommand = new OracleCommand(deleteQuery, connection);
                deleteCommand.Transaction = transaction;
                deleteCommand.BindByName = true;
                deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.TimeStamp).Value = DateTime.Now.AddMonths(-3);
                await deleteCommand.ExecuteNonQueryAsync();

                // Insert new data
                var insertQuery = @"
            INSERT INTO datausr.eKyc_LINE_details 
            (ID, UIDS, KITCODE, LINETYPE, MARKETTYPE, MSISDN, PASSPORTBARCODE, REFERENCENUMBER, 
             REQUIREREFERENCENUMBER, SIMCARD, SIMCARDTYPE, CREATIONTIME, MODIFICATIONTIME, 
             DELETETIME, DELETED, REFERENCEUID, FLOW, NATIONALID)
            VALUES 
            (SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_uid, :p_kitcode, :p_linetype, :p_markettype, :p_msisdn, :p_passportbarcode, :p_referencenumber,
             :p_requirereferencenumber, :p_simcard, :p_simcardtype, :p_creationtime, :p_modificationtime,
             :p_deletetime, :p_deleted, :p_referenceuid, :p_flow, :p_nationalid)";

                using var insertCommand = new OracleCommand(insertQuery, connection);
                insertCommand.Transaction = transaction;
                insertCommand.BindByName = true;

                // Define parameters once for reuse
                insertCommand.Parameters.Add(":p_uid", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_kitcode", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_linetype", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_markettype", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_msisdn", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_passportbarcode", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_referencenumber", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_requirereferencenumber", OracleDbType.Char, 1);
                insertCommand.Parameters.Add(":p_simcard", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_simcardtype", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_creationtime", OracleDbType.TimeStamp);
                insertCommand.Parameters.Add(":p_modificationtime", OracleDbType.TimeStamp);
                insertCommand.Parameters.Add(":p_deletetime", OracleDbType.TimeStamp);
                insertCommand.Parameters.Add(":p_deleted", OracleDbType.Char, 1);
                insertCommand.Parameters.Add(":p_referenceuid", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_flow", OracleDbType.Varchar2);
                insertCommand.Parameters.Add(":p_nationalid", OracleDbType.Varchar2);

                foreach (var line in lines)
                {
                    insertCommand.Parameters[":p_uid"].Value = (object?)line.UID ?? DBNull.Value;
                    insertCommand.Parameters[":p_kitcode"].Value = (object?)line.KITCODE ?? DBNull.Value;
                    insertCommand.Parameters[":p_linetype"].Value = (object?)line.LINETYPE ?? DBNull.Value;
                    insertCommand.Parameters[":p_markettype"].Value = (object?)line.MARKETTYPE ?? DBNull.Value;
                    insertCommand.Parameters[":p_msisdn"].Value = (object?)line.MSISDN ?? DBNull.Value;
                    insertCommand.Parameters[":p_passportbarcode"].Value = (object?)line.PASSPORTBARCODE ?? DBNull.Value;
                    insertCommand.Parameters[":p_referencenumber"].Value = (object?)line.REFERENCENUMBER ?? DBNull.Value;
                    insertCommand.Parameters[":p_requirereferencenumber"].Value = (object?)line.REQUIREREFERENCENUMBER ?? DBNull.Value;
                    insertCommand.Parameters[":p_simcard"].Value = (object?)line.SIMCARD ?? DBNull.Value;
                    insertCommand.Parameters[":p_simcardtype"].Value = (object?)line.SIMCARDTYPE ?? DBNull.Value;
                    insertCommand.Parameters[":p_creationtime"].Value = line.CREATIONTIME;
                    insertCommand.Parameters[":p_modificationtime"].Value = (object?)line.MODIFICATIONTIME ?? DBNull.Value;
                    insertCommand.Parameters[":p_deletetime"].Value = (object?)line.DELETETIME ?? DBNull.Value;
                    insertCommand.Parameters[":p_deleted"].Value = (object?)line.DELETED ?? DBNull.Value;
                    insertCommand.Parameters[":p_referenceuid"].Value = (object?)line.REFERENCEUID ?? DBNull.Value;
                    insertCommand.Parameters[":p_flow"].Value = (object?)line.FLOW ?? DBNull.Value;
                    insertCommand.Parameters[":p_nationalid"].Value = (object?)line.NATIONALID ?? DBNull.Value;

                    await insertCommand.ExecuteNonQueryAsync();
                }

                await transaction.CommitAsync();
            }
            catch
            {
                await transaction.RollbackAsync();
                throw;
            }
        }
        #region SessionStepDetails - High Performance Array Binding Implementation

        public async Task OverwriteSessionStepDetailsBatchAsync(IEnumerable<SessionStepDetails> sessionSteps, int batchSize = 10000)
        {
            using var connection = new OracleConnection(_connectionString);
            await connection.OpenAsync();
            using var transaction = connection.BeginTransaction();

            try
            {
                // Delete existing data once
                //await DeleteExistingSessionStepDetails(connection, transaction);

                // Process in optimized batches using array binding
                await ProcessSessionStepDetailsWithArrayBinding(sessionSteps, connection, transaction, batchSize);

                await transaction.CommitAsync();
                Console.WriteLine("SessionStepDetails migration completed successfully");
            }
            catch (Exception ex)
            {
                await transaction.RollbackAsync();
                Console.WriteLine($"Error in SessionStepDetails migration: {ex.Message}");
                throw;
            }
        }

        private async Task DeleteExistingSessionStepDetails(OracleConnection connection, OracleTransaction transaction)
        {
            var deleteQuery = @"DELETE FROM datausr.E_KYC_SESSIONSTEP_DETAILS WHERE CREATIONTIME >= :p_fromDate";

            using var deleteCommand = new OracleCommand(deleteQuery, connection);
            deleteCommand.Transaction = transaction;
            deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.Date).Value = DateTime.Now.AddMonths(-3);
            var deletedRows = await deleteCommand.ExecuteNonQueryAsync();
            Console.WriteLine($"Deleted {deletedRows:N0} existing SessionStepDetails records");
        }

        private async Task ProcessSessionStepDetailsWithArrayBinding(IEnumerable<SessionStepDetails> sessionSteps,
            OracleConnection connection, OracleTransaction transaction, int batchSize)
        {
            var batch = new List<SessionStepDetails>(batchSize);
            int totalProcessed = 0;

            foreach (var sessionStep in sessionSteps)
            {
                batch.Add(sessionStep);

                if (batch.Count >= batchSize)
                {
                    await InsertSessionStepDetailsArrayBinding(batch, connection, transaction);
                    totalProcessed += batch.Count;
                    Console.WriteLine($"Processed {totalProcessed:N0} SessionStepDetails records");
                    batch.Clear();

                    // Memory management for large datasets
                    if (totalProcessed % (batchSize * 5) == 0)
                    {
                        GC.Collect();
                        GC.WaitForPendingFinalizers();
                    }
                }
            }

            // Process remaining records
            if (batch.Count > 0)
            {
                await InsertSessionStepDetailsArrayBinding(batch, connection, transaction);
                totalProcessed += batch.Count;
                Console.WriteLine($"Completed processing {totalProcessed:N0} SessionStepDetails records");
            }
        }

        private async Task InsertSessionStepDetailsArrayBinding(List<SessionStepDetails> batch,
            OracleConnection connection, OracleTransaction transaction)
        {
            var insertQuery = @"
        INSERT INTO datausr.E_KYC_SESSIONSTEP_DETAILS 
        (ID, UUID, UIDS, IDX, WORKFLOWTYPE, ROUTE, TITLE, DESCRIPTION, ICON, RESUME, 
         COMPLETED, DISABLED, REVIEW, SKIP, ACTIVE, SESSIONWORKFLOWID, CREATIONTIME, 
         MODIFICATIONTIME, DELETETIME, DELETED, COMPLETEDTIME)
        VALUES 
        (SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_uuid, :p_uid, :p_idx, :p_workflowtype, :p_route, :p_title, :p_description, :p_icon, :p_resume,
         :p_completed, :p_disabled, :p_review, :p_skip, :p_active, :p_sessionworkflowid, :p_creationtime,
         :p_modificationtime, :p_deletetime, :p_deleted, :p_completedtime)";

            using var command = new OracleCommand(insertQuery, connection);
            command.Transaction = transaction;
            command.BindByName = true;
            command.ArrayBindCount = batch.Count;

            // Prepare arrays for bulk insert - this is 10x faster than individual inserts
            var uuids = batch.Select(x => x.UUID).ToArray();
            var uids = batch.Select(x => x.UID).ToArray();
            var indexes = batch.Select(x => x.IDX).ToArray();
            var workflowTypes = batch.Select(x => x.WORKFLOWTYPE).ToArray();
            var routes = batch.Select(x => x.ROUTE).ToArray();
            var titles = batch.Select(x => x.TITLE).ToArray();
            var descriptions = batch.Select(x => x.DESCRIPTION).ToArray();
            var icons = batch.Select(x => x.ICON).ToArray();
            var resumes = batch.Select(x => x.RESUME).ToArray();
            var completeds = batch.Select(x => x.COMPLETED).ToArray();
            var disableds = batch.Select(x => x.DISABLED).ToArray();
            var reviews = batch.Select(x => x.REVIEW).ToArray();
            var skips = batch.Select(x => x.SKIP).ToArray();
            var actives = batch.Select(x => x.ACTIVE).ToArray();
            var sessionWorkflowIds = batch.Select(x => x.SESSIONWORKFLOWID).ToArray();
            var creationTimes = batch.Select(x => x.CREATIONTIME).ToArray();
            var modificationTimes = batch.Select(x => x.MODIFICATIONTIME).ToArray();
            var deleteTimes = batch.Select(x => x.DELETETIME).ToArray();
            var deleteds = batch.Select(x => x.DELETED).ToArray();
            var completedTimes = batch.Select(x => x.COMPLETEDTIME).ToArray();

            // Bind arrays to parameters - Oracle executes all at once
            command.Parameters.Add(":p_uuid", OracleDbType.Varchar2, uuids, ParameterDirection.Input);
            command.Parameters.Add(":p_uid", OracleDbType.Varchar2, uids, ParameterDirection.Input);
            command.Parameters.Add(":p_idx", OracleDbType.Int32, indexes, ParameterDirection.Input);
            command.Parameters.Add(":p_workflowtype", OracleDbType.Varchar2, workflowTypes, ParameterDirection.Input);
            command.Parameters.Add(":p_route", OracleDbType.Varchar2, routes, ParameterDirection.Input);
            command.Parameters.Add(":p_title", OracleDbType.Varchar2, titles, ParameterDirection.Input);
            command.Parameters.Add(":p_description", OracleDbType.Varchar2, descriptions, ParameterDirection.Input);
            command.Parameters.Add(":p_icon", OracleDbType.Varchar2, icons, ParameterDirection.Input);
            command.Parameters.Add(":p_resume", OracleDbType.Char, resumes, ParameterDirection.Input);
            command.Parameters.Add(":p_completed", OracleDbType.Char, completeds, ParameterDirection.Input);
            command.Parameters.Add(":p_disabled", OracleDbType.Char, disableds, ParameterDirection.Input);
            command.Parameters.Add(":p_review", OracleDbType.Char, reviews, ParameterDirection.Input);
            command.Parameters.Add(":p_skip", OracleDbType.Char, skips, ParameterDirection.Input);
            command.Parameters.Add(":p_active", OracleDbType.Char, actives, ParameterDirection.Input);
            command.Parameters.Add(":p_sessionworkflowid", OracleDbType.Int32, sessionWorkflowIds, ParameterDirection.Input);
            command.Parameters.Add(":p_creationtime", OracleDbType.TimeStamp, creationTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_modificationtime", OracleDbType.TimeStamp, modificationTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_deletetime", OracleDbType.TimeStamp, deleteTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_deleted", OracleDbType.Char, deleteds, ParameterDirection.Input);
            command.Parameters.Add(":p_completedtime", OracleDbType.TimeStamp, completedTimes, ParameterDirection.Input);

            var rowsInserted = await command.ExecuteNonQueryAsync();
            Console.WriteLine($"Inserted {rowsInserted:N0} SessionStepDetails records in current batch");
        }

        // Legacy method for compatibility
        //public Task OverwriteSessionStepDetailsAsync(List<SessionStepDetails> sessionSteps) =>
        //    OverwriteSessionStepDetailsBatchAsync(sessionSteps, 10000);

        #endregion
        // Batch processing method for SessionStepDetails
        //public async Task OverwriteSessionStepDetailsBatchAsync(IEnumerable<SessionStepDetails> sessionSteps, int batchSize = 1000)
        //{
        //    using var connection = new OracleConnection(_connectionString);
        //    await connection.OpenAsync();
        //    using var transaction = connection.BeginTransaction();

        //    try
        //    {
        //        // Delete existing data from the last 3 months (only once)
        //        var deleteQuery = @"
        //    DELETE FROM datausr.E_KYC_SESSIONSTEP_DETAILS 
        //    WHERE CREATIONTIME >= :p_fromDate";

        //        using var deleteCommand = new OracleCommand(deleteQuery, connection);
        //        deleteCommand.Transaction = transaction;
        //        deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.Date).Value = DateTime.Now.AddMonths(-3);
        //        await deleteCommand.ExecuteNonQueryAsync();

        //        // Process in batches
        //        var batch = new List<SessionStepDetails>(batchSize);
        //        int processedCount = 0;

        //        foreach (var sessionStep in sessionSteps)
        //        {
        //            batch.Add(sessionStep);

        //            if (batch.Count >= batchSize)
        //            {
        //                await InsertSessionStepDetailsBatch(batch, connection, transaction);
        //                processedCount += batch.Count;
        //                Console.WriteLine($"Processed {processedCount} SessionStepDetails records");
        //                batch.Clear();
        //            }
        //        }

        //        // Process remaining records
        //        if (batch.Count > 0)
        //        {
        //            await InsertSessionStepDetailsBatch(batch, connection, transaction);
        //            processedCount += batch.Count;
        //            Console.WriteLine($"Processed {processedCount} SessionStepDetails records (final batch)");
        //        }

        //        await transaction.CommitAsync();
        //    }
        //    catch
        //    {
        //        await transaction.RollbackAsync();
        //        throw;
        //    }
        //}

        private async Task InsertSessionStepDetailsBatch(List<SessionStepDetails> batch, OracleConnection connection, OracleTransaction transaction)
        {
            var insertQuery = @"
        INSERT INTO datausr.E_KYC_SESSIONSTEP_DETAILS 
        (ID, UUID, UIDS, IDX, WORKFLOWTYPE, ROUTE, TITLE, DESCRIPTION, ICON, RESUME, 
         COMPLETED, DISABLED, REVIEW, SKIP, ACTIVE, SESSIONWORKFLOWID, CREATIONTIME, 
         MODIFICATIONTIME, DELETETIME, DELETED, COMPLETEDTIME)
        VALUES 
        (SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_uuid, :p_uid, :p_idx, :p_workflowtype, :p_route, :p_title, :p_description, :p_icon, :p_resume,
         :p_completed, :p_disabled, :p_review, :p_skip, :p_active, :p_sessionworkflowid, :p_creationtime,
         :p_modificationtime, :p_deletetime, :p_deleted, :p_completedtime)";

            using var insertCommand = new OracleCommand(insertQuery, connection);
            insertCommand.Transaction = transaction;
            insertCommand.BindByName = true;

            foreach (var sessionStep in batch)
            {
                insertCommand.Parameters.Clear();
                insertCommand.Parameters.Add(":p_uuid", OracleDbType.Varchar2).Value = sessionStep.UUID;
                insertCommand.Parameters.Add(":p_uid", OracleDbType.Varchar2).Value = sessionStep.UID;
                insertCommand.Parameters.Add(":p_idx", OracleDbType.Int32).Value = sessionStep.IDX;
                insertCommand.Parameters.Add(":p_workflowtype", OracleDbType.Varchar2).Value = sessionStep.WORKFLOWTYPE ?? (object)DBNull.Value;
                insertCommand.Parameters.Add(":p_route", OracleDbType.Varchar2).Value = sessionStep.ROUTE;
                insertCommand.Parameters.Add(":p_title", OracleDbType.Varchar2).Value = sessionStep.TITLE;
                insertCommand.Parameters.Add(":p_description", OracleDbType.Varchar2).Value = sessionStep.DESCRIPTION ?? (object)DBNull.Value;
                insertCommand.Parameters.Add(":p_icon", OracleDbType.Varchar2).Value = sessionStep.ICON;
                insertCommand.Parameters.Add(":p_resume", OracleDbType.Char).Value = sessionStep.RESUME ?? (object)DBNull.Value;
                insertCommand.Parameters.Add(":p_completed", OracleDbType.Char).Value = sessionStep.COMPLETED;
                insertCommand.Parameters.Add(":p_disabled", OracleDbType.Char).Value = sessionStep.DISABLED;
                insertCommand.Parameters.Add(":p_review", OracleDbType.Char).Value = sessionStep.REVIEW;
                insertCommand.Parameters.Add(":p_skip", OracleDbType.Char).Value = sessionStep.SKIP;
                insertCommand.Parameters.Add(":p_active", OracleDbType.Char).Value = sessionStep.ACTIVE;
                insertCommand.Parameters.Add(":p_sessionworkflowid", OracleDbType.Int32).Value = sessionStep.SESSIONWORKFLOWID;
                insertCommand.Parameters.Add(":p_creationtime", OracleDbType.TimeStamp).Value = sessionStep.CREATIONTIME;
                insertCommand.Parameters.Add(":p_modificationtime", OracleDbType.TimeStamp).Value = sessionStep.MODIFICATIONTIME ?? (object)DBNull.Value;
                insertCommand.Parameters.Add(":p_deletetime", OracleDbType.TimeStamp).Value = sessionStep.DELETETIME ?? (object)DBNull.Value;
                insertCommand.Parameters.Add(":p_deleted", OracleDbType.Char).Value = sessionStep.DELETED;
                insertCommand.Parameters.Add(":p_completedtime", OracleDbType.TimeStamp).Value = sessionStep.COMPLETEDTIME ?? (object)DBNull.Value;

                await insertCommand.ExecuteNonQueryAsync();
            }
        }
        #region Sessions - High Performance Array Binding Implementation

        public async Task OverwriteSessionsBatchAsync(IEnumerable<Session> sessions, int batchSize = 10000)
        {
            using var connection = new OracleConnection(_connectionString);
            await connection.OpenAsync();
            using var transaction = connection.BeginTransaction();

            try
            {
                // Delete existing data once
                //await DeleteExistingSessions(connection, transaction);

                // Process in optimized batches using array binding
                await ProcessSessionsWithArrayBinding(sessions, connection, transaction, batchSize);

                await transaction.CommitAsync();
                Console.WriteLine("Sessions migration completed successfully");
            }
            catch (Exception ex)
            {
                await transaction.RollbackAsync();
                Console.WriteLine($"Error in Sessions migration: {ex.Message}");
                throw;
            }
        }

        private async Task DeleteExistingSessions(OracleConnection connection, OracleTransaction transaction)
        {
            var deleteQuery = @"DELETE FROM datausr.E_KYC_SESSION WHERE CREATIONTIME >= :p_fromDate";

            using var deleteCommand = new OracleCommand(deleteQuery, connection);
            deleteCommand.Transaction = transaction;
            deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.Date).Value = DateTime.Now.AddMonths(-3);
            var deletedRows = await deleteCommand.ExecuteNonQueryAsync();
            Console.WriteLine($"Deleted {deletedRows:N0} existing Session records");
        }

        private async Task ProcessSessionsWithArrayBinding(IEnumerable<Session> sessions,
            OracleConnection connection, OracleTransaction transaction, int batchSize)
        {
            var batch = new List<Session>(batchSize);
            int totalProcessed = 0;

            foreach (var session in sessions)
            {
                batch.Add(session);

                if (batch.Count >= batchSize)
                {
                    await InsertSessionsArrayBinding(batch, connection, transaction);
                    totalProcessed += batch.Count;
                    Console.WriteLine($"Processed {totalProcessed:N0} Session records");
                    batch.Clear();

                    if (totalProcessed % (batchSize * 5) == 0)
                    {
                        GC.Collect();
                        GC.WaitForPendingFinalizers();
                    }
                }
            }

            if (batch.Count > 0)
            {
                await InsertSessionsArrayBinding(batch, connection, transaction);
                totalProcessed += batch.Count;
                Console.WriteLine($"Completed processing {totalProcessed:N0} Session records");
            }
        }

        private async Task InsertSessionsArrayBinding(List<Session> batch,
            OracleConnection connection, OracleTransaction transaction)
        {
            var insertQuery = @"
        INSERT INTO datausr.E_KYC_SESSION 
        (ID, UIDS, STATUS, EMAILCONFIRMED, PHONECONFIRMED, POLICYACCEPTED, OTPPHONE, OTPEMAIL, 
         FACEMATCHTHRESHOLD, LIVENESSTHRESHOLD, TOKENID, DOCUMENTACCEPTED, LIVENESSACCEPTED, 
         OCRDATAACCEPTED, SOCKETID, CREATIONTIME, MODIFICATIONTIME, DOSSIERSHAREUID, DELETETIME, 
         DELETED, ARCHIVEATTEMPTS, IDENTIFICATIONATTEMPTS, CHECKARCHIVEATTEMPTS, TSA, TSATIME, 
         OCRATTEMPTS, LOCKED, LOCKEDBY, LOCKEDON, ARCHIVEDATTEMPTTIME, SENTTOARCHIVEATTEMPTTIME)
        VALUES 
        (SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_uid, :p_status, :p_emailconfirmed, :p_phoneconfirmed, :p_policyaccepted, :p_otpphone, :p_otpemail,
         :p_facematchthreshold, :p_livenessthreshold, :p_tokenid, :p_documentaccepted, :p_livenessaccepted,
         :p_ocrdataaccepted, :p_socketid, :p_creationtime, :p_modificationtime, :p_dossiershareuid, :p_deletetime,
         :p_deleted, :p_archiveattempts, :p_identificationattempts, :p_checkarchiveattempts, :p_tsa, :p_tsatime,
         :p_ocrattempts, :p_locked, :p_lockedby, :p_lockedon, :p_archivedattempttime, :p_senttoarchiveattempttime)";

            using var command = new OracleCommand(insertQuery, connection);
            command.Transaction = transaction;
            command.BindByName = true;
            command.ArrayBindCount = batch.Count;

            // Prepare arrays for all Session fields
            var uids = batch.Select(x => x.UID).ToArray();
            var statuses = batch.Select(x => x.STATUS).ToArray();
            var emailConfirmeds = batch.Select(x => x.EMAILCONFIRMED).ToArray();
            var phoneConfirmeds = batch.Select(x => x.PHONECONFIRMED).ToArray();
            var policyAccepteds = batch.Select(x => x.POLICYACCEPTED).ToArray();
            var otpPhones = batch.Select(x => x.OTPPHONE).ToArray();
            var otpEmails = batch.Select(x => x.OTPEMAIL).ToArray();
            var faceMatchThresholds = batch.Select(x => x.FACEMATCHTHRESHOLD).ToArray();
            var livenessThresholds = batch.Select(x => x.LIVENESSTHRESHOLD).ToArray();
            var tokenIds = batch.Select(x => x.TOKENID).ToArray();
            var documentAccepteds = batch.Select(x => x.DOCUMENTACCEPTED).ToArray();
            var livenessAccepteds = batch.Select(x => x.LIVENESSACCEPTED).ToArray();
            var ocrDataAccepteds = batch.Select(x => x.OCRDATAACCEPTED).ToArray();
            var socketIds = batch.Select(x => x.SOCKETID).ToArray();
            var creationTimes = batch.Select(x => x.CREATIONTIME).ToArray();
            var modificationTimes = batch.Select(x => x.MODIFICATIONTIME).ToArray();
            var dossierShareUids = batch.Select(x => x.DOSSIERSHAREUID).ToArray();
            var deleteTimes = batch.Select(x => x.DELETETIME).ToArray();
            var deleteds = batch.Select(x => x.DELETED).ToArray();
            var archiveAttempts = batch.Select(x => x.ARCHIVEATTEMPTS).ToArray();
            var identificationAttempts = batch.Select(x => x.IDENTIFICATIONATTEMPTS).ToArray();
            var checkArchiveAttempts = batch.Select(x => x.CHECKARCHIVEATTEMPTS).ToArray();
            var tsas = batch.Select(x => x.TSA).ToArray();
            var tsaTimes = batch.Select(x => x.TSATIME).ToArray();
            var ocrAttempts = batch.Select(x => x.OCRATTEMPTS).ToArray();
            var lockeds = batch.Select(x => x.LOCKED).ToArray();
            var lockedBys = batch.Select(x => x.LOCKEDBY).ToArray();
            var lockedOns = batch.Select(x => x.LOCKEDON).ToArray();
            var archivedAttemptTimes = batch.Select(x => x.ARCHIVEDATTEMPTTIME).ToArray();
            var sentToArchiveAttemptTimes = batch.Select(x => x.SENTTOARCHIVEATTEMPTTIME).ToArray();

            // Bind all arrays to parameters
            command.Parameters.Add(":p_uid", OracleDbType.Varchar2, uids, ParameterDirection.Input);
            command.Parameters.Add(":p_status", OracleDbType.Varchar2, statuses, ParameterDirection.Input);
            command.Parameters.Add(":p_emailconfirmed", OracleDbType.Char, emailConfirmeds, ParameterDirection.Input);
            command.Parameters.Add(":p_phoneconfirmed", OracleDbType.Char, phoneConfirmeds, ParameterDirection.Input);
            command.Parameters.Add(":p_policyaccepted", OracleDbType.Char, policyAccepteds, ParameterDirection.Input);
            command.Parameters.Add(":p_otpphone", OracleDbType.Varchar2, otpPhones, ParameterDirection.Input);
            command.Parameters.Add(":p_otpemail", OracleDbType.Varchar2, otpEmails, ParameterDirection.Input);
            command.Parameters.Add(":p_facematchthreshold", OracleDbType.Varchar2, faceMatchThresholds, ParameterDirection.Input);
            command.Parameters.Add(":p_livenessthreshold", OracleDbType.Varchar2, livenessThresholds, ParameterDirection.Input);
            command.Parameters.Add(":p_tokenid", OracleDbType.Int32, tokenIds, ParameterDirection.Input);
            command.Parameters.Add(":p_documentaccepted", OracleDbType.Char, documentAccepteds, ParameterDirection.Input);
            command.Parameters.Add(":p_livenessaccepted", OracleDbType.Char, livenessAccepteds, ParameterDirection.Input);
            command.Parameters.Add(":p_ocrdataaccepted", OracleDbType.Char, ocrDataAccepteds, ParameterDirection.Input);
            command.Parameters.Add(":p_socketid", OracleDbType.Varchar2, socketIds, ParameterDirection.Input);
            command.Parameters.Add(":p_creationtime", OracleDbType.TimeStamp, creationTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_modificationtime", OracleDbType.TimeStamp, modificationTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_dossiershareuid", OracleDbType.Varchar2, dossierShareUids, ParameterDirection.Input);
            command.Parameters.Add(":p_deletetime", OracleDbType.TimeStamp, deleteTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_deleted", OracleDbType.Char, deleteds, ParameterDirection.Input);
            command.Parameters.Add(":p_archiveattempts", OracleDbType.Int32, archiveAttempts, ParameterDirection.Input);
            command.Parameters.Add(":p_identificationattempts", OracleDbType.Int32, identificationAttempts, ParameterDirection.Input);
            command.Parameters.Add(":p_checkarchiveattempts", OracleDbType.Int32, checkArchiveAttempts, ParameterDirection.Input);
            command.Parameters.Add(":p_tsa", OracleDbType.Char, tsas, ParameterDirection.Input);
            command.Parameters.Add(":p_tsatime", OracleDbType.TimeStamp, tsaTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_ocrattempts", OracleDbType.Int32, ocrAttempts, ParameterDirection.Input);
            command.Parameters.Add(":p_locked", OracleDbType.Char, lockeds, ParameterDirection.Input);
            command.Parameters.Add(":p_lockedby", OracleDbType.Varchar2, lockedBys, ParameterDirection.Input);
            command.Parameters.Add(":p_lockedon", OracleDbType.TimeStamp, lockedOns, ParameterDirection.Input);
            command.Parameters.Add(":p_archivedattempttime", OracleDbType.TimeStamp, archivedAttemptTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_senttoarchiveattempttime", OracleDbType.TimeStamp, sentToArchiveAttemptTimes, ParameterDirection.Input);

            var rowsInserted = await command.ExecuteNonQueryAsync();
            Console.WriteLine($"Inserted {rowsInserted:N0} Session records in current batch");
        }

        // Legacy method for compatibility
        //public Task OverwriteSessionsAsync(List<Session> sessions) =>
        //    OverwriteSessionsBatchAsync(sessions, 10000);

        #endregion
        // Batch processing method for Sessions
        //public async Task OverwriteSessionsBatchAsync(IEnumerable<Session> sessions, int batchSize = 1000)
        //{
        //    using var connection = new OracleConnection(_connectionString);
        //    await connection.OpenAsync();
        //    using var transaction = connection.BeginTransaction();

        //    try
        //    {
        //        // Delete existing data from the last 3 months
        //        var deleteQuery = @"
        //    DELETE FROM datausr.E_KYC_SESSION 
        //    WHERE CREATIONTIME >= :p_fromDate";

        //        using var deleteCommand = new OracleCommand(deleteQuery, connection);
        //        deleteCommand.Transaction = transaction;
        //        deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.Date).Value = DateTime.Now.AddMonths(-3);
        //        await deleteCommand.ExecuteNonQueryAsync();

        //        // Process in batches
        //        var batch = new List<Session>(batchSize);
        //        int processedCount = 0;

        //        foreach (var session in sessions)
        //        {
        //            batch.Add(session);

        //            if (batch.Count >= batchSize)
        //            {
        //                await InsertSessionsBatch(batch, connection, transaction);
        //                processedCount += batch.Count;
        //                Console.WriteLine($"Processed {processedCount} Session records");
        //                batch.Clear();
        //            }
        //        }

        //        // Process remaining records
        //        if (batch.Count > 0)
        //        {
        //            await InsertSessionsBatch(batch, connection, transaction);
        //            processedCount += batch.Count;
        //            Console.WriteLine($"Processed {processedCount} Session records (final batch)");
        //        }

        //        await transaction.CommitAsync();
        //    }
        //    catch
        //    {
        //        await transaction.RollbackAsync();
        //        throw;
        //    }
        //}

        //private async Task InsertSessionsBatch(List<Session> batch, OracleConnection connection, OracleTransaction transaction)
        //{
        //    var insertQuery = @"
        //INSERT INTO datausr.E_KYC_SESSION 
        //(ID, UIDS, STATUS, EMAILCONFIRMED, PHONECONFIRMED, POLICYACCEPTED, OTPPHONE, OTPEMAIL, 
        // FACEMATCHTHRESHOLD, LIVENESSTHRESHOLD, TOKENID, DOCUMENTACCEPTED, LIVENESSACCEPTED, 
        // OCRDATAACCEPTED, SOCKETID, CREATIONTIME, MODIFICATIONTIME, DOSSIERSHAREUID, DELETETIME, 
        // DELETED, ARCHIVEATTEMPTS, IDENTIFICATIONATTEMPTS, CHECKARCHIVEATTEMPTS, TSA, TSATIME, 
        // OCRATTEMPTS, LOCKED, LOCKEDBY, LOCKEDON, ARCHIVEDATTEMPTTIME, SENTTOARCHIVEATTEMPTTIME)
        //VALUES 
        //(SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_uid, :p_status, :p_emailconfirmed, :p_phoneconfirmed, :p_policyaccepted, :p_otpphone, :p_otpemail,
        // :p_facematchthreshold, :p_livenessthreshold, :p_tokenid, :p_documentaccepted, :p_livenessaccepted,
        // :p_ocrdataaccepted, :p_socketid, :p_creationtime, :p_modificationtime, :p_dossiershareuid, :p_deletetime,
        // :p_deleted, :p_archiveattempts, :p_identificationattempts, :p_checkarchiveattempts, :p_tsa, :p_tsatime,
        // :p_ocrattempts, :p_locked, :p_lockedby, :p_lockedon, :p_archivedattempttime, :p_senttoarchiveattempttime)";

        //    using var insertCommand = new OracleCommand(insertQuery, connection);
        //    insertCommand.Transaction = transaction;
        //    insertCommand.BindByName = true;

        //    foreach (var session in batch)
        //    {
        //        insertCommand.Parameters.Clear();
        //        insertCommand.Parameters.Add(":p_uid", OracleDbType.Varchar2).Value = session.UID;
        //        insertCommand.Parameters.Add(":p_status", OracleDbType.Varchar2).Value = session.STATUS;
        //        insertCommand.Parameters.Add(":p_emailconfirmed", OracleDbType.Char).Value = session.EMAILCONFIRMED;
        //        insertCommand.Parameters.Add(":p_phoneconfirmed", OracleDbType.Char).Value = session.PHONECONFIRMED;
        //        insertCommand.Parameters.Add(":p_policyaccepted", OracleDbType.Char).Value = session.POLICYACCEPTED;
        //        insertCommand.Parameters.Add(":p_otpphone", OracleDbType.Varchar2).Value = session.OTPPHONE ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_otpemail", OracleDbType.Varchar2).Value = session.OTPEMAIL ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_facematchthreshold", OracleDbType.Varchar2).Value = session.FACEMATCHTHRESHOLD ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_livenessthreshold", OracleDbType.Varchar2).Value = session.LIVENESSTHRESHOLD ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_tokenid", OracleDbType.Int32).Value = session.TOKENID;
        //        insertCommand.Parameters.Add(":p_documentaccepted", OracleDbType.Char).Value = session.DOCUMENTACCEPTED;
        //        insertCommand.Parameters.Add(":p_livenessaccepted", OracleDbType.Char).Value = session.LIVENESSACCEPTED;
        //        insertCommand.Parameters.Add(":p_ocrdataaccepted", OracleDbType.Char).Value = session.OCRDATAACCEPTED;
        //        insertCommand.Parameters.Add(":p_socketid", OracleDbType.Varchar2).Value = session.SOCKETID ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_creationtime", OracleDbType.TimeStamp).Value = session.CREATIONTIME;
        //        insertCommand.Parameters.Add(":p_modificationtime", OracleDbType.TimeStamp).Value = session.MODIFICATIONTIME ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_dossiershareuid", OracleDbType.Varchar2).Value = session.DOSSIERSHAREUID ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_deletetime", OracleDbType.TimeStamp).Value = session.DELETETIME ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_deleted", OracleDbType.Char).Value = session.DELETED;
        //        insertCommand.Parameters.Add(":p_archiveattempts", OracleDbType.Int32).Value = session.ARCHIVEATTEMPTS;
        //        insertCommand.Parameters.Add(":p_identificationattempts", OracleDbType.Int32).Value = session.IDENTIFICATIONATTEMPTS;
        //        insertCommand.Parameters.Add(":p_checkarchiveattempts", OracleDbType.Int32).Value = session.CHECKARCHIVEATTEMPTS;
        //        insertCommand.Parameters.Add(":p_tsa", OracleDbType.Char).Value = session.TSA;
        //        insertCommand.Parameters.Add(":p_tsatime", OracleDbType.TimeStamp).Value = session.TSATIME ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_ocrattempts", OracleDbType.Int32).Value = session.OCRATTEMPTS;
        //        insertCommand.Parameters.Add(":p_locked", OracleDbType.Char).Value = session.LOCKED;
        //        insertCommand.Parameters.Add(":p_lockedby", OracleDbType.Varchar2).Value = session.LOCKEDBY ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_lockedon", OracleDbType.TimeStamp).Value = session.LOCKEDON ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_archivedattempttime", OracleDbType.TimeStamp).Value = session.ARCHIVEDATTEMPTTIME ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_senttoarchiveattempttime", OracleDbType.TimeStamp).Value = session.SENTTOARCHIVEATTEMPTTIME ?? (object)DBNull.Value;

        //        await insertCommand.ExecuteNonQueryAsync();
        //    }
        //}
        #region OCR Data - Optimized for CLOB fields (smaller batches)

        public async Task OverwriteOcrDataBatchAsync(IEnumerable<OcrData> ocrDataList, int batchSize = 2000)
        {
            using var connection = new OracleConnection(_connectionString);
            await connection.OpenAsync();
            using var transaction = connection.BeginTransaction();

            try
            {
                // Delete existing OCR data
                //await DeleteExistingOcrData(connection, transaction);

                // Process in smaller batches due to CLOB fields taking more memory
                await ProcessOcrDataWithArrayBinding(ocrDataList, connection, transaction, batchSize);

                await transaction.CommitAsync();
                Console.WriteLine("OCR Data migration completed successfully");
            }
            catch (Exception ex)
            {
                await transaction.RollbackAsync();
                Console.WriteLine($"Error in OCR Data migration: {ex.Message}");
                throw;
            }
        }

        private async Task DeleteExistingOcrData(OracleConnection connection, OracleTransaction transaction)
        {
            var deleteQuery = @"
        DELETE FROM datausr.E_KYC_OCR_DATA 
        WHERE SESSIONID IN (
            SELECT ID FROM datausr.E_KYC_SESSION 
            WHERE CREATIONTIME >= :p_fromDate
        )";

            using var deleteCommand = new OracleCommand(deleteQuery, connection);
            deleteCommand.Transaction = transaction;
            deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.Date).Value = DateTime.Now.AddMonths(-3);
            var deletedRows = await deleteCommand.ExecuteNonQueryAsync();
            Console.WriteLine($"Deleted {deletedRows:N0} existing OCR Data records");
        }

        private async Task ProcessOcrDataWithArrayBinding(IEnumerable<OcrData> ocrDataList,
            OracleConnection connection, OracleTransaction transaction, int batchSize)
        {
            var batch = new List<OcrData>(batchSize);
            int totalProcessed = 0;

            foreach (var ocrData in ocrDataList)
            {
                batch.Add(ocrData);

                if (batch.Count >= batchSize)
                {
                    await InsertOcrDataArrayBinding(batch, connection, transaction);
                    totalProcessed += batch.Count;
                    Console.WriteLine($"Processed {totalProcessed:N0} OCR Data records");
                    batch.Clear();

                    // More frequent GC for CLOB data to manage memory better
                    if (totalProcessed % (batchSize * 3) == 0)
                    {
                        GC.Collect();
                        GC.WaitForPendingFinalizers();
                        GC.Collect(); // Double collection for CLOB cleanup
                    }
                }
            }

            if (batch.Count > 0)
            {
                await InsertOcrDataArrayBinding(batch, connection, transaction);
                totalProcessed += batch.Count;
                Console.WriteLine($"Completed processing {totalProcessed:N0} OCR Data records");
            }
        }

        private async Task InsertOcrDataArrayBinding(List<OcrData> batch,
            OracleConnection connection, OracleTransaction transaction)
        {
            var insertQuery = @"
        INSERT INTO datausr.E_KYC_OCR_DATA 
        (ID, SESSIONID, OCR_JSON, ADAPTED_OCR_JSON, FACE_TEMPLATES, LIVENESS_OUTPUT, REJECT_MOTIVATION)
        VALUES 
        (SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_sessionid, :p_ocr_json, :p_adapted_ocr_json, :p_face_templates, :p_liveness_output, :p_reject_motivation)";

            using var command = new OracleCommand(insertQuery, connection);
            command.Transaction = transaction;
            command.BindByName = true;
            command.ArrayBindCount = batch.Count;

            // Prepare arrays for OCR Data - CLOB fields need special handling
            var sessionIds = batch.Select(x => x.SESSIONID).ToArray();
            var ocrJsons = batch.Select(x => x.OCR_JSON).ToArray();
            var adaptedOcrJsons = batch.Select(x => x.ADAPTED_OCR_JSON).ToArray();
            var faceTemplates = batch.Select(x => x.FACE_TEMPLATES).ToArray();
            var livenessOutputs = batch.Select(x => x.LIVENESS_OUTPUT).ToArray();
            var rejectMotivations = batch.Select(x => x.REJECT_MOTIVATION).ToArray();

            // Bind arrays to parameters - CLOBs handle nulls automatically
            command.Parameters.Add(":p_sessionid", OracleDbType.Int32, sessionIds, ParameterDirection.Input);
            command.Parameters.Add(":p_ocr_json", OracleDbType.Clob, ocrJsons, ParameterDirection.Input);
            command.Parameters.Add(":p_adapted_ocr_json", OracleDbType.Clob, adaptedOcrJsons, ParameterDirection.Input);
            command.Parameters.Add(":p_face_templates", OracleDbType.Clob, faceTemplates, ParameterDirection.Input);
            command.Parameters.Add(":p_liveness_output", OracleDbType.Clob, livenessOutputs, ParameterDirection.Input);
            command.Parameters.Add(":p_reject_motivation", OracleDbType.Clob, rejectMotivations, ParameterDirection.Input);

            var rowsInserted = await command.ExecuteNonQueryAsync();
            Console.WriteLine($"Inserted {rowsInserted:N0} OCR Data records in current batch");
        }

        // Legacy method for compatibility 

        #endregion
        // Similar batch methods for OcrData and Lines would follow the same pattern...
        //public async Task OverwriteOcrDataBatchAsync(IEnumerable<OcrData> ocrDataList, int batchSize = 1000)
        //{
        //    using var connection = new OracleConnection(_connectionString);
        //    await connection.OpenAsync();
        //    using var transaction = connection.BeginTransaction();

        //    try
        //    {
        //        // Delete existing OCR data for sessions from the last 3 months (only once)
        //        var deleteQuery = @"
        //    DELETE FROM datausr.E_KYC_OCR_DATA 
        //    WHERE SESSIONID IN (
        //        SELECT ID FROM E_KYC_SESSION 
        //        WHERE CREATIONTIME >= :p_fromDate
        //    )";

        //        using var deleteCommand = new OracleCommand(deleteQuery, connection);
        //        deleteCommand.Transaction = transaction;
        //        deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.Date).Value = DateTime.Now.AddMonths(-3);
        //        await deleteCommand.ExecuteNonQueryAsync();

        //        // Process in batches
        //        var batch = new List<OcrData>(batchSize);
        //        int processedCount = 0;

        //        foreach (var ocrData in ocrDataList)
        //        {
        //            batch.Add(ocrData);

        //            if (batch.Count >= batchSize)
        //            {
        //                await InsertOcrDataBatch(batch, connection, transaction);
        //                processedCount += batch.Count;
        //                Console.WriteLine($"Processed {processedCount} OCR Data records");
        //                batch.Clear();
        //            }
        //        }

        //        // Process remaining records
        //        if (batch.Count > 0)
        //        {
        //            await InsertOcrDataBatch(batch, connection, transaction);
        //            processedCount += batch.Count;
        //            Console.WriteLine($"Processed {processedCount} OCR Data records (final batch)");
        //        }

        //        await transaction.CommitAsync();
        //    }
        //    catch
        //    {
        //        await transaction.RollbackAsync();
        //        throw;
        //    }
        //}

        //private async Task InsertOcrDataBatch(List<OcrData> batch, OracleConnection connection, OracleTransaction transaction)
        //{
        //    var insertQuery = @"
        //INSERT INTO datausr.E_KYC_OCR_DATA 
        //(ID, SESSIONID, OCR_JSON, ADAPTED_OCR_JSON, FACE_TEMPLATES, LIVENESS_OUTPUT, REJECT_MOTIVATION)
        //VALUES 
        //(SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_sessionid, :p_ocr_json, :p_adapted_ocr_json, :p_face_templates, :p_liveness_output, :p_reject_motivation)";

        //    using var insertCommand = new OracleCommand(insertQuery, connection);
        //    insertCommand.Transaction = transaction;
        //    insertCommand.BindByName = true;

        //    foreach (var ocrData in batch)
        //    {
        //        insertCommand.Parameters.Clear();
        //        insertCommand.Parameters.Add(":p_sessionid", OracleDbType.Int32).Value = ocrData.SESSIONID;
        //        insertCommand.Parameters.Add(":p_ocr_json", OracleDbType.Clob).Value = ocrData.OCR_JSON ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_adapted_ocr_json", OracleDbType.Clob).Value = ocrData.ADAPTED_OCR_JSON ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_face_templates", OracleDbType.Clob).Value = ocrData.FACE_TEMPLATES ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_liveness_output", OracleDbType.Clob).Value = ocrData.LIVENESS_OUTPUT ?? (object)DBNull.Value;
        //        insertCommand.Parameters.Add(":p_reject_motivation", OracleDbType.Clob).Value = ocrData.REJECT_MOTIVATION ?? (object)DBNull.Value;

        //        await insertCommand.ExecuteNonQueryAsync();
        //    }
        //}
        #region Lines - High Performance Array Binding Implementation

        public async Task OverwriteLinesBatchAsync(IEnumerable<LineDetails> lines, int batchSize = 10000)
        {
            using var connection = new OracleConnection(_connectionString);
            await connection.OpenAsync();
            using var transaction = connection.BeginTransaction();

            try
            {
                // Delete existing data
                //await DeleteExistingLines(connection, transaction);

                // Process in optimized batches
                await ProcessLinesWithArrayBinding(lines, connection, transaction, batchSize);

                await transaction.CommitAsync();
                Console.WriteLine("Lines migration completed successfully");
            }
            catch (Exception ex)
            {
                await transaction.RollbackAsync();
                Console.WriteLine($"Error in Lines migration: {ex.Message}");
                throw;
            }
        }

        private async Task DeleteExistingLines(OracleConnection connection, OracleTransaction transaction)
        {
            var deleteQuery = @"DELETE FROM datausr.eKyc_LINE_details WHERE CREATIONTIME >= :p_fromDate";

            using var deleteCommand = new OracleCommand(deleteQuery, connection);
            deleteCommand.Transaction = transaction;
            deleteCommand.BindByName = true;
            deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.TimeStamp).Value = DateTime.Now.AddMonths(-3);
            var deletedRows = await deleteCommand.ExecuteNonQueryAsync();
            Console.WriteLine($"Deleted {deletedRows:N0} existing Line records");
        }

        private async Task ProcessLinesWithArrayBinding(IEnumerable<LineDetails> lines,
            OracleConnection connection, OracleTransaction transaction, int batchSize)
        {
            var batch = new List<LineDetails>(batchSize);
            int totalProcessed = 0;

            foreach (var line in lines)
            {
                batch.Add(line);

                if (batch.Count >= batchSize)
                {
                    await InsertLinesArrayBinding(batch, connection, transaction);
                    totalProcessed += batch.Count;
                    Console.WriteLine($"Processed {totalProcessed:N0} Line records");
                    batch.Clear();

                    if (totalProcessed % (batchSize * 5) == 0)
                    {
                        GC.Collect();
                        GC.WaitForPendingFinalizers();
                    }
                }
            }

            if (batch.Count > 0)
            {
                await InsertLinesArrayBinding(batch, connection, transaction);
                totalProcessed += batch.Count;
                Console.WriteLine($"Completed processing {totalProcessed:N0} Line records");
            }
        }

        private async Task InsertLinesArrayBinding(List<LineDetails> batch,
            OracleConnection connection, OracleTransaction transaction)
        {
            var insertQuery = @"
        INSERT INTO datausr.eKyc_LINE_details 
        (ID, UIDS, KITCODE, LINETYPE, MARKETTYPE, MSISDN, PASSPORTBARCODE, REFERENCENUMBER, 
         REQUIREREFERENCENUMBER, SIMCARD, SIMCARDTYPE, CREATIONTIME, MODIFICATIONTIME, 
         DELETETIME, DELETED, REFERENCEUID, FLOW, NATIONALID)
        VALUES 
        (SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_uid, :p_kitcode, :p_linetype, :p_markettype, :p_msisdn, :p_passportbarcode, :p_referencenumber,
         :p_requirereferencenumber, :p_simcard, :p_simcardtype, :p_creationtime, :p_modificationtime,
         :p_deletetime, :p_deleted, :p_referenceuid, :p_flow, :p_nationalid)";

            using var command = new OracleCommand(insertQuery, connection);
            command.Transaction = transaction;
            command.BindByName = true;
            command.ArrayBindCount = batch.Count;

            // Prepare arrays for all Line fields
            var uids = batch.Select(x => x.UID).ToArray();
            var kitCodes = batch.Select(x => x.KITCODE).ToArray();
            var lineTypes = batch.Select(x => x.LINETYPE).ToArray();
            var marketTypes = batch.Select(x => x.MARKETTYPE).ToArray();
            var msisdns = batch.Select(x => x.MSISDN).ToArray();
            var passportBarcodes = batch.Select(x => x.PASSPORTBARCODE).ToArray();
            var referenceNumbers = batch.Select(x => x.REFERENCENUMBER).ToArray();
            var requireReferenceNumbers = batch.Select(x => x.REQUIREREFERENCENUMBER).ToArray();
            var simCards = batch.Select(x => x.SIMCARD).ToArray();
            var simCardTypes = batch.Select(x => x.SIMCARDTYPE).ToArray();
            var creationTimes = batch.Select(x => x.CREATIONTIME).ToArray();
            var modificationTimes = batch.Select(x => x.MODIFICATIONTIME).ToArray();
            var deleteTimes = batch.Select(x => x.DELETETIME).ToArray();
            var deleteds = batch.Select(x => x.DELETED).ToArray();
            var referenceUids = batch.Select(x => x.REFERENCEUID).ToArray();
            var flows = batch.Select(x => x.FLOW).ToArray();
            var nationalIds = batch.Select(x => x.NATIONALID).ToArray();

            // Bind arrays to parameters
            command.Parameters.Add(":p_uid", OracleDbType.Varchar2, uids, ParameterDirection.Input);
            command.Parameters.Add(":p_kitcode", OracleDbType.Varchar2, kitCodes, ParameterDirection.Input);
            command.Parameters.Add(":p_linetype", OracleDbType.Varchar2, lineTypes, ParameterDirection.Input);
            command.Parameters.Add(":p_markettype", OracleDbType.Varchar2, marketTypes, ParameterDirection.Input);
            command.Parameters.Add(":p_msisdn", OracleDbType.Varchar2, msisdns, ParameterDirection.Input);
            command.Parameters.Add(":p_passportbarcode", OracleDbType.Varchar2, passportBarcodes, ParameterDirection.Input);
            command.Parameters.Add(":p_referencenumber", OracleDbType.Varchar2, referenceNumbers, ParameterDirection.Input);
            command.Parameters.Add(":p_requirereferencenumber", OracleDbType.Char, requireReferenceNumbers, ParameterDirection.Input);
            command.Parameters.Add(":p_simcard", OracleDbType.Varchar2, simCards, ParameterDirection.Input);
            command.Parameters.Add(":p_simcardtype", OracleDbType.Varchar2, simCardTypes, ParameterDirection.Input);
            command.Parameters.Add(":p_creationtime", OracleDbType.TimeStamp, creationTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_modificationtime", OracleDbType.TimeStamp, modificationTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_deletetime", OracleDbType.TimeStamp, deleteTimes, ParameterDirection.Input);
            command.Parameters.Add(":p_deleted", OracleDbType.Char, deleteds, ParameterDirection.Input);
            command.Parameters.Add(":p_referenceuid", OracleDbType.Varchar2, referenceUids, ParameterDirection.Input);
            command.Parameters.Add(":p_flow", OracleDbType.Varchar2, flows, ParameterDirection.Input);
            command.Parameters.Add(":p_nationalid", OracleDbType.Varchar2, nationalIds, ParameterDirection.Input);

            var rowsInserted = await command.ExecuteNonQueryAsync();
            Console.WriteLine($"Inserted {rowsInserted:N0} Line records in current batch");
        }

        // Legacy method for compatibility
        //public Task OverwriteLinesAsync(List<LineDetails> lines) =>
        //    OverwriteLinesBatchAsync(lines, 10000);

        #endregion
        //public async Task OverwriteLinesBatchAsync(IEnumerable<LineDetails> lines, int batchSize = 1000)
        //{
        //    using var connection = new OracleConnection(_connectionString);
        //    await connection.OpenAsync();
        //    using var transaction = connection.BeginTransaction();

        //    try
        //    {
        //        // Delete existing data from the last 3 months (only once)
        //        var deleteQuery = @"
        //    DELETE FROM datausr.eKyc_LINE_details 
        //    WHERE CREATIONTIME >= :p_fromDate";

        //        using var deleteCommand = new OracleCommand(deleteQuery, connection);
        //        deleteCommand.Transaction = transaction;
        //        deleteCommand.BindByName = true;
        //        deleteCommand.Parameters.Add(":p_fromDate", OracleDbType.TimeStamp).Value = DateTime.Now.AddMonths(-3);
        //        await deleteCommand.ExecuteNonQueryAsync();

        //        // Process in batches
        //        var batch = new List<LineDetails>(batchSize);
        //        int processedCount = 0;

        //        foreach (var line in lines)
        //        {
        //            batch.Add(line);

        //            if (batch.Count >= batchSize)
        //            {
        //                await InsertLinesBatch(batch, connection, transaction);
        //                processedCount += batch.Count;
        //                Console.WriteLine($"Processed {processedCount} Line records");
        //                batch.Clear();
        //            }
        //        }

        //        // Process remaining records
        //        if (batch.Count > 0)
        //        {
        //            await InsertLinesBatch(batch, connection, transaction);
        //            processedCount += batch.Count;
        //            Console.WriteLine($"Processed {processedCount} Line records (final batch)");
        //        }

        //        await transaction.CommitAsync();
        //    }
        //    catch
        //    {
        //        await transaction.RollbackAsync();
        //        throw;
        //    }
        //}

        //private async Task InsertLinesBatch(List<LineDetails> batch, OracleConnection connection, OracleTransaction transaction)
        //{
        //    var insertQuery = @"
        //INSERT INTO datausr.eKyc_LINE_details 
        //(ID, UIDS, KITCODE, LINETYPE, MARKETTYPE, MSISDN, PASSPORTBARCODE, REFERENCENUMBER, 
        // REQUIREREFERENCENUMBER, SIMCARD, SIMCARDTYPE, CREATIONTIME, MODIFICATIONTIME, 
        // DELETETIME, DELETED, REFERENCEUID, FLOW, NATIONALID)
        //VALUES 
        //(SEQ_EKYC_GLOBAL_ID.NEXTVAL, :p_uid, :p_kitcode, :p_linetype, :p_markettype, :p_msisdn, :p_passportbarcode, :p_referencenumber,
        // :p_requirereferencenumber, :p_simcard, :p_simcardtype, :p_creationtime, :p_modificationtime,
        // :p_deletetime, :p_deleted, :p_referenceuid, :p_flow, :p_nationalid)";

        //    using var insertCommand = new OracleCommand(insertQuery, connection);
        //    insertCommand.Transaction = transaction;
        //    insertCommand.BindByName = true;

        //    // Define parameters once for reuse
        //    insertCommand.Parameters.Add(":p_uid", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_kitcode", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_linetype", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_markettype", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_msisdn", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_passportbarcode", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_referencenumber", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_requirereferencenumber", OracleDbType.Char, 1);
        //    insertCommand.Parameters.Add(":p_simcard", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_simcardtype", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_creationtime", OracleDbType.TimeStamp);
        //    insertCommand.Parameters.Add(":p_modificationtime", OracleDbType.TimeStamp);
        //    insertCommand.Parameters.Add(":p_deletetime", OracleDbType.TimeStamp);
        //    insertCommand.Parameters.Add(":p_deleted", OracleDbType.Char, 1);
        //    insertCommand.Parameters.Add(":p_referenceuid", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_flow", OracleDbType.Varchar2);
        //    insertCommand.Parameters.Add(":p_nationalid", OracleDbType.Varchar2);

        //    foreach (var line in batch)
        //    {
        //        // Set parameter values for each record
        //        insertCommand.Parameters[":p_uid"].Value = (object?)line.UID ?? DBNull.Value;
        //        insertCommand.Parameters[":p_kitcode"].Value = (object?)line.KITCODE ?? DBNull.Value;
        //        insertCommand.Parameters[":p_linetype"].Value = (object?)line.LINETYPE ?? DBNull.Value;
        //        insertCommand.Parameters[":p_markettype"].Value = (object?)line.MARKETTYPE ?? DBNull.Value;
        //        insertCommand.Parameters[":p_msisdn"].Value = (object?)line.MSISDN ?? DBNull.Value;
        //        insertCommand.Parameters[":p_passportbarcode"].Value = (object?)line.PASSPORTBARCODE ?? DBNull.Value;
        //        insertCommand.Parameters[":p_referencenumber"].Value = (object?)line.REFERENCENUMBER ?? DBNull.Value;
        //        insertCommand.Parameters[":p_requirereferencenumber"].Value = (object?)line.REQUIREREFERENCENUMBER ?? DBNull.Value;
        //        insertCommand.Parameters[":p_simcard"].Value = (object?)line.SIMCARD ?? DBNull.Value;
        //        insertCommand.Parameters[":p_simcardtype"].Value = (object?)line.SIMCARDTYPE ?? DBNull.Value;
        //        insertCommand.Parameters[":p_creationtime"].Value = line.CREATIONTIME;
        //        insertCommand.Parameters[":p_modificationtime"].Value = (object?)line.MODIFICATIONTIME ?? DBNull.Value;
        //        insertCommand.Parameters[":p_deletetime"].Value = (object?)line.DELETETIME ?? DBNull.Value;
        //        insertCommand.Parameters[":p_deleted"].Value = (object?)line.DELETED ?? DBNull.Value;
        //        insertCommand.Parameters[":p_referenceuid"].Value = (object?)line.REFERENCEUID ?? DBNull.Value;
        //        insertCommand.Parameters[":p_flow"].Value = (object?)line.FLOW ?? DBNull.Value;
        //        insertCommand.Parameters[":p_nationalid"].Value = (object?)line.NATIONALID ?? DBNull.Value;

        //        await insertCommand.ExecuteNonQueryAsync();
        //    }
        //}



    }


}

