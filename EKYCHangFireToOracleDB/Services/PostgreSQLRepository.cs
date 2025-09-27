using EKYCHangFireToOracleDB.Models;
using Npgsql;
using System.Data;

namespace EKYCHangFireToOracleDB.Services
{
    public interface IPostgreSQLRepository
    {
        Task<List<SessionStepDetails>> GetSessionStepsFromLastThreeMonthsAsync(DateTime fromDate);
        Task<List<Session>> GetSessionsFromLastThreeMonthsAsync(DateTime fromDate);
        Task<List<LineDetails>> GetLinesFromLastThreeMonthsAsync(DateTime fromDate);
        Task<List<OcrData>> GetOcrDataBySessionIdsAsync(List<int> sessionIds);
        Task<List<SessionStepDetails>> GetSessionStepsFromLastThreeMonthsBatchAsync(DateTime fromDate, int batchSize = 1000);
        Task<List<Session>> GetSessionsFromLastThreeMonthsBatchAsync(DateTime fromDate, int batchSize = 1000);
        Task<List<LineDetails>> GetLinesFromLastThreeMonthsBatchAsync(DateTime fromDate, int batchSize = 1000);
        IAsyncEnumerable<List<SessionStepDetails>> GetSessionStepsStreamingAsync(DateTime fromDate, int batchSize = 10000);
        IAsyncEnumerable<List<Session>> GetSessionsStreamingAsync(DateTime fromDate, int batchSize = 10000);
        IAsyncEnumerable<List<LineDetails>> GetLinesStreamingAsync(DateTime fromDate, int batchSize = 10000);
        IAsyncEnumerable<List<OcrData>> GetOcrDataStreamingAsync(DateTime fromDate, int batchSize = 2000);


    }
    public class PostgreSQLRepository : IPostgreSQLRepository
    {
        private readonly string _connectionString;

        public PostgreSQLRepository(IConfiguration configuration)
        {
            _connectionString = configuration.GetConnectionString("PostgreSQL");
        }

        public async Task<List<SessionStepDetails>> GetSessionStepsFromLastThreeMonthsAsync(DateTime fromDate)
        {
            var sessionSteps = new List<SessionStepDetails>();

            const string query = @"
                SELECT id, uuid, uid, index as idx, ""workflowType"" as workflowtype, 
                       route, title, description, icon, resume, completed, disabled, 
                       review, skip, active, ""sessionWorkflowId"" as sessionworkflowid,
                       ""creationTime"" as creationtime, ""modificationTime"" as modificationtime,
                       ""deleteTime"" as deletetime, deleted, ""completedTime"" as completedtime
                FROM zain.""SessionStep""
                WHERE ""creationTime"" >= @fromDate AND deleted = false";

            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            using var command = new NpgsqlCommand(query, connection);
            command.Parameters.AddWithValue("@fromDate", fromDate);

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                sessionSteps.Add(new SessionStepDetails
                {
                    ID = reader.GetInt32("id"),
                    UUID = reader.GetString("uuid"),
                    UID = reader.GetString("uid"),
                    IDX = reader.GetInt32("idx"),
                    WORKFLOWTYPE = reader.IsDBNull("workflowtype") ? null : reader.GetString("workflowtype"),
                    ROUTE = reader.GetString("route"),
                    TITLE = reader.GetString("title"),
                    DESCRIPTION = reader.IsDBNull("description") ? null : reader.GetString("description"),
                    ICON = reader.GetString("icon"),
                    RESUME = reader.IsDBNull("resume") ? null : (reader.GetBoolean("resume") ? "Y" : "N"),
                    COMPLETED = reader.GetBoolean("completed") ? "Y" : "N",
                    DISABLED = reader.GetBoolean("disabled") ? "Y" : "N",
                    REVIEW = reader.GetBoolean("review") ? "Y" : "N",
                    SKIP = reader.GetBoolean("skip") ? "Y" : "N",
                    ACTIVE = reader.GetBoolean("active") ? "Y" : "N",
                    SESSIONWORKFLOWID = reader.GetInt32("sessionworkflowid"),
                    CREATIONTIME = reader.GetDateTime("creationtime"),
                    MODIFICATIONTIME = reader.IsDBNull("modificationtime") ? null : reader.GetDateTime("modificationtime"),
                    DELETETIME = reader.IsDBNull("deletetime") ? null : reader.GetDateTime("deletetime"),
                    DELETED = reader.GetBoolean("deleted") ? "Y" : "N",
                    COMPLETEDTIME = reader.IsDBNull("completedtime") ? null : reader.GetDateTime("completedtime")
                });
            }

            return sessionSteps;
        }

        public async Task<List<Session>> GetSessionsFromLastThreeMonthsAsync(DateTime fromDate)
        {
            var sessions = new List<Session>();

            const string query = @"
                SELECT id, uid, status, ""emailConfirmed"" as emailconfirmed, 
                       ""phoneConfirmed"" as phoneconfirmed, ""policyAccepted"" as policyaccepted,
                       ""otpPhone"" as otpphone, ""otpEmail"" as otpemail,
                       ""faceMatchThreshold"" as facematchthreshold, ""livenessThreshold"" as livenessthreshold,
                       ""tokenId"" as tokenid, ""documentAccepted"" as documentaccepted,
                       ""livenessAccepted"" as livenessaccepted, ""ocrDataAccepted"" as ocrdataaccepted,
                       ""socketId"" as socketid, ""creationTime"" as creationtime,
                       ""modificationTime"" as modificationtime, ""dossierShareUid"" as dossiershareuid,
                       ""deleteTime"" as deletetime, deleted, ""archiveAttempts"" as archiveattempts,
                       ""identificationAttempts"" as identificationattempts, ""checkArchiveAttempts"" as checkarchiveattempts,
                       tsa, ""tsaTime"" as tsatime, ""ocrAttempts"" as ocrattempts,
                       locked, ""lockedBy"" as lockedby, ""lockedOn"" as lockedon,
                       ""archivedAttemptTime"" as archivedattempttime, ""sentToArchiveAttemptTime"" as senttoarchiveattempttime
                FROM zain.""Session""
                WHERE ""creationTime"" >= @fromDate AND deleted = false";

            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            using var command = new NpgsqlCommand(query, connection);
            command.Parameters.AddWithValue("@fromDate", fromDate);

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                sessions.Add(new Session
                {
                    ID = reader.GetInt32("id"),
                    UID = reader.GetString("uid"),
                    STATUS = reader.IsDBNull("status") ? "created" : reader.GetString("status"),
                    EMAILCONFIRMED = reader.GetBoolean("emailconfirmed") ? "Y" : "N",
                    PHONECONFIRMED = reader.GetBoolean("phoneconfirmed") ? "Y" : "N",
                    POLICYACCEPTED = reader.GetBoolean("policyaccepted") ? "Y" : "N",
                    OTPPHONE = reader.IsDBNull("otpphone") ? null : reader.GetString("otpphone"),
                    OTPEMAIL = reader.IsDBNull("otpemail") ? null : reader.GetString("otpemail"),
                    FACEMATCHTHRESHOLD = reader.IsDBNull("facematchthreshold") ? null : reader.GetString("facematchthreshold"),
                    LIVENESSTHRESHOLD = reader.IsDBNull("livenessthreshold") ? null : reader.GetString("livenessthreshold"),
                    TOKENID = reader.GetInt32("tokenid"),
                    DOCUMENTACCEPTED = reader.GetBoolean("documentaccepted") ? "Y" : "N",
                    LIVENESSACCEPTED = reader.GetBoolean("livenessaccepted") ? "Y" : "N",
                    OCRDATAACCEPTED = reader.GetBoolean("ocrdataaccepted") ? "Y" : "N",
                    SOCKETID = reader.IsDBNull("socketid") ? null : reader.GetString("socketid"),
                    CREATIONTIME = reader.GetDateTime("creationtime"),
                    MODIFICATIONTIME = reader.IsDBNull("modificationtime") ? null : reader.GetDateTime("modificationtime"),
                    DOSSIERSHAREUID = reader.IsDBNull("dossiershareuid") ? null : reader.GetString("dossiershareuid"),
                    DELETETIME = reader.IsDBNull("deletetime") ? null : reader.GetDateTime("deletetime"),
                    DELETED = reader.GetBoolean("deleted") ? "Y" : "N",
                    ARCHIVEATTEMPTS = reader.IsDBNull("archiveattempts") ? 0 : reader.GetInt32("archiveattempts"),
                    IDENTIFICATIONATTEMPTS = reader.IsDBNull("identificationattempts") ? 0 : reader.GetInt32("identificationattempts"),
                    CHECKARCHIVEATTEMPTS = reader.IsDBNull("checkarchiveattempts") ? 0 : reader.GetInt32("checkarchiveattempts"),
                    TSA = reader.GetBoolean("tsa") ? "Y" : "N",
                    TSATIME = reader.IsDBNull("tsatime") ? null : reader.GetDateTime("tsatime"),
                    OCRATTEMPTS = reader.IsDBNull("ocrattempts") ? 0 : reader.GetInt32("ocrattempts"),
                    LOCKED = reader.GetBoolean("locked") ? "Y" : "N",
                    LOCKEDBY = reader.IsDBNull("lockedby") ? null : reader.GetString("lockedby"),
                    LOCKEDON = reader.IsDBNull("lockedon") ? null : reader.GetDateTime("lockedon"),
                    ARCHIVEDATTEMPTTIME = reader.IsDBNull("archivedattempttime") ? null : reader.GetDateTime("archivedattempttime"),
                    SENTTOARCHIVEATTEMPTTIME = reader.IsDBNull("senttoarchiveattempttime") ? null : reader.GetDateTime("senttoarchiveattempttime")
                });
            }

            return sessions;
        }

        public async Task<List<LineDetails>> GetLinesFromLastThreeMonthsAsync(DateTime fromDate)
        {
            var lines = new List<LineDetails>();

            const string query = @"
                SELECT id, uid, kitcode, ""lineType"" as linetype, ""marketType"" as markettype,
                       msisdn, ""passportBarcode"" as passportbarcode, ""referenceNumber"" as referencenumber,
                       ""requireReferenceNumber"" as requirereferencenumber, ""simCard"" as simcard,
                       ""simCardType"" as simcardtype, ""creationTime"" as creationtime,
                       ""modificationTime"" as modificationtime, ""deleteTime"" as deletetime,
                       deleted, ""referenceUid"" as referenceuid, flow, ""nationalId"" as nationalid
                FROM ""zain-custom"".""Line""
                WHERE ""creationTime"" >= @fromDate AND deleted = false";

            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            using var command = new NpgsqlCommand(query, connection);
            command.Parameters.AddWithValue("@fromDate", fromDate);

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                lines.Add(new LineDetails
                {
                    ID = reader.GetInt32("id"),
                    UID = reader.GetString("uid"),
                    KITCODE = reader.IsDBNull("kitcode") ? null : reader.GetString("kitcode"),
                    LINETYPE = reader.IsDBNull("linetype") ? null : reader.GetString("linetype"),
                    MARKETTYPE = reader.IsDBNull("markettype") ? null : reader.GetString("markettype"),
                    MSISDN = reader.IsDBNull("msisdn") ? null : reader.GetString("msisdn"),
                    PASSPORTBARCODE = reader.IsDBNull("passportbarcode") ? null : reader.GetString("passportbarcode"),
                    REFERENCENUMBER = reader.IsDBNull("referencenumber") ? null : reader.GetString("referencenumber"),
                    REQUIREREFERENCENUMBER = reader.IsDBNull("requirereferencenumber") ? null : (reader.GetBoolean("requirereferencenumber") ? "Y" : "N"),
                    SIMCARD = reader.IsDBNull("simcard") ? null : reader.GetString("simcard"),
                    SIMCARDTYPE = reader.IsDBNull("simcardtype") ? null : reader.GetString("simcardtype"),
                    CREATIONTIME = reader.GetDateTime("creationtime"),
                    MODIFICATIONTIME = reader.IsDBNull("modificationtime") ? null : reader.GetDateTime("modificationtime"),
                    DELETETIME = reader.IsDBNull("deletetime") ? null : reader.GetDateTime("deletetime"),
                    DELETED = reader.GetBoolean("deleted") ? "Y" : "N",
                    REFERENCEUID = reader.IsDBNull("referenceuid") ? null : reader.GetString("referenceuid"),
                    FLOW = reader.IsDBNull("flow") ? "NORMAL" : reader.GetString("flow"),
                    NATIONALID = reader.IsDBNull("nationalid") ? null : reader.GetString("nationalid")
                });
            }

            return lines;
        }

        public async Task<List<OcrData>> GetOcrDataBySessionIdsAsync(List<int> sessionIds)
        {
            var ocrDataList = new List<OcrData>();

            if (!sessionIds.Any()) return ocrDataList;

            var query = @"
                SELECT s.id as sessionid, s.""ocrData"" as ocr_json, s.""adaptedOcrData"" as adapted_ocr_json,
                       s.""faceTemplates"" as face_templates, s.""livenessOutput"" as liveness_output,
                       s.""rejectMotivation"" as reject_motivation
                FROM zain.""Session"" s
                WHERE s.id = ANY(@sessionIds)";

            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            using var command = new NpgsqlCommand(query, connection);
            command.Parameters.AddWithValue("@sessionIds", sessionIds.ToArray());

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                ocrDataList.Add(new OcrData
                {
                    SESSIONID = reader.GetInt32("sessionid"),
                    OCR_JSON = reader.IsDBNull("ocr_json") ? null : reader.GetString("ocr_json"),
                    ADAPTED_OCR_JSON = reader.IsDBNull("adapted_ocr_json") ? null : reader.GetString("adapted_ocr_json"),
                    FACE_TEMPLATES = reader.IsDBNull("face_templates") ? null : reader.GetString("face_templates"),
                    LIVENESS_OUTPUT = reader.IsDBNull("liveness_output") ? null : reader.GetString("liveness_output"),
                    REJECT_MOTIVATION = reader.IsDBNull("reject_motivation") ? null : reader.GetString("reject_motivation")
                });
            }

            return ocrDataList;
        }

        #region Batch Methods Implementation

        public async Task<List<SessionStepDetails>> GetSessionStepsFromLastThreeMonthsBatchAsync(DateTime fromDate, int batchSize = 1000)
        {
            var allSessionSteps = new List<SessionStepDetails>();

            const string query = @"
                SELECT id, uuid, uid, index as idx, ""workflowType"" as workflowtype, 
                       route, title, description, icon, resume, completed, disabled, 
                       review, skip, active, ""sessionWorkflowId"" as sessionworkflowid,
                       ""creationTime"" as creationtime, ""modificationTime"" as modificationtime,
                       ""deleteTime"" as deletetime, deleted, ""completedTime"" as completedtime
                FROM zain.""SessionStep""
                WHERE ""creationTime"" >= @fromDate AND deleted = false
                ORDER BY id
                LIMIT @batchSize OFFSET @offset";

            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            int offset = 0;
            bool hasMoreData = true;

            while (hasMoreData)
            {
                var batch = new List<SessionStepDetails>();

                using var command = new NpgsqlCommand(query, connection);
                command.Parameters.AddWithValue("@fromDate", fromDate);
                command.Parameters.AddWithValue("@batchSize", batchSize);
                command.Parameters.AddWithValue("@offset", offset);

                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    batch.Add(MapSessionStepDetails(reader));
                }

                if (batch.Count > 0)
                {
                    allSessionSteps.AddRange(batch);
                    offset += batchSize;
                    hasMoreData = batch.Count == batchSize;
                }
                else
                {
                    hasMoreData = false;
                }
            }

            return allSessionSteps;
        }
        public async Task<List<Session>> GetSessionsFromLastThreeMonthsBatchAsync(DateTime fromDate, int batchSize = 1000)
        {
            var allSessions = new List<Session>();

            const string query = @"
                SELECT id, uid, status, ""emailConfirmed"" as emailconfirmed, 
                       ""phoneConfirmed"" as phoneconfirmed, ""policyAccepted"" as policyaccepted,
                       ""otpPhone"" as otpphone, ""otpEmail"" as otpemail,
                       ""faceMatchThreshold"" as facematchthreshold, ""livenessThreshold"" as livenessthreshold,
                       ""tokenId"" as tokenid, ""documentAccepted"" as documentaccepted,
                       ""livenessAccepted"" as livenessaccepted, ""ocrDataAccepted"" as ocrdataaccepted,
                       ""socketId"" as socketid, ""creationTime"" as creationtime,
                       ""modificationTime"" as modificationtime, ""dossierShareUid"" as dossiershareuid,
                       ""deleteTime"" as deletetime, deleted, ""archiveAttempts"" as archiveattempts,
                       ""identificationAttempts"" as identificationattempts, ""checkArchiveAttempts"" as checkarchiveattempts,
                       tsa, ""tsaTime"" as tsatime, ""ocrAttempts"" as ocrattempts,
                       locked, ""lockedBy"" as lockedby, ""lockedOn"" as lockedon,
                       ""archivedAttemptTime"" as archivedattempttime, ""sentToArchiveAttemptTime"" as senttoarchiveattempttime
                FROM zain.""Session""
                WHERE ""creationTime"" >= @fromDate AND deleted = false
                ORDER BY id
                LIMIT @batchSize OFFSET @offset";

            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            int offset = 0;
            bool hasMoreData = true;

            while (hasMoreData)
            {
                var batch = new List<Session>();

                using var command = new NpgsqlCommand(query, connection);
                command.Parameters.AddWithValue("@fromDate", fromDate);
                command.Parameters.AddWithValue("@batchSize", batchSize);
                command.Parameters.AddWithValue("@offset", offset);

                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    batch.Add(MapSession(reader));
                }

                if (batch.Count > 0)
                {
                    allSessions.AddRange(batch);
                    offset += batchSize;
                    hasMoreData = batch.Count == batchSize;
                }
                else
                {
                    hasMoreData = false;
                }
            }

            return allSessions;
        }
        public async Task<List<LineDetails>> GetLinesFromLastThreeMonthsBatchAsync(DateTime fromDate, int batchSize = 1000)
        {
            var allLines = new List<LineDetails>();

            const string query = @"
                SELECT id, uid, kitcode, ""lineType"" as linetype, ""marketType"" as markettype,
                       msisdn, ""passportBarcode"" as passportbarcode, ""referenceNumber"" as referencenumber,
                       ""requireReferenceNumber"" as requirereferencenumber, ""simCard"" as simcard,
                       ""simCardType"" as simcardtype, ""creationTime"" as creationtime,
                       ""modificationTime"" as modificationtime, ""deleteTime"" as deletetime,
                       deleted, ""referenceUid"" as referenceuid, flow, ""nationalId"" as nationalid
                FROM ""zain-custom"".""Line""
                WHERE ""creationTime"" >= @fromDate AND deleted = false
                ORDER BY id
                LIMIT @batchSize OFFSET @offset";

            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            int offset = 0;
            bool hasMoreData = true;

            while (hasMoreData)
            {
                var batch = new List<LineDetails>();

                using var command = new NpgsqlCommand(query, connection);
                command.Parameters.AddWithValue("@fromDate", fromDate);
                command.Parameters.AddWithValue("@batchSize", batchSize);
                command.Parameters.AddWithValue("@offset", offset);

                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    batch.Add(MapLineDetails(reader));
                }

                if (batch.Count > 0)
                {
                    allLines.AddRange(batch);
                    offset += batchSize;
                    hasMoreData = batch.Count == batchSize;
                }
                else
                {
                    hasMoreData = false;
                }
            }

            return allLines;
        }

        #endregion

        #region Mapping Methods

        private SessionStepDetails MapSessionStepDetails(NpgsqlDataReader reader)
        {
            return new SessionStepDetails
            {
                ID = reader.GetInt32("id"),
                UUID = reader.GetString("uuid"),
                UID = reader.GetString("uid"),
                IDX = reader.GetInt32("idx"),
                WORKFLOWTYPE = reader.IsDBNull("workflowtype") ? null : reader.GetString("workflowtype"),
                ROUTE = reader.GetString("route"),
                TITLE = reader.GetString("title"),
                DESCRIPTION = reader.IsDBNull("description") ? null : reader.GetString("description"),
                ICON = reader.GetString("icon"),
                RESUME = reader.IsDBNull("resume") ? null : (reader.GetBoolean("resume") ? "Y" : "N"),
                COMPLETED = reader.GetBoolean("completed") ? "Y" : "N",
                DISABLED = reader.GetBoolean("disabled") ? "Y" : "N",
                REVIEW = reader.GetBoolean("review") ? "Y" : "N",
                SKIP = reader.GetBoolean("skip") ? "Y" : "N",
                ACTIVE = reader.GetBoolean("active") ? "Y" : "N",
                SESSIONWORKFLOWID = reader.GetInt32("sessionworkflowid"),
                CREATIONTIME = reader.GetDateTime("creationtime"),
                MODIFICATIONTIME = reader.IsDBNull("modificationtime") ? null : reader.GetDateTime("modificationtime"),
                DELETETIME = reader.IsDBNull("deletetime") ? null : reader.GetDateTime("deletetime"),
                DELETED = reader.GetBoolean("deleted") ? "Y" : "N",
                COMPLETEDTIME = reader.IsDBNull("completedtime") ? null : reader.GetDateTime("completedtime")
            };
        }

        private Session MapSession(NpgsqlDataReader reader)
        {
            return new Session
            {
                ID = reader.GetInt32("id"),
                UID = reader.GetString("uid"),
                STATUS = reader.IsDBNull("status") ? "created" : reader.GetString("status"),
                EMAILCONFIRMED = reader.GetBoolean("emailconfirmed") ? "Y" : "N",
                PHONECONFIRMED = reader.GetBoolean("phoneconfirmed") ? "Y" : "N",
                POLICYACCEPTED = reader.GetBoolean("policyaccepted") ? "Y" : "N",
                OTPPHONE = reader.IsDBNull("otpphone") ? null : reader.GetString("otpphone"),
                OTPEMAIL = reader.IsDBNull("otpemail") ? null : reader.GetString("otpemail"),
                FACEMATCHTHRESHOLD = reader.IsDBNull("facematchthreshold") ? null : reader.GetString("facematchthreshold"),
                LIVENESSTHRESHOLD = reader.IsDBNull("livenessthreshold") ? null : reader.GetString("livenessthreshold"),
                TOKENID = reader.GetInt32("tokenid"),
                DOCUMENTACCEPTED = reader.GetBoolean("documentaccepted") ? "Y" : "N",
                LIVENESSACCEPTED = reader.GetBoolean("livenessaccepted") ? "Y" : "N",
                OCRDATAACCEPTED = reader.GetBoolean("ocrdataaccepted") ? "Y" : "N",
                SOCKETID = reader.IsDBNull("socketid") ? null : reader.GetString("socketid"),
                CREATIONTIME = reader.GetDateTime("creationtime"),
                MODIFICATIONTIME = reader.IsDBNull("modificationtime") ? null : reader.GetDateTime("modificationtime"),
                DOSSIERSHAREUID = reader.IsDBNull("dossiershareuid") ? null : reader.GetString("dossiershareuid"),
                DELETETIME = reader.IsDBNull("deletetime") ? null : reader.GetDateTime("deletetime"),
                DELETED = reader.GetBoolean("deleted") ? "Y" : "N",
                ARCHIVEATTEMPTS = reader.IsDBNull("archiveattempts") ? 0 : reader.GetInt32("archiveattempts"),
                IDENTIFICATIONATTEMPTS = reader.IsDBNull("identificationattempts") ? 0 : reader.GetInt32("identificationattempts"),
                CHECKARCHIVEATTEMPTS = reader.IsDBNull("checkarchiveattempts") ? 0 : reader.GetInt32("checkarchiveattempts"),
                TSA = reader.GetBoolean("tsa") ? "Y" : "N",
                TSATIME = reader.IsDBNull("tsatime") ? null : reader.GetDateTime("tsatime"),
                OCRATTEMPTS = reader.IsDBNull("ocrattempts") ? 0 : reader.GetInt32("ocrattempts"),
                LOCKED = reader.GetBoolean("locked") ? "Y" : "N",
                LOCKEDBY = reader.IsDBNull("lockedby") ? null : reader.GetString("lockedby"),
                LOCKEDON = reader.IsDBNull("lockedon") ? null : reader.GetDateTime("lockedon"),
                ARCHIVEDATTEMPTTIME = reader.IsDBNull("archivedattempttime") ? null : reader.GetDateTime("archivedattempttime"),
                SENTTOARCHIVEATTEMPTTIME = reader.IsDBNull("senttoarchiveattempttime") ? null : reader.GetDateTime("senttoarchiveattempttime")
            };
        }

        private LineDetails MapLineDetails(NpgsqlDataReader reader)
        {
            return new LineDetails
            {
                ID = reader.GetInt32("id"),
                UID = reader.GetString("uid"),
                KITCODE = reader.IsDBNull("kitcode") ? null : reader.GetString("kitcode"),
                LINETYPE = reader.IsDBNull("linetype") ? null : reader.GetString("linetype"),
                MARKETTYPE = reader.IsDBNull("markettype") ? null : reader.GetString("markettype"),
                MSISDN = reader.IsDBNull("msisdn") ? null : reader.GetString("msisdn"),
                PASSPORTBARCODE = reader.IsDBNull("passportbarcode") ? null : reader.GetString("passportbarcode"),
                REFERENCENUMBER = reader.IsDBNull("referencenumber") ? null : reader.GetString("referencenumber"),
                REQUIREREFERENCENUMBER = reader.IsDBNull("requirereferencenumber") ? null : (reader.GetBoolean("requirereferencenumber") ? "Y" : "N"),
                SIMCARD = reader.IsDBNull("simcard") ? null : reader.GetString("simcard"),
                SIMCARDTYPE = reader.IsDBNull("simcardtype") ? null : reader.GetString("simcardtype"),
                CREATIONTIME = reader.GetDateTime("creationtime"),
                MODIFICATIONTIME = reader.IsDBNull("modificationtime") ? null : reader.GetDateTime("modificationtime"),
                DELETETIME = reader.IsDBNull("deletetime") ? null : reader.GetDateTime("deletetime"),
                DELETED = reader.GetBoolean("deleted") ? "Y" : "N",
                REFERENCEUID = reader.IsDBNull("referenceuid") ? null : reader.GetString("referenceuid"),
                FLOW = reader.IsDBNull("flow") ? "NORMAL" : reader.GetString("flow"),
                NATIONALID = reader.IsDBNull("nationalid") ? null : reader.GetString("nationalid")
            };
        }

        #endregion
        #region PostgreSQL Streaming Methods for High Performance Migration

        // Streaming method for SessionStepDetails - processes in chunks to avoid memory overload
        public async IAsyncEnumerable<List<SessionStepDetails>> GetSessionStepsStreamingAsync(DateTime fromDate, int batchSize = 10000)
        {
            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            const string query = @"
        SELECT id, uuid, uid, index as idx, ""workflowType"" as workflowtype, 
               route, title, description, icon, resume, completed, disabled, 
               review, skip, active, ""sessionWorkflowId"" as sessionworkflowid,
               ""creationTime"" as creationtime, ""modificationTime"" as modificationtime,
               ""deleteTime"" as deletetime, deleted, ""completedTime"" as completedtime
        FROM zain.""SessionStep""
        WHERE ""creationTime"" >= @fromDate AND deleted = false
        ORDER BY id
        LIMIT @batchSize OFFSET @offset";

            int offset = 0;
            int totalReturned = 0;

            while (true)
            {
                var batch = new List<SessionStepDetails>();

                using var command = new NpgsqlCommand(query, connection);
                command.Parameters.AddWithValue("@fromDate", fromDate);
                command.Parameters.AddWithValue("@batchSize", batchSize);
                command.Parameters.AddWithValue("@offset", offset);

                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    batch.Add(MapSessionStepDetails(reader));
                }

                if (batch.Count == 0)
                    break;

                totalReturned += batch.Count;
                Console.WriteLine($"Retrieved {totalReturned:N0} SessionStepDetails from PostgreSQL");

                yield return batch;

                offset += batchSize;

                // If we got less than batch size, we're done
                if (batch.Count < batchSize)
                    break;
            }
        }

        // Streaming method for Sessions
        public async IAsyncEnumerable<List<Session>> GetSessionsStreamingAsync(DateTime fromDate, int batchSize = 10000)
        {
            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            const string query = @"
        SELECT id, uid, status, ""emailConfirmed"" as emailconfirmed, 
               ""phoneConfirmed"" as phoneconfirmed, ""policyAccepted"" as policyaccepted,
               ""otpPhone"" as otpphone, ""otpEmail"" as otpemail,
               ""faceMatchThreshold"" as facematchthreshold, ""livenessThreshold"" as livenessthreshold,
               ""tokenId"" as tokenid, ""documentAccepted"" as documentaccepted,
               ""livenessAccepted"" as livenessaccepted, ""ocrDataAccepted"" as ocrdataaccepted,
               ""socketId"" as socketid, ""creationTime"" as creationtime,
               ""modificationTime"" as modificationtime, ""dossierShareUid"" as dossiershareuid,
               ""deleteTime"" as deletetime, deleted, ""archiveAttempts"" as archiveattempts,
               ""identificationAttempts"" as identificationattempts, ""checkArchiveAttempts"" as checkarchiveattempts,
               tsa, ""tsaTime"" as tsatime, ""ocrAttempts"" as ocrattempts,
               locked, ""lockedBy"" as lockedby, ""lockedOn"" as lockedon,
               ""archivedAttemptTime"" as archivedattempttime, ""sentToArchiveAttemptTime"" as senttoarchiveattempttime
        FROM zain.""Session""
        WHERE ""creationTime"" >= @fromDate AND deleted = false
        ORDER BY id
        LIMIT @batchSize OFFSET @offset";

            int offset = 0;
            int totalReturned = 0;

            while (true)
            {
                var batch = new List<Session>();

                using var command = new NpgsqlCommand(query, connection);
                command.Parameters.AddWithValue("@fromDate", fromDate);
                command.Parameters.AddWithValue("@batchSize", batchSize);
                command.Parameters.AddWithValue("@offset", offset);

                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    batch.Add(MapSession(reader));
                }

                if (batch.Count == 0)
                    break;

                totalReturned += batch.Count;
                Console.WriteLine($"Retrieved {totalReturned:N0} Sessions from PostgreSQL");

                yield return batch;

                offset += batchSize;

                if (batch.Count < batchSize)
                    break;
            }
        }

        // Streaming method for Lines
        public async IAsyncEnumerable<List<LineDetails>> GetLinesStreamingAsync(DateTime fromDate, int batchSize = 10000)
        {
            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            const string query = @"
        SELECT id, uid, kitcode, ""lineType"" as linetype, ""marketType"" as markettype,
               msisdn, ""passportBarcode"" as passportbarcode, ""referenceNumber"" as referencenumber,
               ""requireReferenceNumber"" as requirereferencenumber, ""simCard"" as simcard,
               ""simCardType"" as simcardtype, ""creationTime"" as creationtime,
               ""modificationTime"" as modificationtime, ""deleteTime"" as deletetime,
               deleted, ""referenceUid"" as referenceuid, flow, ""nationalId"" as nationalid
        FROM ""zain-custom"".""Line""
        WHERE ""creationTime"" >= @fromDate AND deleted = false
        ORDER BY id
        LIMIT @batchSize OFFSET @offset";

            int offset = 0;
            int totalReturned = 0;

            while (true)
            {
                var batch = new List<LineDetails>();

                using var command = new NpgsqlCommand(query, connection);
                command.Parameters.AddWithValue("@fromDate", fromDate);
                command.Parameters.AddWithValue("@batchSize", batchSize);
                command.Parameters.AddWithValue("@offset", offset);

                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    batch.Add(MapLineDetails(reader));
                }

                if (batch.Count == 0)
                    break;

                totalReturned += batch.Count;
                Console.WriteLine($"Retrieved {totalReturned:N0} Lines from PostgreSQL");

                yield return batch;

                offset += batchSize;

                if (batch.Count < batchSize)
                    break;
            }
        }

        // OCR Data streaming - smaller batches for memory management
        public async IAsyncEnumerable<List<OcrData>> GetOcrDataStreamingAsync(DateTime fromDate, int batchSize = 2000)
        {
            using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();

            const string query = @"
        SELECT s.id as sessionid, s.""ocrData"" as ocr_json, s.""adaptedOcrData"" as adapted_ocr_json,
               s.""faceTemplates"" as face_templates, s.""livenessOutput"" as liveness_output,
               s.""rejectMotivation"" as reject_motivation
        FROM zain.""Session"" s
        WHERE s.""creationTime"" >= @fromDate AND s.deleted = false
        AND (s.""ocrData"" IS NOT NULL OR s.""adaptedOcrData"" IS NOT NULL 
             OR s.""faceTemplates"" IS NOT NULL OR s.""livenessOutput"" IS NOT NULL
             OR s.""rejectMotivation"" IS NOT NULL)
        ORDER BY s.id
        LIMIT @batchSize OFFSET @offset";

            int offset = 0;
            int totalReturned = 0;

            while (true)
            {
                var batch = new List<OcrData>();

                using var command = new NpgsqlCommand(query, connection);
                command.Parameters.AddWithValue("@fromDate", fromDate);
                command.Parameters.AddWithValue("@batchSize", batchSize);
                command.Parameters.AddWithValue("@offset", offset);

                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    batch.Add(new OcrData
                    {
                        SESSIONID = reader.GetInt32("sessionid"),
                        OCR_JSON = reader.IsDBNull("ocr_json") ? null : reader.GetString("ocr_json"),
                        ADAPTED_OCR_JSON = reader.IsDBNull("adapted_ocr_json") ? null : reader.GetString("adapted_ocr_json"),
                        FACE_TEMPLATES = reader.IsDBNull("face_templates") ? null : reader.GetString("face_templates"),
                        LIVENESS_OUTPUT = reader.IsDBNull("liveness_output") ? null : reader.GetString("liveness_output"),
                        REJECT_MOTIVATION = reader.IsDBNull("reject_motivation") ? null : reader.GetString("reject_motivation")
                    });
                }

                if (batch.Count == 0)
                    break;

                totalReturned += batch.Count;
                Console.WriteLine($"Retrieved {totalReturned:N0} OCR Data records from PostgreSQL");

                yield return batch;

                offset += batchSize;

                if (batch.Count < batchSize)
                    break;
            }
        }



        #endregion

    }
}
