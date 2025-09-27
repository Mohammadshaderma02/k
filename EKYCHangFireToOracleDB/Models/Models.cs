namespace EKYCHangFireToOracleDB.Models
{
    public class SessionStepDetails
    {
        public int ID { get; set; }
        public string UUID { get; set; }
        public string UID { get; set; }
        public int IDX { get; set; }
        public string WORKFLOWTYPE { get; set; }
        public string ROUTE { get; set; }
        public string TITLE { get; set; }
        public string DESCRIPTION { get; set; }
        public string ICON { get; set; }
        public string RESUME { get; set; }
        public string COMPLETED { get; set; } = "N";
        public string DISABLED { get; set; } = "N";
        public string REVIEW { get; set; } = "N";
        public string SKIP { get; set; } = "N";
        public string ACTIVE { get; set; } = "N";
        public int SESSIONWORKFLOWID { get; set; }
        public DateTime CREATIONTIME { get; set; }
        public DateTime? MODIFICATIONTIME { get; set; }
        public DateTime? DELETETIME { get; set; }
        public string DELETED { get; set; } = "N";
        public DateTime? COMPLETEDTIME { get; set; }
    }

    public class Session
    {
        public int ID { get; set; }
        public string UID { get; set; }
        public string STATUS { get; set; } = "created";
        public string EMAILCONFIRMED { get; set; } = "N";
        public string PHONECONFIRMED { get; set; } = "N";
        public string POLICYACCEPTED { get; set; } = "N";
        public string OTPPHONE { get; set; }
        public string OTPEMAIL { get; set; }
        public string FACEMATCHTHRESHOLD { get; set; }
        public string LIVENESSTHRESHOLD { get; set; }
        public int TOKENID { get; set; }
        public string DOCUMENTACCEPTED { get; set; } = "N";
        public string LIVENESSACCEPTED { get; set; } = "N";
        public string OCRDATAACCEPTED { get; set; } = "N";
        public string SOCKETID { get; set; }
        public DateTime CREATIONTIME { get; set; }
        public DateTime? MODIFICATIONTIME { get; set; }
        public string DOSSIERSHAREUID { get; set; }
        public DateTime? DELETETIME { get; set; }
        public string DELETED { get; set; } = "N";
        public int ARCHIVEATTEMPTS { get; set; } = 0;
        public int IDENTIFICATIONATTEMPTS { get; set; } = 0;
        public int CHECKARCHIVEATTEMPTS { get; set; } = 0;
        public string TSA { get; set; } = "N";
        public DateTime? TSATIME { get; set; }
        public int OCRATTEMPTS { get; set; } = 0;
        public string LOCKED { get; set; } = "N";
        public string LOCKEDBY { get; set; }
        public DateTime? LOCKEDON { get; set; }
        public DateTime? ARCHIVEDATTEMPTTIME { get; set; }
        public DateTime? SENTTOARCHIVEATTEMPTTIME { get; set; }
    }

    public class OcrData
    {
        public int ID { get; set; }
        public int SESSIONID { get; set; }
        public string OCR_JSON { get; set; }
        public string ADAPTED_OCR_JSON { get; set; }
        public string FACE_TEMPLATES { get; set; }
        public string LIVENESS_OUTPUT { get; set; }
        public string REJECT_MOTIVATION { get; set; }
    }

    public class LineDetails
    {
        public int ID { get; set; }
        public string UID { get; set; }
        public string KITCODE { get; set; }
        public string LINETYPE { get; set; }
        public string MARKETTYPE { get; set; }
        public string MSISDN { get; set; }
        public string PASSPORTBARCODE { get; set; }
        public string REFERENCENUMBER { get; set; }
        public string REQUIREREFERENCENUMBER { get; set; }
        public string SIMCARD { get; set; }
        public string SIMCARDTYPE { get; set; }
        public DateTime CREATIONTIME { get; set; }
        public DateTime? MODIFICATIONTIME { get; set; }
        public DateTime? DELETETIME { get; set; }
        public string DELETED { get; set; } = "N";
        public string REFERENCEUID { get; set; }
        public string FLOW { get; set; } = "NORMAL";
        public string NATIONALID { get; set; }
    }
}
