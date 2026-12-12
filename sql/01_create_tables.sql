-- 1. Main Gold Expected Output Table (Exact 5 Case Study Columns)
IF OBJECT_ID('dbo.InventoryReplenishment', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.InventoryReplenishment (
        product_id       VARCHAR(50)  NOT NULL,
        warehouse        VARCHAR(50)  NOT NULL,
        available_stock  INT          NOT NULL,
        reorder_level    INT          NOT NULL,
        reorder_quantity INT          NOT NULL,
        updated_at       DATETIME2    NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT PK_InventoryReplenishment PRIMARY KEY (product_id, warehouse)
    );
END;
GO
 
-- 2. Staging Table for Idempotent ADF Copy -> SQL MERGE
IF OBJECT_ID('dbo.Stg_InventoryReplenishment', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.Stg_InventoryReplenishment (
        product_id       VARCHAR(50)  NOT NULL,
        warehouse        VARCHAR(50)  NOT NULL,
        available_stock  INT          NOT NULL,
        reorder_level    INT          NOT NULL,
        reorder_quantity INT          NOT NULL
    );
END;
GO
 
-- 3. Quarantine / Rejects Table
IF OBJECT_ID('dbo.InventoryRejects', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.InventoryRejects (
        reject_id       INT IDENTITY(1,1) PRIMARY KEY,
        run_date        VARCHAR(20)   NULL,
        source_dataset  VARCHAR(50)   NULL,
        product_id      VARCHAR(50)   NULL,
        warehouse       VARCHAR(50)   NULL,
        available_stock INT           NULL,
        reject_reason   VARCHAR(100)  NOT NULL,
        raw_payload     NVARCHAR(MAX) NULL,
        rejected_at     DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME()
    );
END;
GO
 
-- 4. Pipeline Audit & Observability Log Table
IF OBJECT_ID('dbo.PipelineAuditLog', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.PipelineAuditLog (
        audit_id          INT IDENTITY(1,1) PRIMARY KEY,
        pipeline_name     VARCHAR(100)  NOT NULL,
        pipeline_run_id   VARCHAR(100)  NOT NULL,
        run_date          VARCHAR(20)   NOT NULL,
        status            VARCHAR(20)   NOT NULL,
        records_processed INT           NOT NULL DEFAULT 0,
        records_valid     INT           NOT NULL DEFAULT 0,
        records_rejected  INT           NOT NULL DEFAULT 0,
        error_message     NVARCHAR(MAX) NULL,
        logged_at         DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME()
    );
END;
GO
 
-- 5. Idempotent MERGE Stored Procedure (Prevents Duplicates on Rerun)
CREATE OR ALTER PROCEDURE dbo.sp_MergeInventoryReplenishment
AS
BEGIN
    SET NOCOUNT ON;
    MERGE dbo.InventoryReplenishment AS target
    USING (
        SELECT DISTINCT product_id, warehouse, available_stock, reorder_level, reorder_quantity
        FROM dbo.Stg_InventoryReplenishment
    ) AS src
    ON target.product_id = src.product_id AND target.warehouse = src.warehouse
    WHEN MATCHED THEN
        UPDATE SET
            target.available_stock  = src.available_stock,
            target.reorder_level    = src.reorder_level,
            target.reorder_quantity = src.reorder_quantity,
            target.updated_at       = SYSUTCDATETIME()
    WHEN NOT MATCHED THEN
        INSERT (product_id, warehouse, available_stock, reorder_level, reorder_quantity)
        VALUES (src.product_id, src.warehouse, src.available_stock, src.reorder_level, src.reorder_quantity);
 
    TRUNCATE TABLE dbo.Stg_InventoryReplenishment;
END;
GO
 
-- 6. Audit Logging Stored Procedure for ADF Success & Failure Branches
CREATE OR ALTER PROCEDURE dbo.sp_LogPipelineAudit
    @pipeline_name     VARCHAR(100),
    @pipeline_run_id   VARCHAR(100),
    @run_date          VARCHAR(20),
    @status            VARCHAR(20),
    @records_processed INT,
    @records_valid     INT,
    @records_rejected  INT,
    @error_message     NVARCHAR(MAX)
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.PipelineAuditLog (
        pipeline_name, pipeline_run_id, run_date, status,
        records_processed, records_valid, records_rejected, error_message
    )
    VALUES (
        @pipeline_name, @pipeline_run_id, @run_date, @status,
        @records_processed, @records_valid, @records_rejected, @error_message
    );
END;
GO
