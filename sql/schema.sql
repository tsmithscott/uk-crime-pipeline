-- Star schema for uk-crime-pipeline (Azure SQL Database)
-- Run once in the portal Query editor. Dimensions first, because the fact table references them.

CREATE TABLE dbo.dim_category (
    category_key   INT           NOT NULL PRIMARY KEY,
    category       NVARCHAR(100) NOT NULL,   -- API code, e.g. 'anti-social-behaviour'
    category_name  NVARCHAR(100) NOT NULL    -- display name, e.g. 'Anti Social Behaviour'
);

CREATE TABLE dbo.dim_outcome (
    outcome_key    INT           NOT NULL PRIMARY KEY,
    outcome        NVARCHAR(200) NOT NULL
);

CREATE TABLE dbo.dim_month (
    month_key      INT           NOT NULL PRIMARY KEY,   -- yyyymm, e.g. 202610
    month_start    DATE          NOT NULL,
    [year]         INT           NOT NULL,
    month_name     NVARCHAR(20)  NOT NULL
);

CREATE TABLE dbo.dim_location (
    location_key   BIGINT        NOT NULL PRIMARY KEY,   -- data.police.uk street id
    street_name    NVARCHAR(200) NOT NULL,
    city           NVARCHAR(50)  NOT NULL,
    lat            FLOAT         NOT NULL,
    lng            FLOAT         NOT NULL
);

CREATE TABLE dbo.fact_crime (
    crime_id       BIGINT        NOT NULL PRIMARY KEY,
    persistent_id  CHAR(64)      NULL,                   -- null for anti-social behaviour
    month_key      INT           NOT NULL REFERENCES dbo.dim_month(month_key),
    category_key   INT           NOT NULL REFERENCES dbo.dim_category(category_key),
    location_key   BIGINT        NOT NULL REFERENCES dbo.dim_location(location_key),
    outcome_key    INT           NOT NULL REFERENCES dbo.dim_outcome(outcome_key),
    lat            FLOAT         NOT NULL,
    lng            FLOAT         NOT NULL
);

-- Indexes on the foreign keys most reports filter or group by
CREATE INDEX IX_fact_month    ON dbo.fact_crime(month_key);
CREATE INDEX IX_fact_category ON dbo.fact_crime(category_key);
CREATE INDEX IX_fact_location ON dbo.fact_crime(location_key);

-- Let Data Factory's managed identity load data (no passwords)
CREATE USER [adf-gmcrime-16424] FROM EXTERNAL PROVIDER;
ALTER ROLE db_datareader ADD MEMBER [adf-gmcrime-16424];
ALTER ROLE db_datawriter ADD MEMBER [adf-gmcrime-16424];
