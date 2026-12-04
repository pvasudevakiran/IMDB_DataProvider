/*
  One-time bootstrap for the IMDb Data Provider on SQL Server (run as sa / sysadmin).

  Creates the IMDB database and the imdb_app login the API uses. Tables are NOT created
  here: the ingest job (python -m imdb_service.ingest) creates and (re)loads them, so an
  empty IMDB database is all the app needs.

  Run with sqlcmd, passing the app password as a variable:
    sqlcmd -S <host>,1433 -U sa -C -i sql/00_create_database.sql -v IMDB_APP_PASSWORD="<strong password>"

  Safe to re-run: every step is guarded; re-running resets the imdb_app password.
*/
SET NOCOUNT ON;

IF DB_ID(N'IMDB') IS NULL
BEGIN
    PRINT 'Creating database IMDB';
    CREATE DATABASE [IMDB];
END
GO

-- Bulk-loaded nightly and fully reproducible from the IMDb TSVs: no point logging it fully.
ALTER DATABASE [IMDB] SET RECOVERY SIMPLE;
ALTER DATABASE [IMDB] SET AUTO_UPDATE_STATISTICS_ASYNC ON;
-- Express creates databases with AUTO_CLOSE ON: every idle period would close the database
-- and the next API request would pay to reopen it and lose its cached pages.
ALTER DATABASE [IMDB] SET AUTO_CLOSE OFF;
GO

-- Larger growth increments than the defaults: a full load writes ~10+ GB.
USE [IMDB];
DECLARE @data sysname = (SELECT name FROM sys.database_files WHERE type_desc = 'ROWS');
DECLARE @log  sysname = (SELECT name FROM sys.database_files WHERE type_desc = 'LOG');
DECLARE @sql nvarchar(max) =
    N'ALTER DATABASE [IMDB] MODIFY FILE (NAME = ' + QUOTENAME(@data) + N', FILEGROWTH = 1024MB);' +
    N'ALTER DATABASE [IMDB] MODIFY FILE (NAME = ' + QUOTENAME(@log)  + N', FILEGROWTH = 512MB);';
EXEC (@sql);
GO

USE [master];
IF SUSER_ID(N'imdb_app') IS NULL
    CREATE LOGIN [imdb_app] WITH PASSWORD = N'$(IMDB_APP_PASSWORD)', DEFAULT_DATABASE = [IMDB], CHECK_POLICY = ON, CHECK_EXPIRATION = OFF;
ELSE
    ALTER LOGIN [imdb_app] WITH PASSWORD = N'$(IMDB_APP_PASSWORD)';
GO

USE [IMDB];
IF USER_ID(N'imdb_app') IS NULL
    CREATE USER [imdb_app] FOR LOGIN [imdb_app];
-- db_owner: ingest creates/drops tables and transfers them between schemas.
IF IS_ROLEMEMBER(N'db_owner', N'imdb_app') = 0
    ALTER ROLE [db_owner] ADD MEMBER [imdb_app];
GO

PRINT 'IMDB database and imdb_app login ready';
GO
