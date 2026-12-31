@echo off
REM ============================================================================
REM ETL Pipeline Runner - INVOICE
REM Reads all paths from environment variables / a config file.
REM See config.env.example for the variables to set before running.
REM ============================================================================

REM ============================================================================
REM CONFIGURATION
REM ============================================================================

REM Load local config (must define SCRIPT_DIR, ANACONDA_PATH, CONDA_ENV, LOG_DIR)
if not exist "%~dp0config.env" (
    echo ERROR: config.env not found. Copy config.env.example to config.env and edit it.
    pause
    exit /b 1
)
for /f "usebackq tokens=1,* delims==" %%A in ("%~dp0config.env") do (
    if not "%%~A"=="" if not "%%~A:~0,1"=="#" set "%%~A=%%~B"
)

if "%SCRIPT_DIR%"==""  ( echo ERROR: SCRIPT_DIR not set    & pause & exit /b 1 )
if "%ANACONDA_PATH%"=="" ( echo ERROR: ANACONDA_PATH not set & pause & exit /b 1 )
if "%CONDA_ENV%"==""    ( echo ERROR: CONDA_ENV not set    & pause & exit /b 1 )
if "%LOG_DIR%"==""      ( echo ERROR: LOG_DIR not set      & pause & exit /b 1 )

REM Notebook names (relative to SCRIPT_DIR)
SET BRONZE_SCRIPT=ddl_bronze_invoice.ipynb
SET STAGING_SCRIPT=incremental_load_staging_invoice.ipynb
SET SILVER_SCRIPT=ddl_silver_invoice.ipynb

SET LOG_PREFIX=etl_pipeline_invoice

REM ============================================================================
REM SETUP
REM ============================================================================

if not exist "%LOG_DIR%" mkdir "%LOG_DIR%"

SET LOG_FILE=%LOG_DIR%\%LOG_PREFIX%_%DATE:~-4,4%%DATE:~-7,2%%DATE:~-10,2%.log

cd /d "%SCRIPT_DIR%"
if %errorlevel% neq 0 (
    echo ERROR: Could not change to directory: %SCRIPT_DIR%
    pause
    exit /b 1
)

REM ============================================================================
REM ACTIVATE ANACONDA
REM ============================================================================

echo Initializing Anaconda...
echo Initializing Anaconda... >> "%LOG_FILE%"

CALL "%ANACONDA_PATH%\Scripts\activate.bat" "%ANACONDA_PATH%"
if %errorlevel% neq 0 (
    echo ERROR: Could not activate Anaconda
    echo Anaconda path: %ANACONDA_PATH%
    pause
    exit /b 1
)

CALL conda activate %CONDA_ENV%
if %errorlevel% neq 0 (
    echo ERROR: Could not activate environment: %CONDA_ENV%
    pause
    exit /b 1
)

echo Anaconda activated: %CONDA_ENV%
echo Anaconda activated: %CONDA_ENV% >> "%LOG_FILE%"
echo.

REM ============================================================================
REM START ETL PIPELINE
REM ============================================================================

echo ============================================================ >> "%LOG_FILE%"
echo Starting ETL Pipeline (INVOICE) - 3 Notebooks >> "%LOG_FILE%"
echo ============================================================ >> "%LOG_FILE%"
echo Date: %date% >> "%LOG_FILE%"
echo Time: %time% >> "%LOG_FILE%"
echo Working Directory: %SCRIPT_DIR% >> "%LOG_FILE%"
echo. >> "%LOG_FILE%"

echo ============================================================
echo Starting ETL Pipeline (INVOICE) - 3 Notebooks
echo ============================================================
echo Date: %date%
echo Time: %time%
echo Working Directory: %SCRIPT_DIR%
echo.

REM ============================================================================
REM STEP 1: BRONZE LAYER
REM ============================================================================

echo [1/3] Running Bronze Layer: %BRONZE_SCRIPT%
echo [1/3] Running Bronze Layer: %BRONZE_SCRIPT% >> "%LOG_FILE%"
echo.

jupyter nbconvert --to notebook --execute --inplace "%BRONZE_SCRIPT%" >> "%LOG_FILE%" 2>&1
if %errorlevel% neq 0 (
    echo. >> "%LOG_FILE%"
    echo ============================================================ >> "%LOG_FILE%"
    echo ERROR: Bronze layer failed with error code %errorlevel% >> "%LOG_FILE%"
    echo ============================================================ >> "%LOG_FILE%"
    echo.
    echo ============================================================
    echo ERROR: Bronze layer failed with error code %errorlevel%
    echo Check log: %LOG_FILE%
    echo ============================================================
    echo.
    CALL conda deactivate
    pause
    exit /b 1
)

echo. >> "%LOG_FILE%"
echo [OK] Bronze layer completed >> "%LOG_FILE%"
echo. >> "%LOG_FILE%"
echo.
echo [OK] Bronze layer completed
echo.

REM ============================================================================
REM STEP 2: INCREMENTAL LOAD STAGING
REM ============================================================================

echo [2/3] Running Incremental Load Staging: %STAGING_SCRIPT%
echo [2/3] Running Incremental Load Staging: %STAGING_SCRIPT% >> "%LOG_FILE%"
echo.

jupyter nbconvert --to notebook --execute --inplace "%STAGING_SCRIPT%" >> "%LOG_FILE%" 2>&1
if %errorlevel% neq 0 (
    echo. >> "%LOG_FILE%"
    echo ============================================================ >> "%LOG_FILE%"
    echo ERROR: Incremental load staging failed with error code %errorlevel% >> "%LOG_FILE%"
    echo ============================================================ >> "%LOG_FILE%"
    echo.
    echo ============================================================
    echo ERROR: Incremental load staging failed with error code %errorlevel%
    echo Check log: %LOG_FILE%
    echo ============================================================
    echo.
    CALL conda deactivate
    pause
    exit /b 1
)

echo. >> "%LOG_FILE%"
echo [OK] Incremental load staging completed >> "%LOG_FILE%"
echo. >> "%LOG_FILE%"
echo.
echo [OK] Incremental load staging completed
echo.

REM ============================================================================
REM STEP 3: SILVER LAYER
REM ============================================================================

echo [3/3] Running Silver Layer: %SILVER_SCRIPT%
echo [3/3] Running Silver Layer: %SILVER_SCRIPT% >> "%LOG_FILE%"
echo.

jupyter nbconvert --to notebook --execute --inplace "%SILVER_SCRIPT%" >> "%LOG_FILE%" 2>&1
if %errorlevel% neq 0 (
    echo. >> "%LOG_FILE%"
    echo ============================================================ >> "%LOG_FILE%"
    echo ERROR: Silver layer failed with error code %errorlevel% >> "%LOG_FILE%"
    echo ============================================================ >> "%LOG_FILE%"
    echo.
    echo ============================================================
    echo ERROR: Silver layer failed with error code %errorlevel%
    echo Check log: %LOG_FILE%
    echo ============================================================
    echo.
    CALL conda deactivate
    pause
    exit /b 1
)

echo. >> "%LOG_FILE%"
echo [OK] Silver layer completed >> "%LOG_FILE%"
echo. >> "%LOG_FILE%"
echo.
echo [OK] Silver layer completed
echo.

REM ============================================================================
REM SUCCESS
REM ============================================================================

CALL conda deactivate

echo ============================================================ >> "%LOG_FILE%"
echo ETL Pipeline Completed Successfully! >> "%LOG_FILE%"
echo All 3 notebooks executed: >> "%LOG_FILE%"
echo   1. %BRONZE_SCRIPT% >> "%LOG_FILE%"
echo   2. %STAGING_SCRIPT% >> "%LOG_FILE%"
echo   3. %SILVER_SCRIPT% >> "%LOG_FILE%"
echo ============================================================ >> "%LOG_FILE%"
echo Date: %date% >> "%LOG_FILE%"
echo Time: %time% >> "%LOG_FILE%"
echo ============================================================ >> "%LOG_FILE%"
echo. >> "%LOG_FILE%"

echo ============================================================
echo ETL Pipeline Completed Successfully!
echo ============================================================
echo All 3 notebooks executed:
echo   1. %BRONZE_SCRIPT%
echo   2. %STAGING_SCRIPT%
echo   3. %SILVER_SCRIPT%
echo.
echo Date: %date%
echo Time: %time%
echo Log: %LOG_FILE%
echo ============================================================

exit /b 0
