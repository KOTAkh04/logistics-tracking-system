@echo off
rem Build, then run the self-contained test suite.
cd /d "%~dp0"
call build.bat
if errorlevel 1 exit /b 1
java -cp out com.logistics.AllTests
