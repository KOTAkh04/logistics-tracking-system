@echo off
rem Run the simulation. Any arguments are passed through, e.g.  run.bat --shipments 1000 --producers 8
cd /d "%~dp0"
if not exist out call build.bat
java -cp out com.logistics.Main %*
