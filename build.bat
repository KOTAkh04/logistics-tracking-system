@echo off
rem Compile main and test sources into .\out  (needs JDK 17 or newer)
setlocal EnableDelayedExpansion
cd /d "%~dp0"
if exist out rmdir /s /q out
mkdir out
if exist sources.txt del sources.txt
rem Quote every path and use forward slashes, so folders with spaces work.
for /r src %%f in (*.java) do (
  set "p=%%f"
  >>sources.txt echo "!p:\=/!"
)
javac --release 17 -d out @sources.txt
if errorlevel 1 (
  del sources.txt
  exit /b 1
)
del sources.txt
echo Build OK -^> .\out
