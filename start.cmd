@echo off
setlocal
cd /d "%~dp0"
node gateway.js %*
if errorlevel 1 pause
