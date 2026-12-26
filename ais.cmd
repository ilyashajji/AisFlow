@echo off
rem Lance ais.ps1 sans modifier la politique d'execution de PowerShell. Double-clic = menu.
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0ais.ps1" %*
set AIS_CODE=%ERRORLEVEL%
if "%~1"=="" pause
exit /b %AIS_CODE%
