@echo off
chcp 65001 >nul
cd /d "%~dp0"
title MVSep Web UI

if not exist "venv\Scripts\python.exe" (
    echo Окружение не найдено, запускаю установку ...
    call install.bat nopause
    if errorlevel 1 exit /b 1
)

echo Запускаю MVSep Web UI. Браузер откроется сам: http://127.0.0.1:7862
echo Закрыть программу: Ctrl+C или закройте это окно.
echo.
"venv\Scripts\python.exe" mvsep_webui.py %*

echo.
echo Программа остановлена.
pause
