@echo off
chcp 65001 >nul
cd /d "%~dp0"
title MVSep Web UI - установка

set "PY="
where py >nul 2>nul && set "PY=py -3"
if not defined PY where python >nul 2>nul && set "PY=python"
if not defined PY goto :nopython

echo [1/3] Создаю виртуальное окружение venv ...
if not exist "venv\Scripts\python.exe" %PY% -m venv venv
if errorlevel 1 goto :fail

echo [2/3] Обновляю pip ...
"venv\Scripts\python.exe" -m pip install --upgrade pip --retries 10 --timeout 60

echo [3/3] Ставлю зависимости ...
"venv\Scripts\python.exe" -m pip install -r requirements.txt --retries 10 --timeout 60
if errorlevel 1 goto :fail

echo.
echo Готово. Запускайте run.bat
if /i not "%~1"=="nopause" pause
exit /b 0

:nopython
echo Python 3.9+ не найден. Установите с https://www.python.org/downloads/ и поставьте галочку "Add python.exe to PATH".
pause
exit /b 1

:fail
echo.
echo Установка не удалась. Если pip не качает пакеты - проверьте VPN/прокси или запустите ещё раз.
pause
exit /b 1
