@echo off
setlocal
cd /d "%~dp0"
:menu
cls
echo ShopStream - personal laptop launcher
echo.
echo Start Docker Desktop before choosing an action.
echo First build needs internet and can take several minutes.
echo.
echo 1. Start storefront and broker only (recommended first)
echo 2. Run full demo: pipeline, correctness test, traffic, training
echo 3. Train recommendations after browsing
echo 4. Run crash/replay correctness test
echo 5. Show container status and memory
echo 6. Show recent logs
echo 7. Stop ShopStream (keep data)
echo 8. Run unit tests
echo 9. Start full streaming pipeline without generating traffic
echo 0. Exit launcher (containers keep running)
echo.
choice /C 1234567890 /N /M "Choose an option: "
set "selection=%errorlevel%"
if "%selection%"=="10" exit /b 0
if "%selection%"=="1" set "action=ui"
if "%selection%"=="2" set "action=demo"
if "%selection%"=="3" set "action=train"
if "%selection%"=="4" set "action=verify"
if "%selection%"=="5" set "action=status"
if "%selection%"=="6" set "action=logs"
if "%selection%"=="7" set "action=stop"
if "%selection%"=="8" set "action=test"
if "%selection%"=="9" set "action=pipeline"
if not defined action exit /b 1
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\shopstream.ps1" -Action %action%
if errorlevel 1 echo ACTION FAILED. Read the error above or choose option 6 for logs.
set "action="
echo.
pause
goto menu
