@echo off
:: For developers: rebuilds dist\win7\WinBag2HioposWatcher.exe - the fallback
:: build for Windows 7 and 32-bit Windows (Python 3.13 does not run there).
:: Run this after every code change too, next to build.bat, and commit both
:: .exe files.
::
:: Uses a portable 32-bit Python 3.8.10 (the last Python release that runs on
:: Windows 7) in dev\py38. It is downloaded automatically the first time and
:: is not installed system-wide. A 32-bit exe runs on 32- and 64-bit Windows.

cd /d "%~dp0.."
set PY=dev\py38\tools\python.exe

if not exist "%PY%" (
    echo Downloading portable Python 3.8.10 32-bit to dev\py38 ...
    powershell -NoProfile -ExecutionPolicy Bypass -Command ^
      "$ErrorActionPreference='Stop'; [Net.ServicePointManager]::SecurityProtocol='Tls12';" ^
      "Invoke-WebRequest 'https://www.nuget.org/api/v2/package/pythonx86/3.8.10' -OutFile dev\py38.zip;" ^
      "Expand-Archive dev\py38.zip dev\py38 -Force; Remove-Item dev\py38.zip"
    if errorlevel 1 goto failed
    "%PY%" -m ensurepip
    if errorlevel 1 goto failed
)

:: Last versions of each library that still support Python 3.8, wheels only.
"%PY%" -m pip install --disable-pip-version-check --only-binary :all: ^
    "pyinstaller==5.13.2" "pandas<2.1" "watchdog==4.0.2" pytz
if errorlevel 1 goto failed

"%PY%" dev\stamp_version.py
if errorlevel 1 goto failed

"%PY%" -m PyInstaller --onefile --name WinBag2HioposWatcher --distpath dist\win7 --workpath build\win7 --specpath build\win7 main.py
if errorlevel 1 goto failed

echo.
echo Built dist\win7\WinBag2HioposWatcher.exe
pause
exit /b 0

:failed
echo.
echo BUILD FAILED
pause
exit /b 1
