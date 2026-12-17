@echo off
setlocal EnableDelayedExpansion
cd /d "%~dp0"

echo ========================================================
echo   EchoRead TTS Engine v8 Setup (for EchoRead 9.1)
echo ========================================================

rem Engine script (edit this line if you rename the .py file)
set "SERVER_PY=%~dp0echoread_tts_server_v2.py"
if not exist "%SERVER_PY%" (
    echo [ERROR] Engine script not found: "%SERVER_PY%"
    pause
    exit /b 1
)

set "PY_EXE="

for %%P in (
    "%~dp0.venv\Scripts\python.exe"
    "%~dp0venv\Scripts\python.exe"
    "%~dp0..\.venv\Scripts\python.exe"
    "%~dp0..\venv\Scripts\python.exe"
) do (
    if not defined PY_EXE if exist "%%~P" set "PY_EXE=%%~P"
)

if not defined PY_EXE (
    where py >nul 2>nul
    if !errorlevel! equ 0 (
        for /f "delims=" %%I in ('py -3 -c "import sys; print(sys.executable)" 2^>nul') do (
            if exist "%%~I" set "PY_EXE=%%~I"
        )
    )
)

if not defined PY_EXE (
    for /f "delims=" %%I in ('python -c "import sys; print(sys.executable)" 2^>nul') do (
        if exist "%%~I" set "PY_EXE=%%~I"
    )
)

if not defined PY_EXE (
    echo Python not found. Please drag your python.exe into this window and press Enter:
    set /p "USER_PY="
    set "PY_EXE=!USER_PY:"=!"
)

if not exist "!PY_EXE!" (
    echo [ERROR] Valid python.exe not found.
    pause
    exit /b 1
)

echo [1/3] Found Python: "!PY_EXE!"
echo       Checking edge-tts (Multilingual voices + prosody need edge-tts 7.3.1 or newer)...
"!PY_EXE!" -c "import edge_tts,sys; v=tuple(int(x) for x in edge_tts.__version__.split('.')[:3]); sys.exit(0 if v>=(7,3,1) else 1)" >nul 2>nul
if !errorlevel! neq 0 (
    echo       Upgrading edge-tts...
    "!PY_EXE!" -m pip install -U "edge-tts>=7.3.1" python-docx beautifulsoup4 html2text
    if !errorlevel! neq 0 (
        echo       Retrying via Tsinghua PyPI mirror...
        "!PY_EXE!" -m pip install -U "edge-tts>=7.3.1" python-docx beautifulsoup4 html2text -i https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn
    )
) else (
    echo       edge-tts is up to date.
)

echo.
echo [2/3] Registering echoread-tts:// wake-up protocol to "%SERVER_PY%" ...
"!PY_EXE!" "%SERVER_PY%" --install

echo.
echo [3/3] Starting TTS engine v8 in background (stops automatically after 5 idle minutes)...
"!PY_EXE!" "%SERVER_PY%"

echo.
echo ========================================================
echo   DONE! Open EchoRead9.1.html and generate audio.
echo   (Old v7.1 engine has been stopped and replaced.)
echo ========================================================
pause
