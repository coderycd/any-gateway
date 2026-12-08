@echo off
setlocal
set KEY=%~1
set MODEL=%~2
if "%MODEL%"=="" set MODEL=gemini-4-carbon
if "%KEY%"=="" goto usage

set PROXY=http://127.0.0.1:7897

echo [1/2] native streamGenerateContent  model=%MODEL%
curl.exe -s -N -m 40 --proxy %PROXY% -w "\n[http=%%{http_code} t=%%{time_total}s bytes=%%{size_download}]\n" -X POST "https://anyrouter.top/v1beta/models/%MODEL%:streamGenerateContent?alt=sse" -H "x-goog-api-key: %KEY%" -H "content-type: application/json" -d "{\"contents\":[{\"role\":\"user\",\"parts\":[{\"text\":\"hi\"}]}]}"
echo.
echo [2/2] chat/completions            model=%MODEL%
curl.exe -s -m 30 --proxy %PROXY% -w "\n[http=%%{http_code} t=%%{time_total}s]\n" -X POST "https://anyrouter.top/v1/chat/completions" -H "authorization: Bearer %KEY%" -H "content-type: application/json" -d "{\"model\":\"%MODEL%\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],\"max_tokens\":8}"
echo.
exit /b 0

:usage
echo usage: probe-upstream.cmd ^<api-key^> [model]
echo   e.g. probe-upstream.cmd sk-xxxx gemini-4-carbon
exit /b 1
