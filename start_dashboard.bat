@echo off
chcp 65001 > nul
setlocal
set "PORT=8765"
set "URL=http://127.0.0.1:%PORT%/index.html"
set "DIR=%~dp0"

echo ========================================================
echo  KOSDAQ 4대 섹터 기관 연속 순매수 대시보드 서버 시작
echo  접속 주소: %URL%
echo  종료하려면 이 창을 닫거나 Ctrl+C 를 누르세요.
echo ========================================================

start "" "%URL%"
"%DIR%.venv\Scripts\python.exe" -m http.server %PORT% --bind 127.0.0.1 --directory "%DIR%"
endlocal
