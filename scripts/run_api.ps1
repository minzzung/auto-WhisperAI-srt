# PowerShell에서 실행
$env:PYTHONPATH = "$PSScriptRoot\.."
uvicorn app.main:app --reload --port 8000
