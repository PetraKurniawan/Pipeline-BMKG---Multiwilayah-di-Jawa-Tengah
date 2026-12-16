Set-Content -Path jalankan.bat -Encoding ascii -Value @'
@echo off
cd /d %~dp0
call C:\Users\hp\miniconda3\Scripts\activate.bat base
python run_pipeline.py >> logs\scheduler.log 2>&1
'@