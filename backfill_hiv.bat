@echo off
rem HIV backfill slow process (IV history backfill for IVP percentile)
rem Checkpoint: tmp\hiv_backfill_done.txt (completed prefixes are skipped on rerun)
rem Gate: waits automatically for quiet period (02:45-08:45) or weekday 15:15-20:45
cd /d %~dp0
echo [backfill_hiv] starting, log: tmp\hiv_backfill.log
venv\Scripts\python.exe -u tmp\backfill_hiv.py >> tmp\hiv_backfill.log 2>&1
echo [backfill_hiv] finished, see tmp\hiv_backfill.log
pause
