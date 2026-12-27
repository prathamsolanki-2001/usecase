@echo off
rem Builds both months, answers the questions and runs the tests. Run from the project folder.
cd /d "%~dp0"
if not exist .venv (py -m venv .venv || goto :error)
call .venv\Scripts\activate.bat || goto :error
python -m pip install -q -r requirements.txt || goto :error
python -m pytest -q || goto :error
python pipeline.py --month 2024-02 || goto :error
python pipeline.py --month 2024-03 || goto :error
python answers.py || goto :error
echo Done. See output\ANSWERS.md
exit /b 0
:error
echo FAILED - read the message above.
exit /b 1
