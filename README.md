## Setup

From the project root in PowerShell, install the dependencies into the project
virtual environment:

```powershell
.\venv\Scripts\python.exe -m pip install -r requirements.txt
```

Run the loader with that same interpreter:

```powershell
.\venv\Scripts\python.exe .\src\csv_to_db_loader.py
```

In VS Code, select `venv\Scripts\python.exe` as the Python interpreter and open
a new terminal before running `python csv_to_db_loader.py` from `src`.