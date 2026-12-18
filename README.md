# AI Support Ticket App

A support ticket app built in Python, with data stored in
Databricks Lakebase (managed Postgres).

## What it does
- Create and view support tickets through a web interface
- Stores tickets in a Postgres database (Lakebase)
- Reads the database connection from a Databricks secret
  scope, so no passwords are stored in the code

## Tech
Python · HTML templates · Databricks Apps · Lakebase (Postgres)

## Run it
```
pip install -r requirements.txt
python app.py
```
Built while working through a data engineering bootcamp (2026).
