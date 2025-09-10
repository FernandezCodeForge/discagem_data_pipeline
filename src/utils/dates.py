from datetime import datetime
def parse_run_date(run_date: str):
    return datetime.strptime(run_date, "%Y-%m-%d").date() if run_date else datetime.today().date()
