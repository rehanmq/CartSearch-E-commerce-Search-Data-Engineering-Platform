import os
from prefect import flow
from cartsearch.pipeline import run


@flow(name="CartSearch refresh", retries=1, retry_delay_seconds=90, log_prints=True)
def refresh():
    return run()


if __name__ == "__main__":
    refresh.serve(name="medallion", cron=os.getenv("REFRESH_CRON", "15 * * * *"), limit=1)
