"""
main.py

Single-file implementation to:
 - Load configuration from `.env` and `src/*.json` files
 - Use a Google service account (src/credentials.json) to access spreadsheets
 - Every TIME_INTERVAL seconds: fetch rows A:E from MAIN_SHEET_ID where column A == 'valid', record their row indexes
 - For each spreadsheet in src/spreadsheets.json: if weekday, ensure today's worksheet named 'M/D' exists (clone 'Model'), then sync fetched rows to A:E positions, batching updates

Requirements:
 - python 3.9+
 - pip install gspread oauth2client python-dotenv tzdata

See run instructions at bottom of this file.
"""

import os
import json
import time
import logging
from datetime import datetime, timedelta

from zoneinfo import ZoneInfo
from typing import Any, List, Dict, cast
import asyncio
import aiohttp

import gspread
from gspread.exceptions import WorksheetNotFound, APIError
from dotenv import load_dotenv
from google.oauth2.service_account import Credentials as ServiceAccountCredentials


# Configuration and defaults
ROOT = os.path.dirname(__file__)
SRC_DIR = os.path.join(ROOT, "src")
CREDS_PATH = os.path.join(SRC_DIR, "credentials.json")
SPREADSHEETS_PATH = os.path.join(SRC_DIR, "spreadsheets.json")
OUTPUT_DIR = os.path.join(os.path.abspath(os.path.dirname(__file__)), 'Database', 'Job_Descriptions')
# OUTPUT_DIR = ROOT / "Database"

load_dotenv(os.path.join(ROOT, ".env"))

TIME_INTERVAL = int(os.getenv("TIME_INTERVAL", "20"))
MAIN_SHEET_ID = os.getenv("MAIN_SHEET_ID")
TIMEZONE = os.getenv("TIMEZONE", "America/New_York")
BATCH_NUMBER = os.getenv("BATCH_NUMBER", "")
SCRAPED_LIST = []

SCOPES = [
    "https://spreadsheets.google.com/feeds",
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive.file",
    "https://www.googleapis.com/auth/drive",
]

START_ROW = 4  # Starting row index for data in main sheet


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("sheet_sync")


class SheetSyncProvider:
    def __init__(self,
                 creds_path: str = CREDS_PATH,
                 spreadsheets_path: str = SPREADSHEETS_PATH,
                 output_dir: str = OUTPUT_DIR,
                 main_sheet_id: str = MAIN_SHEET_ID,
                 timezone: str = TIMEZONE,
                 time_interval: int = TIME_INTERVAL,
                 batch_number: str = BATCH_NUMBER):
        self.creds_path = creds_path
        self.spreadsheets_path = spreadsheets_path
        self.output_dir = output_dir
        self.main_sheet_id = main_sheet_id
        self.timezone = ZoneInfo(timezone)
        self.time_interval = int(time_interval)
        self.batch_number = batch_number
        self.scraped_list = set()
        self.client = self._init_gspread_client()

    def _init_gspread_client(self) -> gspread.Client:
        if not os.path.exists(self.creds_path):
            raise FileNotFoundError(f"credentials.json not found: {self.creds_path}")
        creds = ServiceAccountCredentials.from_service_account_file(self.creds_path, scopes=SCOPES)
        return gspread.authorize(creds)

    def load_spreadsheets_config(self) -> List[Dict[str, str]]:
        if not os.path.exists(self.spreadsheets_path):
            raise FileNotFoundError(f"spreadsheets config not found: {self.spreadsheets_path}")
        with open(self.spreadsheets_path, "r", encoding="utf-8") as f:
            return json.load(f)

    def format_md(self, dt: datetime) -> str:
        return f"{dt.month}/{dt.day}"

    def is_weekend(self, dt: datetime) -> bool:
        return dt.weekday() >= 5

    def fetch_valid_rows_from_main(self, worksheet_name: str) -> Dict[int, List[str]]:
        if not self.main_sheet_id:
            raise ValueError("MAIN_SHEET_ID is not set")

        ss = self.client.open_by_key(self.main_sheet_id)
        ws = ss.worksheet(worksheet_name) if worksheet_name else ss.worksheet(ss.sheet1.title)
        raw = ws.get("A4:E")
        result: Dict[int, List[str]] = {}
        for i, row in enumerate(raw, start=START_ROW):
            col_c = row[2].strip() if len(row) > 2 and isinstance(row[2], str) else ""
            col_d = row[3].strip() if len(row) > 3 and isinstance(row[3], str) else ""
            if col_c.strip().lower() != "" and col_d.strip().lower() != "none":
                vals = [row[j].strip() if j < len(row) and isinstance(row[j], str) else "" for j in range(5)]
                result[i] = vals
        logger.info("Fetched %d valid rows from main sheet", len(result))
        return result

    def ensure_daily_sheet(self, spreadsheet: gspread.Spreadsheet, target_name: str, model_name: str = "Model") -> gspread.Worksheet:
        try:
            return spreadsheet.worksheet(target_name)
        except WorksheetNotFound:
            pass

        model_ws = spreadsheet.worksheet(model_name)
        sheets = spreadsheet.worksheets()
        insert_index = 0
        for idx, s in enumerate(sheets):
            if s.id == model_ws.id or s.title == model_ws.title:
                insert_index = idx + 1
                break

        try:
            new_sheet = spreadsheet.duplicate_sheet(model_ws.id, insert_sheet_index=insert_index, new_sheet_name=target_name)
            if isinstance(new_sheet, dict):
                return spreadsheet.worksheet(target_name)
            return new_sheet
        except TypeError:
            new_ws = spreadsheet.add_worksheet(title=target_name, rows=model_ws.row_count, cols=model_ws.col_count)
            data = model_ws.get_all_values()
            if data:
                new_ws.update("A1", data, value_input_option="RAW")
            return new_ws

    def sync_data_to_worksheet(self, target_ws: gspread.Worksheet, data_by_index: Dict[int, List[str]]):
        if not data_by_index:
            logger.debug("No data to sync for worksheet %s", target_ws.title)
            return

        sorted_indices = sorted(data_by_index.keys())
        updates = []
        for row_idx in sorted_indices:
            new_data = data_by_index[row_idx]
            range_str = f"A{row_idx}:E{row_idx}"
            updates.append({"range": range_str, "values": [new_data]})

        if updates:
            target_ws.batch_update(updates, value_input_option="USER_ENTERED")
            logger.info("Synced %d rows to worksheet %s", len(updates), target_ws.title)

    async def get_job_descriptions(self, links: Dict[str, str]) -> None:
        if not links:
            return
        try:
            batch_size = int(self.batch_number) if self.batch_number else len(links)
            if batch_size <= 0:
                batch_size = len(links)
        except Exception:
            batch_size = len(links)

        keys = list(links.keys())
        for i in range(0, len(keys), batch_size):
            batch_keys = keys[i : i + batch_size]
            tasks = [asyncio.create_task(self.get_job_description_async(k, links[k])) for k in batch_keys]
            await asyncio.gather(*tasks, return_exceptions=False)

    async def get_job_description_async(self, index: str, link: str) -> None:
        try:
            return
        except aiohttp.ClientError as e:
            logger.error(f"Error getting job description: {e}")
            return None
        except Exception as e:
            logger.error(f"Error getting job description: {e}")
            return None

    async def process_spreadsheet(self, item: Dict[str, str], data_by_index: Dict[int, List[str]], today_name: str, weekend: bool):
        sid = item.get("id")
        name = item.get("sheet_name")
        if sid == self.main_sheet_id:
            logger.info("Skipping main sheet id %s in target list", sid)
            return

        if not sid:
            logger.warning("Skipping entry with no id: %s", item)
            return

        try:
            ss = await asyncio.to_thread(self.client.open_by_key, sid)
        except Exception as e:
            logger.exception("Failed to open spreadsheet %s (%s): %s", name, sid, e)
            return

        try:
            if weekend:
                logger.debug("Weekend: skipping creation/sync for %s (%s)", name, sid)
                return
            else:
                try:
                    target_ws = await asyncio.to_thread(ss.worksheet, today_name)
                except WorksheetNotFound:
                    try:
                        target_ws = await asyncio.to_thread(self.ensure_daily_sheet, ss, today_name, "Model")
                        logger.info("Created worksheet %s in spreadsheet %s", today_name, sid)
                    except Exception as e:
                        logger.exception("Failed to create worksheet %s in %s: %s", today_name, sid, e)
                        return

            try:
                await asyncio.to_thread(self.sync_data_to_worksheet, target_ws, data_by_index)
            except Exception as e:
                logger.exception("Failed to sync to worksheet %s in %s: %s", today_name, sid, e)

        except APIError as e:
            logger.exception("API error for spreadsheet %s: %s", sid, e)

    async def process_cycle(self):
        now = datetime.now(self.timezone)
        logger.info("Cycle start: %s", now.isoformat())
        weekend = self.is_weekend(now)
        today_name = self.format_md(now)

        try:
            ss = await asyncio.to_thread(self.client.open_by_key, self.main_sheet_id)
        except Exception as e:
            logger.exception("Failed to open spreadsheet: %s (%s)", self.main_sheet_id, e)
            return

        if weekend:
            logger.debug("Weekend: skipping creation/sync for %s", self.main_sheet_id)
            return

        try:
            try:
                target_ws = await asyncio.to_thread(ss.worksheet, today_name)
            except WorksheetNotFound:
                target_ws = await asyncio.to_thread(self.ensure_daily_sheet, ss, today_name, "Model")
                logger.info("Created worksheet %s in main sheet %s", today_name, self.main_sheet_id)

            data_by_index = await asyncio.to_thread(self.fetch_valid_rows_from_main, today_name)
            # diff = list(set(data_by_index.keys()) - set(self.scraped_list))
            # diff_data = {str(k): str(data_by_index[k][2]) for k in diff}
            # await self.get_job_descriptions(diff_data)
            # self.scraped_list = set(data_by_index.keys())
        except Exception as e:
            logger.exception("Failed to create or fetch from worksheet %s in %s: %s", today_name, self.main_sheet_id, e)
            return

        tasks = []
        spreadsheets_cfg = self.load_spreadsheets_config()
        for item in spreadsheets_cfg:
            tasks.append(asyncio.create_task(self.process_spreadsheet(item, data_by_index, today_name, weekend)))

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=False)

    def run(self):
        logger.info("Starting sheet sync main loop")

        async def _run_loop():
            try:
                while True:
                    await self.process_cycle()
                    logger.debug("Sleeping for %d seconds", self.time_interval)
                    await asyncio.sleep(self.time_interval)
            except asyncio.CancelledError:
                return

        try:
            asyncio.run(_run_loop())
        except KeyboardInterrupt:
            logger.info("Interrupted by user, exiting")


def main():
    provider = SheetSyncProvider()
    provider.run()


if __name__ == "__main__":
    main()

