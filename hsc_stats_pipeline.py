"""
Optimised HSC stats pipeline
- robust CSV parsing
- URL generation with safe encoding
- concurrent downloads with retries
- in-memory PDF filtering by phrase
- table extraction (pdfplumber, optional camelot)
- aggregation and output to CSV/Parquet
"""

import logging
from io import BytesIO, StringIO
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib.parse import quote_plus, urlsplit
# Heavy libraries are imported lazily inside functions to keep module lightweight for tests
import re
import json

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def requests_retry_session(retries=3, backoff_factor=0.5, status_forcelist=(500, 502, 503, 504)):
    session = requests.Session()
    retry = Retry(total=retries,
                  read=retries,
                  connect=retries,
                  backoff_factor=backoff_factor,
                  status_forcelist=status_forcelist,
                  raise_on_status=False)
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def parse_codes_names(csv_data):
    """Parse CSV content (string) into a DataFrame with columns `code` and `name`.
    Uses pandas to handle quoted fields robustly.
    """
    import pandas as pd

    df = pd.read_csv(StringIO(csv_data), header=None, names=["code", "name"], dtype=str)
    df["code"] = df["code"].astype(str).str.strip().str.replace('"', '')
    df["name"] = df["name"].astype(str).str.strip().str.replace('"', '')
    return df


def sanitize_for_url(name: str) -> str:
    return quote_plus(name)


def sanitize_filename_from_name(name: str) -> str:
    safe = re.sub(r"[^\w\-_. ]", "_", name)
    safe = safe.replace(" ", "_")
    return safe


def generate_pdf_urls(codes, names, base_url):
    if len(codes) != len(names):
        raise ValueError("codes and names must have equal length")
    urls = []
    for code, name in zip(codes, names):
        url_name = sanitize_for_url(name)
        urls.append(base_url.format(code=code, name=url_name))
    return urls


def download_single(session: requests.Session, url: str, timeout: int = 30) -> bytes:
    resp = session.get(url, stream=True, timeout=timeout)
    resp.raise_for_status()
    return resp.content


def download_pdfs(urls, dest_folder, max_workers=8, session=None):
    dest = Path(dest_folder)
    dest.mkdir(parents=True, exist_ok=True)
    if session is None:
        session = requests_retry_session()
    results = []
    with ThreadPoolExecutor(max_workers=max_workers) as exe:
        future_to_url = {exe.submit(download_single, session, url): url for url in urls}
        for fut in as_completed(future_to_url):
            url = future_to_url[fut]
            try:
                content = fut.result()
                path = urlsplit(url).path
                filename = Path(path).name or sanitize_filename_from_name(url)
                if not filename.lower().endswith('.pdf'):
                    filename = sanitize_filename_from_name(url) + '.pdf'
                out_path = dest / filename
                with open(out_path, 'wb') as f:
                    f.write(content)
                results.append((url, str(out_path), 'ok'))
                logger.info("Downloaded %s -> %s", url, out_path)
            except Exception as e:
                logger.warning("Failed to download %s : %s", url, e)
                results.append((url, None, f'error:{e}'))
    return results


def filter_pdf_bytes_by_phrase(pdf_bytes: bytes, target_phrase: str = "School 2024"):
    target_lower = target_phrase.lower()
    import pdfplumber
    from pypdf import PdfReader, PdfWriter

    with pdfplumber.open(BytesIO(pdf_bytes)) as pdf:
        keep = []
        for i, page in enumerate(pdf.pages):
            text = page.extract_text() or ""
            if target_lower in text.lower():
                keep.append(i)
    if not keep:
        return None
    reader = PdfReader(BytesIO(pdf_bytes))
    writer = PdfWriter()
    for idx in keep:
        writer.add_page(reader.pages[idx])
    out = BytesIO()
    writer.write(out)
    return out.getvalue()


def extract_subject_scores_from_pdf_bytes(pdf_bytes: bytes, subjects):
    result = {s: '' for s in subjects}
    import pdfplumber

    with pdfplumber.open(BytesIO(pdf_bytes)) as pdf:
        for page in pdf.pages:
            tables = page.extract_tables()
            if not tables:
                continue
            for table in tables:
                for row in table:
                    if not row:
                        continue
                    for i, cell in enumerate(row):
                        if not cell:
                            continue
                        text = cell.strip()
                        if text in subjects:
                            if i + 1 < len(row) and row[i+1]:
                                result[text] = row[i+1].strip()
                            else:
                                for j in range(i+1, len(row)):
                                    if row[j]:
                                        result[text] = row[j].strip()
                                        break
    return result


def pipeline_from_csv_string(csv_data,
                             base_url_template,
                             work_dir='work',
                             subjects=None,
                             download_workers=8,
                             target_phrase='School 2024'):
    wd = Path(work_dir)
    downloads = wd / 'downloads'
    filtered = wd / 'filtered'
    outputs = wd / 'outputs'
    for d in (downloads, filtered, outputs):
        d.mkdir(parents=True, exist_ok=True)

    import pandas as pd

    df = parse_codes_names(csv_data)
    codes = df['code'].tolist()
    names = df['name'].tolist()
    urls = generate_pdf_urls(codes, names, base_url_template)
    (wd / 'urls.txt').write_text('\n'.join(urls))

    session = requests_retry_session()
    dl_results = download_pdfs(urls, downloads, max_workers=download_workers, session=session)

    manifest = []
    aggregated_rows = []
    for url, file_path, status in dl_results:
        row = {'url': url, 'download_path': file_path, 'status': status}
        manifest.append(row)
        if status != 'ok' or file_path is None:
            continue
        try:
            pdf_bytes = Path(file_path).read_bytes()
            filtered_bytes = filter_pdf_bytes_by_phrase(pdf_bytes, target_phrase)
            if not filtered_bytes:
                logger.info("No pages found with phrase in %s", file_path)
                continue
            filtered_name = Path(file_path).name
            out_filtered = filtered / ('filtered_' + filtered_name)
            out_filtered.write_bytes(filtered_bytes)
            logger.info("Wrote filtered PDF %s", out_filtered)
            if subjects:
                scores = extract_subject_scores_from_pdf_bytes(filtered_bytes, subjects)
                school_name = Path(file_path).stem
                row = {'school': school_name, 'url': url, 'filtered_path': str(out_filtered)}
                row.update(scores)
                aggregated_rows.append(row)
        except Exception as e:
            logger.exception("Error processing %s : %s", file_path, e)

    manifest_path = outputs / 'manifest.json'
    manifest_path.write_text(json.dumps(manifest, indent=2))

    if aggregated_rows:
        df_out = pd.DataFrame(aggregated_rows)
        out_csv = outputs / 'all_subject_scores.csv'
        out_parquet = outputs / 'all_subject_scores.parquet'
        df_out.to_csv(out_csv, index=False)
        try:
            df_out.to_parquet(out_parquet, index=False)
        except Exception:
            logger.info("pyarrow not available; skipping parquet write")
        logger.info("Saved aggregated results to %s and optionally parquet", out_csv)
        return df_out
    else:
        logger.info("No aggregated rows found.")
        return pd.DataFrame()


if __name__ == '__main__':
    sample_csv = '"8556","Alexandria_Park_Community_School"\n"5625","Anson_Street_School"\n"1051","Ardlethan_Central_School"\n'
    base_url = "https://reports.sparo.schools.nsw.gov.au/annual-report/2023/{code}/2023_{name}_Annual_Report.pdf"
    subjects_sample = ["Mathematics Advanced", "English Advanced", "Biology"]
    pipeline_from_csv_string(sample_csv, base_url, work_dir='work', subjects=subjects_sample, download_workers=4)
