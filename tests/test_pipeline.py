import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hsc_stats_pipeline import generate_pdf_urls


def test_generate_pdf_urls():
    codes = ['100', '200']
    names = ['School A', 'School/B']
    base = 'https://site/{code}/file_{name}.pdf'
    urls = generate_pdf_urls(codes, names, base)
    assert len(urls) == 2
    assert '100' in urls[0]
    assert '200' in urls[1]
