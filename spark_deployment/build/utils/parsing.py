import re
from datetime import datetime

def parse_batch_id_from_url(url: str) -> str:
    # URL format example: http://data.gdeltproject.org/gdeltv2/20150218230000.export.CSV.zip
    match = re.search(r'(\d{14})', url)
    if match:
        return match.group(1)
    return None

def timestamp_to_batch_id(ts: datetime) -> str:
    return ts.strftime('%Y%m%d%H%M%S')
