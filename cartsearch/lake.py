"""One Bronze file per bounded microbatch. A completed object is never edited."""
from datetime import datetime, timezone
import json
import os
import uuid

from .settings import LAKE


def envelope(value, topic="feed", partition=-1, offset=-1):
    raw = value if isinstance(value, bytes) else json.dumps(value).encode("utf-8")
    return dict(payload=raw, topic=topic, partition=partition, offset=offset,
                ingested_at=datetime.now(timezone.utc))


def append(stream, records, key=None):
    import pyarrow as pa
    import pyarrow.fs as fs
    import pyarrow.parquet as pq

    day = datetime.now(timezone.utc).date().isoformat()
    root = f"{LAKE}/bronze/{stream}/ingest_date={day}"
    system, folder = fs.FileSystem.from_uri(root)
    system.create_dir(folder, recursive=True)
    path = f"{folder}/{key or uuid.uuid4().hex}.parquet"
    if system.get_file_info(path).type == fs.FileType.File:
        return path
    schema = pa.schema([("payload", pa.binary()), ("topic", pa.string()),
                        ("partition", pa.int32()), ("offset", pa.int64()),
                        ("ingested_at", pa.timestamp("us", tz="UTC"))])
    tmp = f"{folder}/.pending-{uuid.uuid4().hex}"
    with pq.ParquetWriter(tmp, schema, filesystem=system, compression="snappy") as output:
        batch = []
        for record in records:
            batch.append(record)
            if len(batch) >= 8192:
                output.write_table(pa.Table.from_pylist(batch, schema=schema))
                batch = []
        if batch:
            output.write_table(pa.Table.from_pylist(batch, schema=schema))
    if isinstance(system, fs.LocalFileSystem):
        try:
            os.link(tmp, path)
        except FileExistsError:
            pass
        finally:
            os.unlink(tmp)
    else:
        system.move(tmp, path)
    return path
