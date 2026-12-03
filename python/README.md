# Datamule Hub

Python package for Datamule cloud APIs. [Documentation](http://datamule.xyz/docs)

Note: Replaces [datamule-python](https://github.com/john-friedman/datamule-python).

```
pip install datamule-hub
```
## Dataset folders (0.2.27)

Daily XML tables, filing metadata tables, simple XBRL, and standardized text
now download to a directory of Parquet files under `YYYY/MM/`. `filename`
selects that directory. Files are kept separate; there is no full-dataset merge.

```python
from datamulehub import datasets

datasets.download("simple_xbrl", filename="simple_xbrl", from_storage="both")
```

`daily` downloads the snapshot files. `both` (the default) also uses the existing
filing lookup to download newer individual filings. `delta` selects the latest
filing day, and `accession` selects individual filings. Standardized text also
supports `year`. `datasets.get_paths` exposes the daily dataset's part list.
Generic `get_link` and nonpartitioned metadata downloads retain their existing
behavior.

Use a dedicated output folder for each dataset/request. Refreshes reuse local
parts and remove retired SDK files only after the replacements finish. Custom
JavaScript `write_file` callbacks manage retirement at their destination.
Dataset object transfers preserve `datasets2/...` paths beneath your prefix;
use a fresh prefix for each export because transfers do not delete old objects.
