# build/ — core libraries

Shared PySpark code used by jobs in `apps/`.

```
build/
├── assets/        # layer transforms
│   ├── bronze_assets.py
│   ├── silver_assets.py
│   └── gold_assets.py
├── io/            # storage primitives
│   ├── base.py
│   ├── checkpoint.py    # resume state (monotonic batch_ts)
│   ├── delta_io.py      # Delta read/write/merge/optimize/vacuum
│   ├── local_fs.py      # unzip helpers
│   └── manifest.py      # GDELT manifest Delta table
├── schemas/       # GDELT StructTypes + version detector
│   ├── gdelt_events.py
│   └── schema_detector.py
└── utils/         # spark session, config, http, parsing
```

See [docs/ARCHITECTURE.md](../docs/ARCHITECTURE.md) for design decisions.
