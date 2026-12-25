![handu-flow logo](assets/android-chrome-192x192.png){ width="96" }

# handu-flow

Configuration-driven Spark and Delta Lake load workflows.

```bash
pip install "handu-flow[spark]"
```

handu-flow reads a project directory (one `config.ini` and one YAML file per feed),
validates it, runs data quality checks, plans the feeds into dependency-ordered waves and
loads them through a staging layer with one of four load types: `FULL_LOAD`,
`APPEND_LOAD`, `INCREMENTAL_CDC` and `SCD_TYPE_2`.

| Start here | |
|---|---|
| [User guide](USER_GUIDE.md) | The whole way from installing to production |
| [Installation](INSTALLATION.md) | Requirements, extras, Spark session setup |
| [Configuration](CONFIGURATION.md) | Every `config.ini` and feed YAML key |
| [Load types](load-types.md) | The contract of each load type |
| [Load report](RUN_REPORT.md) | The interactive page each run writes |
| [Architecture](ARCHITECTURE.md) | Run lifecycle and package layout |
| [API reference](API_REFERENCE.md) | Public classes and functions |
| [Error codes](ERROR_CODES.md) | Every `HF-*` code |
| [Development](DEVELOPMENT.md), [Testing](TESTING.md), [Release process](RELEASE_PROCESS.md) | For contributors and maintainers |

System restore points are a design only ([restore.md](restore.md)); they are not
implemented yet.
