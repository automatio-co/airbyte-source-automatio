"""Run the manifest against the live API. python live.py <config.json> <stream>..."""
import collections, json, pathlib, sys
import yaml
from airbyte_cdk.models import SyncMode
from airbyte_cdk.sources.declarative.concurrent_declarative_source import ConcurrentDeclarativeSource
from airbyte_cdk.test.catalog_builder import CatalogBuilder, ConfiguredAirbyteStreamBuilder
from airbyte_cdk.test.entrypoint_wrapper import read
import logging
manifest = yaml.safe_load((pathlib.Path(__file__).parent / "source-automatio/manifest.yaml").read_text())
config = json.loads(pathlib.Path(sys.argv[1]).read_text())
for stream in sys.argv[2:]:
    catalog = CatalogBuilder().with_stream(ConfiguredAirbyteStreamBuilder().with_name(stream).with_sync_mode(SyncMode.full_refresh)).build()
    source = ConcurrentDeclarativeSource(source_config=manifest, config=config, catalog=catalog, state=None)
    if stream == sys.argv[2]:
        print("check", source.check(logging.getLogger("x"), config))
    out = read(source, config, catalog)
    print(stream, len(out.records), [e.trace.error.message for e in out.errors])
    for r in out.records[:2]:
        print("  ", {k: (str(v)[:70]) for k, v in r.record.data.items()} if stream != "api_key" else list(r.record.data))
