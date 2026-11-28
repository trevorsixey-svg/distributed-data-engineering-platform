from data_platform.generator import generate_events
from data_platform.transforms import build_gold,transform_silver,write_gold
from data_platform.warehouse import query_category_performance

def test_duckdb_queries_parquet_gold(tmp_path):
    silver,_=transform_silver(generate_events(250))
    write_gold(build_gold(silver),tmp_path)
    result=query_category_performance(tmp_path/"gold")
    assert result.events.sum()==len(silver)
    assert "gross_value" in result.columns
