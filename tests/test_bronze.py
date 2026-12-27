from aq_lakehouse.bronze import sanitize_column_name


def test_sanitize_column_names_from_sensor_export():
    assert sanitize_column_name("PM2.5(ug/m3)") == "pm2_5_ug_m3"
    assert sanitize_column_name("HUMI(%RH)") == "humi_rh"
    assert sanitize_column_name("PARTICLES(per/L)") == "particles_per_l"
    assert sanitize_column_name(" DATE ") == "date"


def test_bronze_keeps_every_raw_row_and_lineage(douala_bronze):
    # 1 071 lignes (export brut du 1er mai) + 3 661 (ancien CSV nettoyé)
    assert douala_bronze.count() == 1071 + 3661
    for c in ("_source_file", "_ingested_at", "_source_system"):
        assert c in douala_bronze.columns
    # Bronze = chaînes brutes, aucune conversion
    assert dict(douala_bronze.dtypes)["pm2_5_ug_m3"] == "string"
