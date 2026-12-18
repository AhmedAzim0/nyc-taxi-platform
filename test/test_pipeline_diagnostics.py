import check_pipeline


def test_spark_check_reads_hdfs_json_with_spark_sql(monkeypatch, capsys):
    commands = []

    monkeypatch.setattr(
        check_pipeline,
        "http_get_status",
        lambda url: (True, 1.0, ""),
    )

    def run_cmd(command, timeout=30):
        commands.append(command)
        return 0, "103682", 10.0

    monkeypatch.setattr(check_pipeline, "run_cmd", run_cmd)
    check_pipeline.check_spark()

    assert commands[0][3] == "/opt/spark/bin/spark-sql"
    assert "-e" in commands[0]
    assert "json.`hdfs://namenode:9000/data/nyc_taxi/topics/nyc_taxi_trips`" in commands[0]
    assert "Spark read from HDFS succeeded" in capsys.readouterr().out
