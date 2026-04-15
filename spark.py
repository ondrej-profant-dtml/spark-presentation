import marimo

__generated_with = "0.23.1"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo

    return (mo,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Spark examples
    """)
    return


@app.cell
def _():
    from pysail.spark import SparkConnectServer
    from pyspark.sql import SparkSession

    address = "127.0.0.1"
    port = "50051"
    host = f"sc://{address}:{port}"
    return SparkSession, host


@app.cell
def _(SparkSession, host, mo):
    spark = (
        SparkSession.builder
        .remote(host)
        .getOrCreate()
    )

    mo.md(f"✅ **PySpark připojen k Sail enginu: {host}**")
    return (spark,)


@app.cell
def _(mo, spark):
    data = [
        ("Worker 1", 10), ("Worker 1", 20), ("Worker 1", 30),
        ("Worker 2", 150), ("Worker 2", 150)
    ]
    df = spark.createDataFrame(data, ["worker", "price"])

    # Výpočet (Lazy evaluation -> Action)
    avg_price = df.agg({"price": "avg"}).collect()[0][0]

    # Vizualizace výsledku
    mo.md(f"""
    ### Výsledek agregace
    * **Vstupní data:** 5 objednávek od dvou workerů.
    * **Celkový správný průměr:** `{avg_price}`
    """)
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()
