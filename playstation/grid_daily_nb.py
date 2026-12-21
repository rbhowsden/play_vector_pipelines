import marimo

__generated_with = "0.26.0"
app = marimo.App()

with app.setup:
    import ibis
    import marimo as mo
    from ibis import _ as col
    from ibis.backends.bigquery import Backend


@app.cell
def _():
    con: Backend = ibis.bigquery.connect(project_id="ps-store-scraper", dataset_id="ps_store")
    return (con,)


@app.cell
def _():
    cutoff = mo.ui.slider(0, 100, step=5, value=70, label="Price cutoff", show_value=True)
    cutoff
    return (cutoff,)


@app.cell
def _(con: Backend, cutoff):
    price_summary = (
        con.table("concept_grid_daily")
        .select(
            col["dt"],
            col["base_price"],
            col["discounted_price"],
        )
        .filter(col["dt"] == ibis.date("2026-11-05"))
        .mutate(price=col["discounted_price"].coalesce(col["base_price"]))
        .filter(col["price"] >= cutoff.value)
        .mutate(price_plus_5=col["price"] + 5)
        .group_by("dt")
        .aggregate(
            titles=col.count(),
            avg_price=col["price"].mean(),
            avg_price_plus_5=col["price_plus_5"].mean(),
        )
    )
    price_summary.execute()


if __name__ == "__main__":
    app.run()
