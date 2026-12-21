# %% [markdown]
# ## PS Store — Interactive Notebook
# Each `# %%` block is a cell. Run one with **Shift+Enter** or click *Run Cell*.
# Variables persist across cells in the same session.

# %%
import json
from ps_store import get_title_metadata, discover_concept_ids
from ps_http import verify_store_api

verify_store_api()

# %%
MORTAL_SHELL = "10010058"

metadata = get_title_metadata(MORTAL_SHELL)
metadata

# %%
print(metadata["name"])
print(f"Rating: {metadata['average_rating']} ({metadata['total_ratings_count']} ratings)")
print(f"Price:  {metadata['price_display']}")
print(f"Genres: {', '.join(metadata['genres'])}")

# %%
coming_soon = discover_concept_ids(filters=["conceptReleaseDate:next_thirty_days"])
print(f"{len(coming_soon)} coming-soon titles")
coming_soon[:10]
