# Original fictional inputs

The HTML and observation manifest were authored for this tutorial. Prices, item names, IDs and timestamps are illustrative and do not describe real offers or a service run.

Eight candidate records include three valid rows, one excess-scale decimal, one missing nullable field, one timezone-free timestamp and two colliding item IDs. A second observation has unknown truncation and must be withheld. The explicit null marker means known null; a missing element is not the same state.

The adapter intentionally requires the documented `article.record` layout and its six `data-field` values. Adapt and test that parser before collecting an unrelated layout.
