# pikpak-relay

PikPak share link → batched save → stream to Google Drive, with a ledger (`ledger.db`) that is only written after the Drive copy is size-verified, and automatic pause/resume when either side is full.

Usage: `python relay.py run` (daemon until done), `run --once`, `scan`, `status`, `seed`. One instance at a time (`relay.lock`).

Note: this tool deletes the PikPak copy after a verified Drive upload — that is its intended behaviour, unlike the copy-only rule used for the manual PikPak → TeraBox transfer. Runtime files (`ledger.db`, `pending.csv`, `relay.lock`) are git-ignored and never committed.
