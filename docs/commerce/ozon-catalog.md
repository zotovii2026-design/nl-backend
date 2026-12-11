# Ozon catalog — first real read-only slice (2026-12-11)

- POST `/api/v1/commerce/ozon/catalog/sync?org_id=...`: tenant admin only; enabled, valid credential with `read` capability; internal `catalog.read` allowlist. Entire snapshot fetched before identity changes; per-tenant advisory transaction lock. No marketplace writes.
- GET `/api/v1/commerce/ozon/listings?org_id=...`: tenant-authorized view including unmapped listings and persisted last-sync summary.
- Visible UI: Common Reference → Ozon → Load/update; status, article, external product ID, title, barcode, variant and common product. Common mode includes unmapped Ozon rows. Existing matching modal includes them as candidates and asks for an explicit common variant, or allows product-only mapping.
- Live contracts checked: `/v3/product/list`, `/v3/product/info/list`, `/v4/product/info/attributes`.
- Identity: account = tenant + Ozon + Client-Id; listing/variant stable ID = Ozon product_id. offer_id, SKU, raw attributes and latest raw card stored separately. One variant per Ozon offer. No guessed sizes, model grouping, fuzzy title matching or automatically confirmed WB links.
- Barcode history stored inside listing raw_identity, scoped by marketplace account. first_seen/last_seen/active retained. Duplicate/reassigned active codes quarantine the row without altering its previous identity or mapping; evidence retained in account catalog_sync.quarantine.
- Sync never overwrites product_id or product_variant_id. Missing cards are not deleted or silently archived. API failure rolls back transaction. Repeated sync updates, does not duplicate.
- Manual matching audit includes prior/new product and prior/new variant IDs. Explicit variant must belong to chosen tenant/product. Unknown size cannot use the former arbitrary single-variant fallback (explicit variant selection required when the Ozon size is unknown).
- No schema migration; existing additive tables and JSONB used. WB legacy rows/keys/sync untouched.

## Verification

`python tests/test_ozon_catalog.py` (PYTHONPATH project root), `node tests/test_ozon_reference_ui.cjs`, Python compilation, JS syntax, diff check.

Production-dump clone drill: first real import, repeat idempotency, manual mapping preservation, barcode addition, barcode conflict quarantine, new offer separation, unchanged WB count. Artificial cases ONLY in isolated clone DB, not production.

## Deliberate boundaries

Manual sync only, no timer; no economics/orders/stocks ingestion. Unknown sizes remain unknown until exact mapping is explicitly chosen. This slice does not claim complete Common Reference parity, automatic matching, unmapping lifecycle, or full Stage 1 completion. Most recent card/attributes snapshot retained; this is not a full historical daily raw warehouse. Multiple enabled Ozon credentials currently use existing first-valid credential selection; multiple separate Ozon stores per legal entity need explicit selection before support is claimed.
