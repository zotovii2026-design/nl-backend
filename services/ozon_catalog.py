"""Read-only Ozon catalog ingestion. No inferred product or size links."""
from collections import Counter
from datetime import datetime, timezone

import httpx
from sqlalchemy import select, text

from models.commerce import MarketplaceAccount, MarketplaceListing, ListingVariant
from models.marketplace_credential import MarketplaceCredentialUseEvent
from services.marketplace_credentials import resolve_credential_for_action


class CatalogError(ValueError):
    pass


async def _post(client, path, body):
    # Never include upstream response bodies/headers (or credentials) in errors.
    for attempt in range(3):
        response = await client.post(path, json=body)
        if response.status_code == 200:
            return response.json()
        if response.status_code not in (429, 500, 502, 503, 504):
            raise CatalogError(f'Ozon: HTTP {response.status_code}')
        if attempt < 2:
            import asyncio
            await asyncio.sleep(2 ** attempt)
    raise CatalogError('Ozon временно недоступен; повторите загрузку позднее')


async def fetch_catalog(credential):
    """Fetch a complete bounded snapshot before making any database changes."""
    if not credential.client_id:
        raise CatalogError('Для Ozon требуется Client-Id')
    async with httpx.AsyncClient(
        base_url='https://api-seller.ozon.ru', timeout=30,
        headers={'Client-Id': credential.client_id, 'Api-Key': credential.secret},
    ) as client:
        rows, cursor, cursors = {}, '', set()
        for _ in range(100):
            data = await _post(client, '/v3/product/list', {
                'filter': {'visibility': 'ALL'}, 'last_id': cursor, 'limit': 1000,
            })
            result = data.get('result')
            if not isinstance(result, dict) or not isinstance(result.get('items'), list):
                raise CatalogError('Неожиданный формат каталога Ozon')
            items = result['items']
            for item in items:
                pid = str(item.get('product_id') or '')
                if not pid or not item.get('offer_id') or pid in rows:
                    raise CatalogError('Неполная или повторяющаяся identity Ozon')
                rows[pid] = item
            if not items or len(rows) >= int(result.get('total', len(rows) + 1)):
                break
            cursor = result.get('last_id')
            if not cursor or cursor in cursors:
                raise CatalogError('Ozon: повтор или отсутствие курсора пагинации')
            cursors.add(cursor)
        else:
            raise CatalogError('Каталог превышает лимит безопасной разовой загрузки')
        ids = list(rows)
        snapshots = []
        for start in range(0, len(ids), 100):
            batch = ids[start:start + 100]
            details = await _post(client, '/v3/product/info/list', {'product_id': batch})
            attrs = await _post(client, '/v4/product/info/attributes', {
                'filter': {'product_id': batch, 'visibility': 'ALL'}, 'limit': 100,
            })
            info = {str(x['id']): x for x in details.get('items', [])}
            attributes = {str(x['id']): x for x in attrs.get('result', [])}
            if set(info) != set(batch) or set(attributes) != set(batch):
                raise CatalogError('Ozon вернул неполный набор карточек/характеристик')
            for pid in batch:
                if info[pid].get('offer_id') != rows[pid]['offer_id']:
                    raise CatalogError('Ozon: конфликт product_id и offer_id')
                snapshots.append({'listing': rows[pid], 'info': info[pid], 'attributes': attributes[pid]})
        return snapshots


def barcode_history(previous, current, now):
    """Keep disappeared codes and first_seen; never copy Ozon codes into WB identity."""
    history = {x['barcode']: dict(x, is_active=False) for x in previous}
    for code in current:
        history[code] = dict(history.get(code, {'barcode': code, 'first_seen': now}),
                             last_seen=now, is_active=True)
    return list(history.values())


def snapshot_barcodes(snapshot):
    info, attrs = snapshot['info'], snapshot['attributes']
    return sorted({str(x).strip() for x in list(info.get('barcodes') or []) + [attrs.get('barcode')]
                   if x and str(x).strip()})


async def sync_ozon_catalog(db, organization_id, user_id=None):
    # One transaction per tenant, also protects first-run account creation.
    locked = await db.scalar(text('SELECT pg_try_advisory_xact_lock(hashtext(:key))'),
                             {'key': f'ozon-catalog:{organization_id}'})
    if not locked:
        raise CatalogError('Загрузка Ozon уже выполняется')
    credential = await resolve_credential_for_action(db, organization_id, 'ozon', 'catalog.read')
    snapshots = await fetch_catalog(credential)
    account = await db.scalar(select(MarketplaceAccount).where(
        MarketplaceAccount.organization_id == organization_id,
        MarketplaceAccount.marketplace == 'ozon',
        MarketplaceAccount.external_account_id == credential.client_id,
    ))
    if account is None:
        account = MarketplaceAccount(organization_id=organization_id, marketplace='ozon',
            external_account_id=credential.client_id, name='Ozon', settings={})
        db.add(account)
        await db.flush()
    existing = (await db.execute(select(MarketplaceListing).where(
        MarketplaceListing.organization_id == organization_id,
        MarketplaceListing.marketplace_account_id == account.id,
    ))).scalars().all()
    by_id = {x.external_listing_id: x for x in existing}
    now = datetime.now(timezone.utc).isoformat()
    code_counts = Counter(code for s in snapshots for code in snapshot_barcodes(s))
    # A code still active on an omitted listing is a conflict too (no auto-reassignment).
    old_owners = {}
    for listing in existing:
        for code in (listing.raw_identity or {}).get('barcode_history', []):
            if code.get('is_active'):
                old_owners[code['barcode']] = listing.external_listing_id
    created = updated = quarantined = 0
    quarantine = []
    for snapshot in snapshots:
        info = snapshot['info']
        pid = str(info['id'])
        codes = snapshot_barcodes(snapshot)
        conflicts = [c for c in codes if code_counts[c] > 1 or (c in old_owners and old_owners[c] != pid)]
        listing = by_id.get(pid)
        if conflicts:
            # Keep prior identity and mapping untouched. Surface precise technical quarantine.
            quarantined += 1
            quarantine.append({'product_id': pid, 'reason': 'barcode_conflict', 'barcodes': conflicts})
            continue
        if listing is None:
            listing = MarketplaceListing(organization_id=organization_id,
                marketplace_account_id=account.id, external_listing_id=pid)
            db.add(listing)
            await db.flush()
            db.add(ListingVariant(organization_id=organization_id,
                marketplace_listing_id=listing.id, external_variant_id=pid,
                variant_name=None))  # unknown size is NOT an offer_id or guessed dimension
            created += 1
        else:
            updated += 1
        previous = listing.raw_identity or {}
        listing.seller_sku = info['offer_id']
        listing.title = info.get('name')
        listing.status = 'archived' if info.get('is_archived') else 'active'
        listing.raw_identity = {
            **previous, 'source': 'ozon-seller-api', 'fetched_at': now,
            'product_id': pid, 'offer_id': info['offer_id'], 'sku': info.get('sku'),
            'barcode_history': barcode_history(previous.get('barcode_history', []), codes, now),
            'snapshot': snapshot,
        }
        # Intentionally do not touch product_id, product_variant_id or manual matching history.
    result = {'received': len(snapshots), 'created': created, 'updated': updated,
              'quarantined': quarantined, 'synced_at': now, 'quarantine': quarantine}
    account.settings = {**(account.settings or {}), 'catalog_sync': result}
    db.add(MarketplaceCredentialUseEvent(organization_id=organization_id,
        credential_id=credential.id, marketplace='ozon', action='catalog.read',
        object_type='marketplace_account', object_id=str(account.id),
        outcome='partial' if quarantined else 'success',
        reason=f'received={len(snapshots)} created={created} updated={updated} quarantined={quarantined}',
        requested_by_user_id=user_id))
    await db.commit()
    return result
