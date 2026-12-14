/**
 * Builds or incrementally updates the deal inverted index.
 */

function compareWarehouseIds(a, b) {
  const diff = Number(a) - Number(b);
  if (diff !== 0 && !Number.isNaN(diff)) return diff;
  return a < b ? -1 : a > b ? 1 : 0;
}

function compareItemNumbers(a, b) {
  return a < b ? -1 : a > b ? 1 : 0;
}

function extractItemNumbers(items) {
  const set = new Set();
  if (!Array.isArray(items)) return set;
  for (let i = 0; i < items.length; i++) {
    const raw = items[i]?.itemNumber;
    if (raw != null) {
      const num = String(raw).trim();
      if (num) set.add(num);
    }
  }
  return set;
}

/**
 * Incrementally applies updates for one or more warehouses (Map<warehouseId, items[]>)
 * and optional removed warehouse IDs (Set<warehouseId>) to an existing index.
 */
export function applyWarehousesWithThisDealBatch(
  existingIndex,
  updatedWarehouseItems,
  { now = new Date(), totalWarehouses = null, removedWarehouseIds = new Set() } = {},
) {
  const changedWids = new Set();
  const newItemsByWid = new Map();

  for (const [rawWid, items] of updatedWarehouseItems.entries()) {
    const wid = String(rawWid).trim();
    if (!wid) continue;
    changedWids.add(wid);
    newItemsByWid.set(wid, extractItemNumbers(items));
  }
  for (const rawWid of removedWarehouseIds) {
    const wid = String(rawWid).trim();
    if (wid) changedWids.add(wid);
  }

  // itemNumber -> string[] (sorted warehouse IDs)
  const itemMap = new Map();
  const existingItems = Array.isArray(existingIndex?.items) ? existingIndex.items : [];
  for (let i = 0; i < existingItems.length; i++) {
    const entry = existingItems[i];
    const num = entry?.itemNumber != null ? String(entry.itemNumber).trim() : '';
    if (!num) continue;
    const rawWs = Array.isArray(entry.warehouses) ? entry.warehouses : [];
    const kept = [];
    for (let j = 0; j < rawWs.length; j++) {
      const w = String(rawWs[j]).trim();
      if (w && !changedWids.has(w)) kept.push(w);
    }
    if (kept.length > 0) {
      itemMap.set(num, kept);
    }
  }

  // Add each updated warehouse's current items
  for (const [wid, itemSet] of newItemsByWid.entries()) {
    for (const num of itemSet) {
      let arr = itemMap.get(num);
      if (!arr) {
        arr = [wid];
        itemMap.set(num, arr);
      } else {
        arr.push(wid);
      }
    }
  }

  const countAll = !(typeof totalWarehouses === 'number' && Number.isFinite(totalWarehouses));
  const allWarehousesSeen = countAll ? new Set() : null;

  const list = [];
  for (const [itemNumber, warehouses] of itemMap.entries()) {
    if (warehouses.length > 1) {
      warehouses.sort(compareWarehouseIds);
    }
    if (allWarehousesSeen) {
      for (let i = 0; i < warehouses.length; i++) allWarehousesSeen.add(warehouses[i]);
    }
    list.push({ itemNumber, warehouses });
  }

  list.sort(
    (a, b) =>
      b.warehouses.length - a.warehouses.length || compareItemNumbers(a.itemNumber, b.itemNumber),
  );

  return {
    updatedAt: now instanceof Date ? now.toISOString() : new Date(now).toISOString(),
    totalWarehouses: countAll ? allWarehousesSeen.size : totalWarehouses,
    totalItems: list.length,
    items: list,
  };
}

export function formatWarehousesWithThisDeal(indexObj) {
  const body = indexObj.items.map((e) => '    ' + JSON.stringify(e)).join(',\n');
  return (
    `{\n` +
    `  "updatedAt": ${JSON.stringify(indexObj.updatedAt)},\n` +
    `  "totalWarehouses": ${indexObj.totalWarehouses},\n` +
    `  "totalItems": ${indexObj.totalItems},\n` +
    `  "items": [\n${body}\n  ]\n` +
    `}\n`
  );
}
